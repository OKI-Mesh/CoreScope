// Package mqttsub subscribes an MQTT client to its topics and keeps trying when the
// broker refuses the subscription.
package mqttsub

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// timeout bounds one SUBSCRIBE round trip.
const timeout = 10 * time.Second

// The wait between retries of a refused SUBSCRIBE starts at retryInitial
// and doubles up to retryMax.
const (
	retryInitial = 2 * time.Second
	retryMax     = 60 * time.Second
)

// refusal returns an error when a SUBACK return code says the broker did not
// grant the subscription. paho does not report that through the token's error: the
// token completes, the client stays connected, and it has no subscription. That
// happens when a broker such as EMQX has just restarted and has not loaded its
// authorization sources yet, so it refuses the SUBSCRIBE sent on reconnect, and
// the ingestor then logs "subscribed" and receives nothing until it is restarted.
func refusal(result map[string]byte) error {
	if len(result) == 0 {
		return fmt.Errorf("SUBACK carried no return code")
	}
	for _, code := range result {
		if code >= 0x80 {
			return fmt.Errorf("broker rejected the subscription (SUBACK 0x%02x)", code)
		}
	}
	return nil
}

// nextDelay doubles the wait, up to retryMax.
func nextDelay(delay time.Duration) time.Duration {
	return min(delay*2, retryMax)
}

// once sends one SUBSCRIBE and reports it as failed when it times out,
// errors, or is refused in the SUBACK.
func once(client mqtt.Client, topic string) error {
	token := client.Subscribe(topic, 0, nil)
	if !token.WaitTimeout(timeout) {
		return fmt.Errorf("no answer after %s", timeout)
	}
	if err := token.Error(); err != nil {
		return err
	}
	if subscribed, ok := token.(*mqtt.SubscribeToken); ok {
		return refusal(subscribed.Result())
	}
	return nil
}

// Subscriber owns the subscribe attempts of one MQTT source. Each connection
// calls Start, which ends the retries of the previous connection before it begins
// its own, so a topic has at most one retry loop. The connection-lost handler
// calls Stop.
//
// The loops are not ended by IsConnected: with auto reconnect, paho reports true
// while it is still reconnecting. They end when their context is cancelled, by
// Stop or by the next Start, or when the connection is no longer open.
type Subscriber struct {
	mu     sync.Mutex
	cancel context.CancelFunc
}

// Start subscribes to every topic. The first attempt for each runs at once; a
// topic that fails is retried in the background with a growing wait until it is
// granted or the connection ends. It does not wait for the retries.
func (s *Subscriber) Start(client mqtt.Client, tag string, topics []string) {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	if s.cancel != nil {
		s.cancel()
	}
	s.cancel = cancel
	s.mu.Unlock()

	for _, topic := range topics {
		err := once(client, topic)
		if err == nil {
			log.Printf("MQTT [%s] subscribed to %s", tag, topic)
			continue
		}
		log.Printf("MQTT [%s] subscribe error for %s: %v, retrying in the background", tag, topic, err)
		go retry(ctx, client, tag, topic)
	}
}

// Stop ends the retries of the current connection.
func (s *Subscriber) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
}

func retry(ctx context.Context, client mqtt.Client, tag, topic string) {
	delay := retryInitial
	for attempt := 2; ; attempt++ {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if !client.IsConnectionOpen() {
			log.Printf("MQTT [%s] connection not open while retrying the subscription to %s, the next connection will retry", tag, topic)
			return
		}
		if err := once(client, topic); err != nil {
			log.Printf("MQTT [%s] subscribe attempt %d for %s failed: %v", tag, attempt, topic, err)
			delay = nextDelay(delay)
			continue
		}
		if ctx.Err() != nil {
			return // a newer connection owns the subscription and its log line
		}
		log.Printf("MQTT [%s] subscribed to %s (attempt %d)", tag, topic, attempt)
		return
	}
}
