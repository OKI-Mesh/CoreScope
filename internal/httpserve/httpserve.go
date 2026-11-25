// Package httpserve starts and stops the small HTTP listeners that the
// non-public parts of CoreScope serve: metrics, the analytics API and the
// ingestor stats API.
package httpserve

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"
)

// Server is a running listener.
type Server struct {
	name   string
	http   *http.Server
	ln     net.Listener
	served chan error
}

// Start listens on listen and serves handler until Stop. name appears in log
// lines.
func Start(name, listen string, handler http.Handler) (*Server, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	s := &Server{
		name:   name,
		http:   &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second},
		ln:     ln,
		served: make(chan error, 1),
	}
	go func() { s.served <- s.http.Serve(ln) }()
	log.Printf("%s: listening on %s", name, ln.Addr())
	return s, nil
}

// Addr is the address the server is listening on.
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// Stop stops accepting connections and waits up to wait for requests in flight.
// It is safe to call on a nil Server.
func (s *Server) Stop(wait time.Duration) {
	if s == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	if err := s.http.Shutdown(ctx); err != nil {
		log.Printf("%s: shutdown: %v", s.name, err)
	}
	if err := <-s.served; err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("%s: %v", s.name, err)
	}
}
