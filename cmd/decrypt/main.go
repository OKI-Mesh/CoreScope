// corescope-decrypt decrypts and exports hashtag channel messages from a CoreScope Postgres database.
//
// Usage:
//
//	corescope-decrypt --channel "#wardriving" [--dsn URL] [--format json|html|irc|log] [--output file]
package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"log"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/dbconn"
	"github.com/OKI-Mesh/CoreScope/internal/transmissions"

	"github.com/OKI-Mesh/CoreScope/internal/channel"
	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/decoder"
	"github.com/OKI-Mesh/CoreScope/internal/types"
)

// Version info (set via ldflags).
var version = "dev"

// pageSize is how many GRP_TXT transmissions are read per query.
const pageSize = 5000

// ChannelMessage is a single decrypted channel message with metadata.
type ChannelMessage struct {
	Hash      string     `json:"hash"`
	Timestamp string     `json:"timestamp"`
	Sender    string     `json:"sender"`
	Message   string     `json:"message"`
	Channel   string     `json:"channel"`
	RawHex    string     `json:"raw_hex"`
	Path      []string   `json:"path"`
	Observers []Observer `json:"observers"`
}

// Observer is a single observation of the transmission.
type Observer struct {
	Name      string  `json:"name"`
	SNR       float64 `json:"snr"`
	RSSI      float64 `json:"rssi"`
	Timestamp string  `json:"timestamp"`
}

func main() {
	channelName := flag.String("channel", "", "Channel name (e.g. \"#wardriving\")")
	dsn := flag.String("dsn", os.Getenv("DATABASE_URL"), "Postgres connection string (default: $DATABASE_URL)")
	format := flag.String("format", "json", "Output format: json, html, irc (or log)")
	output := flag.String("output", "", "Output file (default: stdout)")
	showVersion := flag.Bool("version", false, "Print version and exit")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, `corescope-decrypt — Decrypt and export MeshCore hashtag channel messages

USAGE
  corescope-decrypt --channel NAME [--dsn URL] [--format FORMAT] [--output FILE]

FLAGS
  --channel NAME   Channel name to decrypt (e.g. "#wardriving", "wardriving")
                   The "#" prefix is added automatically if missing.
  --dsn URL        Postgres connection string. Defaults to $DATABASE_URL. The DSN
                   carries a password, so prefer the environment variable: a flag
                   shows up in the process list. Access is read-only.
  --format FORMAT  Output format (default: json):
                     json  — Machine-readable JSON array with full metadata
                     html  — Self-contained HTML viewer with search and sorting
                     irc   — Plain-text IRC-style log, one line per message
                     log   — Alias for irc
  --output FILE    Write output to FILE instead of stdout.
  --version        Print version and exit.

EXAMPLES
  # Export #wardriving messages as JSON
  corescope-decrypt --channel "#wardriving"

  # Generate an interactive HTML viewer
  corescope-decrypt --channel wardriving --format html --output wardriving.html

  # Greppable IRC log
  corescope-decrypt --channel "#MeshCore" --format irc --output meshcore.log
  grep "KE6QR" meshcore.log

  # From the Docker container
  docker exec corescope-prod /app/corescope-decrypt --channel "#wardriving"

RETROACTIVE DECRYPTION
  MeshCore hashtag channels use symmetric encryption — the key is derived from the
  channel name. The CoreScope ingestor stores ALL GRP_TXT packets in the database,
  even those it cannot decrypt at ingest time. This tool lets you retroactively
  decrypt messages for any channel whose name you know, even if the ingestor was
  never configured with that channel's key.

  This means you can recover historical messages by simply knowing the channel name.
  Messages whose payload has been scrubbed by the retention roll-off cannot be recovered.

LIMITATIONS
  - Only hashtag channels (shared-secret, name-derived key) are supported.
  - Direct messages (TXT_MSG) use per-peer encryption and cannot be decrypted.
  - Custom PSK channels (non-hashtag) require the raw key, not a channel name.
`)
	}

	flag.Parse()

	if *showVersion {
		fmt.Println("corescope-decrypt", version)
		os.Exit(0)
	}

	if *channelName == "" || *dsn == "" {
		flag.Usage()
		os.Exit(1)
	}

	switch *format {
	case "json", "html", "irc", "log":
	default:
		log.Fatalf("Unknown format: %s (use json, html, irc, or log)", *format)
	}

	// Normalize channel name
	ch := *channelName
	if !strings.HasPrefix(ch, "#") {
		ch = "#" + ch
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	if err := run(ctx, *dsn, ch, *format, *output); err != nil {
		stop()
		log.Fatal(err)
	}
	stop()
}

func run(ctx context.Context, dsn, ch, format, output string) error {
	dbConn, err := dbconn.OpenReadOnly(ctx, dsn)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	db := database.New(dbConn)
	defer db.Close()

	messages, total, decrypted, err := exportChannel(ctx, db, ch, pageSize)
	if err != nil {
		return err
	}

	sort.Slice(messages, func(i, j int) bool {
		return messages[i].Timestamp < messages[j].Timestamp
	})

	log.Printf("Scanned %d GRP_TXT packets, decrypted %d for channel %s", total, decrypted, ch)

	var out []byte
	switch format {
	case "json":
		out, err = json.MarshalIndent(messages, "", "  ")
		if err != nil {
			return fmt.Errorf("JSON marshal: %w", err)
		}
		out = append(out, '\n')
	case "html":
		out, err = renderHTML(messages, ch)
		if err != nil {
			return err
		}
	default: // irc, log
		out = renderIRC(messages)
	}

	if output != "" {
		if err := os.WriteFile(output, out, 0o644); err != nil {
			return fmt.Errorf("write file: %w", err)
		}
		log.Printf("Written to %s", output)
		return nil
	}
	_, err = os.Stdout.Write(out)
	return err
}

// exportChannel scans every GRP_TXT transmission, page by page, and returns the
// ones that decrypt under ch's key, plus how many transmissions it scanned and
// how many it decrypted.
func exportChannel(ctx context.Context, db *database.DB, ch string, limit int) ([]ChannelMessage, int, int, error) {
	key := channel.DeriveKey(ch)
	chHash := channel.ChannelHash(key)

	messages := make([]ChannelMessage, 0)
	total, decrypted := 0, 0
	var afterID int64

	for {
		page, err := db.ListGroupTextTransmissions(ctx, afterID, limit)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("list GRP_TXT transmissions: %w", err)
		}
		if len(page) == 0 {
			return messages, total, decrypted, nil
		}
		afterID = page[len(page)-1].ID

		var pageMessages []ChannelMessage
		var pageIDs []int64
		for _, tx := range page {
			total++

			path, payload, err := splitGroupText(tx.Frame)
			if err != nil {
				continue
			}
			ts, sender, msg, ok := decryptGroupText(key, chHash, payload)
			if !ok {
				continue
			}
			decrypted++

			pageIDs = append(pageIDs, tx.ID)
			pageMessages = append(pageMessages, ChannelMessage{
				Hash:      tx.Hash,
				Timestamp: time.Unix(int64(ts), 0).UTC().Format(time.RFC3339),
				Sender:    sender,
				Message:   msg,
				Channel:   ch,
				RawHex:    tx.Frame.Hex(),
				Path:      path,
			})
		}

		if len(pageIDs) > 0 {
			receptions, err := db.ListObserverReceptions(ctx, pageIDs)
			if err != nil {
				return nil, 0, 0, fmt.Errorf("list observer receptions: %w", err)
			}
			for i := range pageMessages {
				pageMessages[i].Observers = toObservers(receptions[pageIDs[i]])
			}
		}
		messages = append(messages, pageMessages...)
	}
}

// decryptGroupText tries to decrypt a GRP_TXT payload (channel hash byte, 2-byte
// MAC, ciphertext) under key. ok is false when the payload belongs to another
// channel, is too short, fails the MAC, or does not parse.
func decryptGroupText(key []byte, chHash byte, payload []byte) (ts uint32, sender, message string, ok bool) {
	if len(payload) < 3 || payload[0] != chHash {
		return 0, "", "", false
	}
	mac := payload[1:3]
	ciphertext := payload[3:]
	if len(ciphertext) < 16 {
		return 0, "", "", false
	}
	// Truncate to a block boundary for the decryption attempt.
	ciphertext = ciphertext[:len(ciphertext)/16*16]

	plaintext, ok := channel.Decrypt(key, mac, ciphertext)
	if !ok {
		return 0, "", "", false
	}
	ts, sender, message, err := channel.ParsePlaintext(plaintext)
	if err != nil {
		return 0, "", "", false
	}
	return ts, sender, message, true
}

// splitGroupText parses a GRP_TXT frame and returns its path hops (uppercase
// hex) and its payload bytes.
func splitGroupText(frame types.RawFrame) (path []string, payload []byte, err error) {
	env, err := decoder.ParseEnvelope(frame)
	if err != nil {
		return nil, nil, err
	}
	if env.Header.PayloadType != types.PayloadGRP_TXT {
		return nil, nil, fmt.Errorf("not GRP_TXT")
	}
	return env.Path.Hops, env.Payload, nil
}

func toObservers(receptions []transmissions.ObserverReception) []Observer {
	var observers []Observer
	for _, r := range receptions {
		o := Observer{Timestamp: r.ReceivedAt.UTC().Format(time.RFC3339)}
		if r.ObserverName != nil {
			o.Name = *r.ObserverName
		}
		if r.SNR != nil {
			o.SNR = *r.SNR
		}
		if r.RSSI != nil {
			o.RSSI = *r.RSSI
		}
		observers = append(observers, o)
	}
	return observers
}

func renderIRC(messages []ChannelMessage) []byte {
	var b strings.Builder
	for _, m := range messages {
		sender := m.Sender
		if sender == "" {
			sender = "???"
		}
		// Parse RFC3339 timestamp into a compact format
		t, err := time.Parse(time.RFC3339, m.Timestamp)
		if err != nil {
			fmt.Fprintf(&b, "[%s] <%s> %s\n", m.Timestamp, sender, m.Message)
			continue
		}
		fmt.Fprintf(&b, "[%s] <%s> %s\n", t.Format("2006-01-02 15:04:05"), sender, m.Message)
	}
	return []byte(b.String())
}

//go:embed report.html.tmpl
var reportTemplateSource string

var reportTemplate = template.Must(template.New("report").Parse(reportTemplateSource))

// reportPage is the data the HTML report template renders. Messages is encoded
// by html/template as JSON inside the application/json script block, and
// ChannelName is escaped for the HTML context it appears in.
type reportPage struct {
	ChannelName string
	Messages    []ChannelMessage
}

func renderHTML(messages []ChannelMessage, channelName string) ([]byte, error) {
	if messages == nil {
		messages = []ChannelMessage{}
	}
	var b bytes.Buffer
	if err := reportTemplate.Execute(&b, reportPage{ChannelName: channelName, Messages: messages}); err != nil {
		return nil, fmt.Errorf("render HTML report: %w", err)
	}
	return b.Bytes(), nil
}
