package main

import (
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/ingeststats"
	"github.com/prometheus/client_golang/prometheus"
)

// ingestCollector exposes the ingest counters and the per-source MQTT state as
// Prometheus metrics. It reads the same snapshot the stats file is written
// from, at scrape time.
type ingestCollector struct {
	store *Store

	transmissions   *prometheus.Desc
	observations    *prometheus.Desc
	duplicates      *prometheus.Desc
	nodeUpserts     *prometheus.Desc
	observerUpserts *prometheus.Desc
	writeErrors     *prometheus.Desc
	signatureDrops  *prometheus.Desc
	walCommits      *prometheus.Desc
	backfills       *prometheus.Desc

	watchdogTick     *prometheus.Desc
	watchdogPanics   *prometheus.Desc
	watchdogLogDrops *prometheus.Desc

	sourceConnected   *prometheus.Desc
	sourcePackets     *prometheus.Desc
	sourcePackets5m   *prometheus.Desc
	sourceConnects    *prometheus.Desc
	sourceDisconnects *prometheus.Desc
	sourceLastPacket  *prometheus.Desc
	sourceLastReceipt *prometheus.Desc
	sourceLastMessage *prometheus.Desc
}

// newIngestCollector builds the collector for store.
func newIngestCollector(store *Store) *ingestCollector {
	d := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc("corescope_ingest_"+name, help, labels, nil)
	}
	return &ingestCollector{
		store:           store,
		transmissions:   d("transmissions_inserted_total", "Transmissions written to the database."),
		observations:    d("observations_inserted_total", "Observations written to the database."),
		duplicates:      d("duplicate_transmissions_total", "Transmissions that were already stored."),
		nodeUpserts:     d("node_upserts_total", "Node rows inserted or updated."),
		observerUpserts: d("observer_upserts_total", "Observer rows inserted or updated."),
		writeErrors:     d("write_errors_total", "Database writes that failed."),
		signatureDrops:  d("signature_drops_total", "Packets dropped for a bad signature."),
		walCommits:      d("wal_commits_total", "Write transactions committed."),
		backfills:       d("backfill_updates_total", "Rows updated by each backfill.", "name"),

		watchdogTick:     d("watchdog_last_tick_timestamp_seconds", "Unix time of the liveness watchdog's last tick; 0 before the first."),
		watchdogPanics:   d("watchdog_panics_total", "Panics the liveness watchdog recovered from."),
		watchdogLogDrops: d("watchdog_log_drops_total", "Watchdog log lines dropped because the log writer was stuck."),

		sourceConnected:   d("source_connected", "1 while the MQTT source is connected.", "source"),
		sourcePackets:     d("source_packets_total", "Packets received from the MQTT source.", "source"),
		sourcePackets5m:   d("source_packets_last_5m", "Packets received from the MQTT source in the last five minutes.", "source"),
		sourceConnects:    d("source_connects_total", "Times the MQTT source connected.", "source"),
		sourceDisconnects: d("source_disconnects_total", "Times the MQTT source disconnected.", "source"),
		sourceLastPacket:  d("source_last_packet_timestamp_seconds", "Unix time of the source's last packet; 0 if none yet.", "source"),
		sourceLastReceipt: d("source_last_receipt_timestamp_seconds", "Unix time the broker last delivered anything for the source; 0 if never.", "source"),
		sourceLastMessage: d("source_last_message_timestamp_seconds", "Unix time the source's last message was written; 0 if never.", "source"),
	}
}

// Describe implements prometheus.Collector.
func (c *ingestCollector) Describe(ch chan<- *prometheus.Desc) {
	prometheus.DescribeByCollect(c, ch)
}

// Collect implements prometheus.Collector.
func (c *ingestCollector) Collect(ch chan<- prometheus.Metric) {
	c.collect(c.store.StatsSnapshot(time.Now().UTC()), ch)
}

func (c *ingestCollector) collect(snap ingeststats.Stats, ch chan<- prometheus.Metric) {
	counter := func(d *prometheus.Desc, v int64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(v), labels...)
	}
	gauge := func(d *prometheus.Desc, v int64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(v), labels...)
	}
	counter(c.transmissions, snap.TxInserted)
	counter(c.observations, snap.ObsInserted)
	counter(c.duplicates, snap.DuplicateTx)
	counter(c.nodeUpserts, snap.NodeUpserts)
	counter(c.observerUpserts, snap.ObserverUpserts)
	counter(c.writeErrors, snap.WriteErrors)
	counter(c.signatureDrops, snap.SignatureDrops)
	counter(c.walCommits, snap.WALCommits)
	for name, n := range snap.BackfillUpdates {
		counter(c.backfills, n, name)
	}
	gauge(c.watchdogTick, snap.WatchdogLastTickUnix)
	counter(c.watchdogPanics, snap.WatchdogPanicCount)
	counter(c.watchdogLogDrops, snap.WatchdogLogDropCount)

	for _, src := range snap.SourceStatuses {
		connected := int64(0)
		if src.Connected {
			connected = 1
		}
		gauge(c.sourceConnected, connected, src.Name)
		counter(c.sourcePackets, src.PacketsTotal, src.Name)
		gauge(c.sourcePackets5m, src.PacketsLast5m, src.Name)
		counter(c.sourceConnects, src.ConnectCount, src.Name)
		counter(c.sourceDisconnects, src.DisconnectCount, src.Name)
		gauge(c.sourceLastPacket, src.LastPacketUnix, src.Name)
	}
	for name, live := range snap.SourceLiveness {
		gauge(c.sourceLastReceipt, live.LastReceiptUnix, name)
		gauge(c.sourceLastMessage, live.LastMessageUnix, name)
	}
}
