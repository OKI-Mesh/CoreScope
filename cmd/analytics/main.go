// Command analytics runs CoreScope's periodic database jobs: the hourly
// rollups, the frequent neighbor-edge rebuild and the node-regions refresh. It
// reads the same config.json as the ingestor and never migrates the schema;
// it waits for the ingestor to do that.
package main

import (
	"context"
	"database/sql"
	"flag"
	"github.com/OKI-Mesh/CoreScope/internal/dbconn"
	"github.com/OKI-Mesh/CoreScope/internal/telemetry"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/config"
	"github.com/OKI-Mesh/CoreScope/internal/database"
)

// schemaWait is how long the service waits for the ingestor to apply migrations.
const schemaWait = 2 * time.Minute

func main() {
	configPath := flag.String("config", "config.json", "path to config file")
	once := flag.Bool("once", false, "run every job once and exit, for building a database that has to look as if the service had run")
	flag.Parse()

	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[analytics] ")

	cfg, warnings, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	for _, w := range warnings {
		log.Print(w)
	}
	dsn := cfg.DB.DSN()
	if dsn == "" {
		log.Fatalf("db: no connection string: set db.connectionString in config.json or DATABASE_URL")
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	check, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	err = waitUntilReady(ctx, schemaWait, readyPoll, func(ctx context.Context) error { return database.AssertReady(ctx, check) })
	check.Close()
	if err != nil {
		log.Fatalf("db: %v", err)
	}

	dbConn, err := dbconn.OpenReadWrite(ctx, dsn)
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	db := database.New(dbConn)
	defer db.Close()
	log.Printf("Postgres opened")

	registry := telemetry.NewRegistry()
	metrics := NewMetrics(registry)
	if *once {
		if err := NewRunner(db, cfg, metrics).RunOnce(ctx, time.Now().UTC()); err != nil {
			log.Fatalf("run once: %v", err)
		}
		return
	}
	metricsServer, err := telemetry.Start(cfg.Telemetry, registry)
	if err != nil {
		log.Fatalf("%v", err)
	}

	api, err := StartInternalAPI(ctx, db, cfg.InternalAPI, metrics)
	if err != nil {
		log.Fatalf("%v", err)
	}

	runner := NewRunner(db, cfg, metrics)
	for _, w := range runner.retention.Warnings() {
		log.Print(w)
	}
	stop := runner.Start(ctx)
	log.Printf("running: rollup every %s, neighbors every %s, node regions every %s, retention every %s",
		runner.schedule.Rollup, runner.schedule.Neighbors, runner.schedule.NodeRegions, runner.schedule.Retention)

	<-ctx.Done()
	log.Printf("stopping")
	stop()
	if api != nil {
		api.Stop()
	}
	metricsServer.Stop(5 * time.Second)
}
