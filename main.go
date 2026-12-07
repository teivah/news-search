// news-search is a news search engine in one binary: `ingest` polls the
// feeds and stores their articles, embedded, in Postgres.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/teivah/news-search/internal/db"
	"github.com/teivah/news-search/internal/ingest"
	"github.com/teivah/news-search/internal/voyage"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: news-search ingest [-interval 2m]")
	}
	_ = godotenv.Load()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch os.Args[1] {
	case "ingest":
		return runIngest(ctx, os.Args[2:])
	default:
		return fmt.Errorf("unknown command %q", os.Args[1])
	}
}

func runIngest(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ExitOnError)
	interval := fs.Duration("interval", 2*time.Minute, "time between two passes; 0 does a single pass")
	if err := fs.Parse(args); err != nil {
		return err
	}

	databaseURL, err := env("DATABASE_URL")
	if err != nil {
		return err
	}
	voyageKey, err := env("VOYAGE_API_KEY")
	if err != nil {
		return err
	}

	pool, err := db.Open(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	return ingest.Run(ctx, pool, voyage.NewClient(voyageKey), *interval)
}

func env(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("%s is not set", key)
	}
	return v, nil
}
