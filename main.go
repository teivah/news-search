// news-search is a news search engine in one binary: `ingest` polls the
// feeds and stores their articles, embedded, in Postgres, and `serve`
// answers search queries over them.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	"github.com/teivah/news-search/internal/db"
	"github.com/teivah/news-search/internal/ingest"
	"github.com/teivah/news-search/internal/search"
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
		return fmt.Errorf("usage: news-search ingest [-interval 2m] | serve [-addr :8080]")
	}
	_ = godotenv.Load()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch os.Args[1] {
	case "ingest":
		return runIngest(ctx, os.Args[2:])
	case "serve":
		return runServe(ctx, os.Args[2:])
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

	pool, embedder, err := dependencies(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()

	return ingest.Run(ctx, pool, embedder, *interval)
}

func runServe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", ":8080", "address to listen on")
	if err := fs.Parse(args); err != nil {
		return err
	}

	pool, embedder, err := dependencies(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()

	mux := http.NewServeMux()
	searcher := search.New(pool, embedder)
	mux.Handle("GET /{$}", search.Page(searcher))
	mux.Handle("GET /search", search.Handler(searcher))
	server := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	slog.Info("serving", "addr", *addr)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// dependencies opens what both commands need: Postgres and Voyage.
func dependencies(ctx context.Context) (*pgxpool.Pool, *voyage.Client, error) {
	databaseURL, err := env("DATABASE_URL")
	if err != nil {
		return nil, nil, err
	}
	voyageKey, err := env("VOYAGE_API_KEY")
	if err != nil {
		return nil, nil, err
	}
	pool, err := db.Open(ctx, databaseURL)
	if err != nil {
		return nil, nil, err
	}
	return pool, voyage.NewClient(voyageKey), nil
}

func env(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("%s is not set", key)
	}
	return v, nil
}
