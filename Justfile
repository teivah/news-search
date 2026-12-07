set dotenv-load := true

# List the recipes.
default:
    @just --list

# Start Postgres (pgvector) in the background.
db:
    docker compose up -d

# Poll the feeds and store their new articles; `just ingest -interval 0` does a single pass.
ingest *args:
    go run . ingest {{args}}

# Serve the search page (/) and the JSON API (/search?q=...); `just serve -addr :9000` listens elsewhere.
serve *args:
    go run . serve {{args}}

# Open psql on the database.
psql:
    psql "$DATABASE_URL"

# gofmt, go vet and the tests.
test:
    test -z "$(gofmt -l .)"
    go vet ./...
    go test -race ./...
