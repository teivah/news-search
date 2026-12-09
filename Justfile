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

# Score the search on the frozen corpus; `just eval -v` lists each query's results, `just eval -ungrouped` scores it without story grouping, `just eval -keyword-only` as when Voyage is down.
eval *args:
    go run . eval {{args}}

# Freeze the feeds as they are now under eval/feeds, replacing the earlier capture.
eval_capture:
    go run . eval capture

# Ask Jev for the judgments missing: article grades, and which articles tell the same story (needs JEV_API_KEY).
eval_judge:
    go run . eval judge

# Open psql on the database.
psql:
    psql "$DATABASE_URL"

# gofmt, go vet and the tests.
test:
    test -z "$(gofmt -l .)"
    go vet ./...
    go test -race ./...
