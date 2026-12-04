# Core commands; run `just --list` for the full set.
default:
    @echo "mcap-lake — common commands (run 'just --list' for all):"
    @echo "  just run        full pipeline: download logs if needed -> convert -> ingest -> query"
    @echo "  just batch      convert + ingest only (no download/query)"
    @echo "  just query      interactive DuckDB on top of the lake"
    @echo "  just wipe-all   tear all docker infra down"

# Runs the batch pipeline (ulg -> mcap conversion + mcap -> iceberg ingest).
batch:
    docker compose --profile batch up -d --build minio-init iceberg-rest
    docker compose --profile batch up --build --no-deps ulog-converter
    docker compose --profile batch up --build --no-deps rust-ingest
# Infra + bucket-init come up detached first.  Then the two jobs run attached
# so `up` streams their logs live Each `up` returns when its job exits.  Infra
# is left up so `query`/`run` can read the lake immediately; `just down` to stop it.

# Stops the stack, keeping all volumes/data.
down:
    docker compose down

# Removes all docker infra: containers, networks, and named volumes (i.e. all data).
wipe-all:
    docker compose --profile "*" down -v --remove-orphans
# --profile "*" + --remove-orphans so the batch/query profile containers get torn down
# too; otherwise they can linger as orphans, holding the network open so it (and their
# volumes) can't be pruned.
# Images are left alone (see `uninstall` to also drop them). Good before rm'ing the repo, or
# to rerun fully clean. The mcap bucket is wiped too, forcing a re-conversion on the next run.

# Full uninstall, for getting the project off your machine fully: everything `wipe-all` does, plus
# ALL images (built ones AND the pulled minio/iceberg base images). Next run re-pulls and
# rebuilds from scratch. Host files (the data/raw log cache, etc.) are left untouched.
uninstall:
    docker compose --profile "*" down -v --remove-orphans --rmi all

# Starts up the Iceberg catalog
infra-up:
    docker compose up -d iceberg-rest

# Resets the lake (catalog + warehouse) for a clean mcap re-ingest, no ulog -> mcap re-conversion.
reset-lake: infra-up
    docker compose exec iceberg-rest sh -c 'rm -f /data/iceberg_rest.db*'
    docker compose restart iceberg-rest
    docker compose exec minio sh -c 'mc alias set root http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc rm --recursive --force root/warehouse'

# Starts up the iceberg catalog and drops you into an interactive DuckDB session 
query: infra-up
    docker compose --profile query run --rm duckdb

# Runs unit tests for ulog conversion and mcap ingest
test-ulog:
    uv run --directory ulog_conversion --group dev python -m pytest

# Runs unit tests for mcap ingest
test-ingest:
    cargo test --manifest-path mcap_ingest/Cargo.toml

# Formatting + type check for the mcap ingest workspace (ingest-core, ingest-batch, ingest-worker).
check-ingest:
    cargo fmt --manifest-path mcap_ingest/Cargo.toml --all --check
    cargo check --manifest-path mcap_ingest/Cargo.toml --workspace

fmt-ingest:
    cargo fmt --manifest-path mcap_ingest/Cargo.toml --all

test: check-ingest test-ulog test-ingest

# Download logs into data/raw. To respect DroneCode's servers, it will only download up to 25 logs.
download-logs:
    mkdir -p data/raw
    HOST_UID=$(id -u) HOST_GID=$(id -g) docker compose --profile download run --build --rm ulog-download

# Trickles ulog files into the ulog bucket one at a time (for worker-mode demo), so the
# converter/ingest workers process arrivals via notifications instead of all at once.
# DELAY is seconds between uploads. Requires infra (and the workers) to already be up.
feed delay="5":
    FEED_DELAY={{delay}} docker compose --profile worker up -d ulog-feed

# View the logs for the feed, ingest-worker, and converter-worker containers
attach-worker:
    docker compose logs -f converter-worker ingest-worker ulog-feed

# Runs the worker pipeline end-to-end: downloads .ulgs, stands up infra + the long-running
# workers with an EMPTY ulog bucket (SEED_ON_INIT=false), then trickles the files in so you
# can watch them flow through conversion + ingestion. DELAY = seconds between feeds.
# Tip: start from a clean lake (`just wipe-all`) for a true from-scratch trickle.
run-worker delay="5": download-logs
    SEED_ON_INIT=false docker compose --profile worker up -d --build converter-worker ingest-worker
    just feed {{delay}}
    @echo "workers are running — follow them with 'just attach-worker'"

# Runs the pipeline end-to-end.  Downloads .ulgs if necessary, converts to mcap,
# ingests mcap into iceberg, starts an interactive query session
run: download-logs batch query
