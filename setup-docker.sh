#!/usr/bin/env bash
set -euo pipefail

# ─── 0. Configuration ──────────────────────────────────────────────────
# Inside Docker network, use service names
SERVER_URL="http://spacetimedb:3000"
DB_HOST="pg"

# Colors for better logging
GREEN='\033[0;32m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m' # No Color

log() { echo -e "${BLUE}[setup-docker]${NC} $1"; }
success() { echo -e "${GREEN}[setup-docker]${NC} $1"; }

# Guard against running on host accidentally
if [ ! -d "/src" ] || [ ! -f "/setup-docker.sh" ]; then
    echo "ERROR: This script is intended to run inside the spacetimedb-setup Docker container."
    exit 1
fi

STDB_ROOT="/src/.stdb_cli"
mkdir -p "$STDB_ROOT"

# Use a wrapper function to always include --root-dir
stdb() {
    spacetime --root-dir "$STDB_ROOT" "$@"
}

# ─── 1. Wait for SpacetimeDB ──────────────────────────────────────────────
log "Waiting for SpacetimeDB at $SERVER_URL..."
until curl -s "$SERVER_URL/v1/health" > /dev/null; do
    sleep 1
done
success "SpacetimeDB is online."

# ─── 2. Configure CLI ───────────────────────────────────────────────────
# Ensure 'local' server nickname points to the container
stdb server remove local > /dev/null 2>&1 || true
stdb server add --url "$SERVER_URL" local --default

# ─── 3. Publish bench-ts ─────────────────────────────────────────────────
log "Publishing bench-ts module..."
cd /src/modules/ts-module
if [ ! -d "node_modules" ]; then
    npm install
fi

if ! stdb publish bench-ts -s local -y --anonymous; then
    echo -e "${RED}ERROR: Publish failed.${NC}"
    echo "If you see a 403 Forbidden error, it means the database name is already taken by another identity."
    echo "Try running: docker compose down -v && docker compose up -d"
    exit 1
fi
success "bench-ts published."

# ─── 4. Publish bench-rust ────────────────────────────────────────────────
log "Publishing bench-rust module..."
cd /src/modules/rust-module
if ! stdb publish bench-rust -s local -y --anonymous; then
    echo -e "${RED}ERROR: Publish failed.${NC}"
    exit 1
fi
success "bench-rust published."

# ─── 5. Initialize Postgres Table ──────────────────────────────────────────
log "Initializing Postgres table at $DB_HOST..."
export PGPASSWORD=postgres
until psql -h "$DB_HOST" -U postgres -c "SELECT 1" > /dev/null 2>&1; do
    log "Waiting for Postgres..."
    sleep 1
done

# Create table and hash index for performance
psql -h "$DB_HOST" -U postgres -d bench -c "CREATE TABLE IF NOT EXISTS accounts (id integer PRIMARY KEY, balance bigint NOT NULL)"
psql -h "$DB_HOST" -U postgres -d bench -c "CREATE INDEX IF NOT EXISTS accounts_id_hash_idx ON accounts USING HASH (id)"
success "Postgres initialized."

log "DONE."
touch /src/setup-complete
