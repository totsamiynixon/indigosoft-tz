#!/usr/bin/env bash
# Run from WSL with the Windows SDK and the distro's Docker engine.
set -euo pipefail
cd "$(dirname "$0")/.."
command -v dotnet.exe >/dev/null

seconds=${1:-1800}
if [[ ! $seconds =~ ^[0-9]+$ ]] || (( 10#$seconds < 5 || 10#$seconds > 86400 )); then
    echo "Expected a duration between 5 and 86400 seconds" >&2
    exit 2
fi

password=$(cat /proc/sys/kernel/random/uuid)
db=$(POSTGRES_PASSWORD="$password" docker run --detach --rm \
    --publish 127.0.0.1::5432 --env POSTGRES_PASSWORD postgres:17-alpine)
trap 'docker stop "$db" >/dev/null' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
for ((i=0; i<60; i++)); do
    if docker exec "$db" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
    sleep 1
done
docker exec "$db" pg_isready -h 127.0.0.1 -U postgres >/dev/null
endpoint=$(docker port "$db" 5432/tcp)
export TICKS_TEST_POSTGRES="Host=127.0.0.1;Port=${endpoint##*:};Database=postgres;Username=postgres;Password=$password"
export TICKS_LOAD_SECONDS="$seconds"
export WSLENV="${WSLENV:+$WSLENV:}TICKS_TEST_POSTGRES/w:TICKS_LOAD_SECONDS/w"
dotnet.exe run -c Release --project tests/Aggregator.IntegrationTests -- \
    -explicit only -class Aggregator.IntegrationTests.Load.LoadTests
