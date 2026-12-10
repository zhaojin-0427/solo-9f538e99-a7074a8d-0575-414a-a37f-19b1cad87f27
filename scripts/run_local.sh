#!/usr/bin/env bash
# Run the relay + index + cold backup directly with the system Python (no
# Docker needed).  These are the same entrypoints the Docker image uses.
#
#   bash scripts/run_local.sh          # start (ports 8080/8081/8082)
#   bash scripts/run_local.sh stop    # stop the stack started here
#   bash scripts/run_local.sh status   # health check
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUNTIME="$ROOT/.runtime"
LOGDIR="$RUNTIME/logs"
mkdir -p "$RUNTIME"/relay "$RUNTIME"/index "$RUNTIME"/cold "$LOGDIR"
export PYTHONPATH="$ROOT/src"
export MALLOC_ARENA_MAX=2

cmd="${1:-start}"
if [ "$cmd" = "stop" ]; then
  for name in relay index cold; do
    if [ -f "$RUNTIME/$name.pid" ]; then
      kill "$(cat "$RUNTIME/$name.pid")" 2>/dev/null || true
      rm -f "$RUNTIME/$name.pid"
    fi
  done
  echo "stopped"
  exit 0
fi

if [ "$cmd" = "status" ]; then
  for p in 8080 8081 8082; do
    printf 'port %s: ' "$p"
    curl -fsS --max-time 2 "http://127.0.0.1:$p/health" 2>/dev/null || echo -n "DOWN"
    echo
  done
  exit 0
fi

start_receiver() {
  local name="$1" port="$2"
  if [ -f "$RUNTIME/$name.pid" ] && kill -0 "$(cat "$RUNTIME/$name.pid")" 2>/dev/null; then
    echo "$name already running (pid $(cat "$RUNTIME/$name.pid"))"; return
  fi
  RECEIVER_NAME="$name" nohup python3 -B -m solo_relay.main \
    --role receiver --name "$name" --host 127.0.0.1 --port "$port" \
    --data-dir "$RUNTIME/$name" --log-level INFO >"$LOGDIR/$name.log" 2>&1 &
  echo $! > "$RUNTIME/$name.pid"
  echo "started $name pid $(cat "$RUNTIME/$name.pid") on :$port -> $LOGDIR/$name.log"
}

start_relay() {
  if [ -f "$RUNTIME/relay.pid" ] && kill -0 "$(cat "$RUNTIME/relay.pid")" 2>/dev/null; then
    echo "relay already running (pid $(cat "$RUNTIME/relay.pid"))"; return
  fi
  INDEX_URL="http://127.0.0.1:8081" COLD_URL="http://127.0.0.1:8082" \
  RELAY_BLOCK_WAIT_MS="${RELAY_BLOCK_WAIT_MS:-15000}" \
  RELAY_ALLOW_CODE_PATCH="${RELAY_ALLOW_CODE_PATCH:-1}" \
    nohup python3 -B -m solo_relay.main \
      --role relay --host 127.0.0.1 --port 8080 \
      --data-dir "$RUNTIME/relay" --log-level INFO >"$LOGDIR/relay.log" 2>&1 &
  echo $! > "$RUNTIME/relay.pid"
  echo "started relay pid $(cat "$RUNTIME/relay.pid") on :8080 -> $LOGDIR/relay.log"
}

start_receiver index 8081
start_receiver cold 8082
sleep 1.5
start_relay
sleep 2.5
bash "$0" status
echo
echo "Relay API:      http://127.0.0.1:8080"
echo "Index state:    http://127.0.0.1:8081/state"
echo "Cold state:     http://127.0.0.1:8082/state"
echo "Diagnostics:    http://127.0.0.1:8080/admin/diagnostics"
echo "Stop with:      bash scripts/run_local.sh stop"
