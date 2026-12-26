#!/usr/bin/env bash
# Drive a FlowSluice host app (embedded Kafka + H2 + @KafkaListener) for verification.
# Usage: verify.sh <command> [args]   (run with no args for the command list)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
SKILL="$ROOT/.claude/skills/verify"
NAME="${VERIFY_NAME:-default}"
BASE="${VERIFY_PORT_BASE:-19090}"
export VERIFY_H2_PORT=$((BASE + 3)) VERIFY_HTTP_PORT=$((BASE + 4))
export VERIFY_STATE="$ROOT/.verify/$NAME/state"
export VERIFY_EVIDENCE="$ROOT/.verify/$NAME/evidence"
BIN="$SKILL/harness/build/install/harness/bin/harness"
HTTP="http://127.0.0.1:$VERIFY_HTTP_PORT"

java_home() {
  if [[ -n "${VERIFY_JAVA_HOME:-}" ]]; then echo "$VERIFY_JAVA_HOME"; return; fi
  if [[ -x /usr/libexec/java_home ]] && home=$(/usr/libexec/java_home -v 17 2>/dev/null); then echo "$home"; return; fi
  echo "${JAVA_HOME:-}"
}
export JAVA_HOME="$(java_home)"
run_harness() { "$BIN" "$@"; }

alive() { [[ -f "$VERIFY_STATE/$1.pid" ]] && kill -0 "$(cat "$VERIFY_STATE/$1.pid")" 2>/dev/null; }

wait_for() { # wait_for SECONDS DESCRIPTION COMMAND...
  local deadline=$((SECONDS + $1)) what=$2; shift 2
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS >= deadline)); then echo "timed out waiting for $what" >&2; return 1; fi
    sleep 1
  done
}

start_app() {
  alive app && { echo "app already running (pid $(cat "$VERIFY_STATE/app.pid"))"; return; }
  nohup "$BIN" app >>"$VERIFY_STATE/app.log" 2>&1 &
  echo $! >"$VERIFY_STATE/app.pid"
  wait_for 120 "app /ready" curl -sf "$HTTP/ready"
  echo "app ready on $HTTP (pid $(cat "$VERIFY_STATE/app.pid"))"
}

stop() { # stop NAME: kill only the pid we started
  if alive "$1"; then
    local pid; pid=$(cat "$VERIFY_STATE/$1.pid")
    kill "$pid"
    for _ in $(seq 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
    kill -0 "$pid" 2>/dev/null && kill -9 "$pid"
    echo "stopped $1 (pid $pid)"
  fi
  rm -f "$VERIFY_STATE/$1.pid"
}

cmd="${1:-help}"; shift || true
case "$cmd" in
  build)
    "$ROOT/gradlew" -q -p "$SKILL/harness" installDist
    echo "built $BIN" ;;
  launch)
    [[ -x "$BIN" ]] || { echo "no harness build; run: verify.sh build" >&2; exit 1; }
    alive broker && { echo "instance '$NAME' already running; run doctor or cleanup" >&2; exit 1; }
    for port in $VERIFY_H2_PORT $VERIFY_HTTP_PORT; do
      if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
        echo "port $port is taken by another process; set VERIFY_PORT_BASE" >&2; exit 1
      fi
    done
    mkdir -p "$VERIFY_STATE/h2" "$VERIFY_EVIDENCE"
    nohup "$BIN" broker >>"$VERIFY_STATE/broker.log" 2>&1 &
    echo $! >"$VERIFY_STATE/broker.pid"
    wait_for 90 "broker" grep -q "VERIFY BROKER READY" "$VERIFY_STATE/broker.log"
    start_app ;;
  app-stop) stop app ;;
  app-start) start_app ;;
  doctor)
    ok=1
    for proc in broker app; do
      if alive "$proc"; then echo "ok   $proc pid $(cat "$VERIFY_STATE/$proc.pid")"; else echo "FAIL $proc not running"; ok=0; fi
    done
    kafka_port=$(sed 's/.*://' "$VERIFY_STATE/bootstrap" 2>/dev/null || echo none)
    for pair in "broker:$kafka_port" "broker:$VERIFY_H2_PORT" "app:$VERIFY_HTTP_PORT"; do
      proc=${pair%%:*}; port=${pair##*:}
      owner=$(lsof -nP -iTCP:"$port" -sTCP:LISTEN -t 2>/dev/null | head -1 || true)
      if [[ -n "$owner" && -f "$VERIFY_STATE/$proc.pid" && "$owner" == "$(cat "$VERIFY_STATE/$proc.pid")" ]]; then
        echo "ok   port $port owned by $proc"
      else echo "FAIL port $port owner=${owner:-none}, expected $proc"; ok=0; fi
    done
    if curl -sf "$HTTP/ready" >/dev/null; then echo "ok   partitions assigned"; else echo "FAIL app not ready"; ok=0; fi
    if run_harness sql "SELECT COUNT(*) FROM flowsluice_policy" >/dev/null 2>&1; then echo "ok   policy table reachable"
    else echo "FAIL policy table unreachable"; ok=0; fi
    ((ok)) && echo "doctor: healthy" || { echo "doctor: unhealthy"; exit 1; } ;;
  status) curl -sf "$HTTP/status" ;;
  pause|resume)
    curl -sf -X POST "$HTTP/$cmd?topic=${1:?topic}&by=${3:-verify}&reason=$(printf %s "${2:-}" | sed 's/ /%20/g')" ;;
  produce) run_harness produce "${1:?topic}" "${2:?prefix}" "${3:?count}" ;;
  sql) run_harness sql "${1:?statement}" ;;
  consumed) # consumed TOPIC [PREFIX]: number of delivered records, and duplicates
    f="$VERIFY_EVIDENCE/consumed.log"; touch "$f"
    total=$(awk -F'\t' -v t="${1:?topic}" -v p="${2:-}" '$1==t && index($2,p)==1' "$f" | wc -l | tr -d ' ')
    uniq=$(awk -F'\t' -v t="$1" -v p="${2:-}" '$1==t && index($2,p)==1 {print $2}' "$f" | sort -u | wc -l | tr -d ' ')
    echo "topic=$1 prefix=${2:-*} delivered=$total distinct=$uniq duplicates=$((total - uniq))" ;;
  wait-state) # wait-state TOPIC OBSERVED [SECONDS]
    wait_for "${3:-30}" "$1 to be $2" bash -c "curl -sf '$HTTP/status' | awk -F'\t' -v t='orders-group/$1' -v s='$2' '\$1==t && \$3==s {f=1} END {exit !f}'"
    echo "$1 is $2" ;;
  snapshot) # snapshot LABEL: write status, policy rows and delivery counts to evidence/LABEL.txt
    out="$VERIFY_EVIDENCE/${1:?label}.txt"
    { echo "# $1 at $(date -u +%FT%TZ)"; echo "## status"; curl -sf "$HTTP/status" || echo "(app down)"
      echo "## flowsluice_policy"; run_harness sql "SELECT * FROM flowsluice_policy ORDER BY destination" || true
      echo "## delivered"; "$0" consumed orders-a; "$0" consumed orders-b; } >"$out" 2>&1
    echo "wrote $out" ;;
  cleanup)
    stop app; stop broker
    rm -rf "$VERIFY_STATE"
    echo "removed $VERIFY_STATE; evidence kept in $VERIFY_EVIDENCE" ;;
  *)
    sed -n '2,3p' "$0"
    echo "commands: build | launch | doctor | status | pause TOPIC [REASON] [BY] | resume TOPIC [REASON] [BY]"
    echo "          produce TOPIC PREFIX COUNT | sql STATEMENT | consumed TOPIC [PREFIX] | wait-state TOPIC STATE [SECONDS]"
    echo "          app-stop | app-start | snapshot LABEL | cleanup"
    echo "env: VERIFY_NAME=$NAME VERIFY_PORT_BASE=$BASE -> h2 $VERIFY_H2_PORT, http $VERIFY_HTTP_PORT (kafka port: \$VERIFY_STATE/bootstrap)" ;;
esac
