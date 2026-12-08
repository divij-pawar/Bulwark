#!/usr/bin/env bash
# Runs every benchmark against a fresh docker compose stack and renders
# docs/benchmarks.md from the raw results in bench/results/.
#
#   RATE=3000 ./scripts/bench-report.sh        # steady-state order rate
#   SOAK_MIN=60 ./scripts/bench-report.sh      # also run a soak test
#   FROM=drain ./scripts/bench-report.sh       # resume at a stage, keeping earlier results
#   FROM=drain FRESH=1 ./scripts/bench-report.sh  # ...on a freshly created, warmed and seeded stack
#
# Stages: micro seed e2e steady unary spike drain chaos-engine chaos-broker soak replay costsim render
#
# Every number in the README comes from a file this script writes.
set -euo pipefail
cd "$(dirname "$0")/.."

RATE=${RATE:-3000}
SPIKE_BASE=${SPIKE_BASE:-1000}
SOAK_MIN=${SOAK_MIN:-0}
OUT=bench/results
BIN=./bin/bulwark
DC="docker compose"
TOOLS="$DC run --rm -q tools"
FROM=${FROM:-}
mkdir -p bench/results

log() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
# run <stage>: true once the FROM stage has been reached (always, without FROM).
reached=$([ -z "$FROM" ] && echo 1 || echo 0)
run() {
  [ "$1" = "$FROM" ] && reached=1
  [ "$reached" = 1 ]
}

log "build"
make -s build
$DC build -q

if [ -z "$FROM" ]; then
log "fresh stack"
rm -f bench/results/*.json bench/results/*.txt
$DC down -v --remove-orphans >/dev/null 2>&1 || true
$DC up -d --wait >/dev/null
echo "warming up (JIT, connections, healthcheck start period)"
sleep 120

log "host"
python3 - "$OUT/host.json" <<'PY'
import json, os, platform, subprocess, sys
def sh(c):
    try: return subprocess.check_output(c, shell=True, text=True).strip()
    except Exception: return ""
info = {
  "cpu": sh("grep -m1 'model name' /proc/cpuinfo | cut -d: -f2").strip(),
  "threads": os.cpu_count(),
  "avg_mhz_at_start": sh("awk '/MHz/ {s+=$4; n++} END {printf \"%.0f\", s/n}' /proc/cpuinfo"),
  "mem_gb": round(int(sh("awk '/MemTotal/ {print $2}' /proc/meminfo") or 0) / 1048576, 1),
  "kernel": platform.release(),
  "docker": sh("docker version --format '{{.Server.Version}}'"),
  "loadavg_at_start": sh("cut -d' ' -f1-3 /proc/loadavg"),
  "cpu_pressure_at_start": sh("head -1 /proc/pressure/cpu"),
  "go": sh("go version | cut -d' ' -f3"),
}
json.dump(info, open(sys.argv[1], "w"), indent=2)
print(json.dumps(info, indent=2))
PY
elif [ -n "${FRESH:-}" ]; then
log "fresh stack (resuming at $FROM)"
$DC down -v --remove-orphans >/dev/null 2>&1 || true
$DC up -d --wait >/dev/null
sleep 120
curl -fsS -XPOST -H 'X-API-Key: dev-operator-key' localhost:7090/v1/seed \
  -d '{"prefix":"acct","accounts":10000,"collateral":"100000"}'; echo
sleep 10
else
$DC up -d --wait >/dev/null
fi

if run micro; then
log "micro-benchmarks"
GOFLAGS=-buildvcs=false go test -run xxx -bench 'CheckOrder|PositionApply|Mul' -benchmem -benchtime 3s -cpu 1,8 \
  ./internal/pretrade ./internal/ledger ./internal/domain | tee "$OUT/microbench.txt"
fi

if run seed; then
log "seed accounts"
curl -fsS -XPOST -H 'X-API-Key: dev-operator-key' localhost:7090/v1/seed \
  -d '{"prefix":"acct","accounts":10000,"collateral":"100000"}'; echo
sleep 10
fi

if run e2e; then
log "end-to-end + control-plane timings"
$BIN e2e -out "$OUT/e2e.json"
fi

promq() { # promq <file> <query>
  curl -fsS 'localhost:9090/api/v1/query' --data-urlencode "query=$2" > "$OUT/$1"
}

if run steady; then
log "steady state: ${RATE} orders/s over persistent streams"
$TOOLS loadgen -peers gateway:7070 -rps "$RATE" -duration 60s -warmup 10s -stream -accounts 10000 \
  -prices-url http://simulator:7095/v1/prices -out /results/steady-stream.json
promq prom-fill-persist-p99.json 'histogram_quantile(0.99, sum by (le) (rate(bulwark_engine_fill_to_persist_seconds_bucket[1m])))'
promq prom-fill-persist-p50.json 'histogram_quantile(0.5, sum by (le) (rate(bulwark_engine_fill_to_persist_seconds_bucket[1m])))'
promq prom-engine-events-rate.json 'sum(rate(bulwark_engine_events_total[1m]))'
promq prom-pipeline-events-rate.json 'sum(rate(bulwark_records_consumed_total[1m])) + sum(rate(bulwark_sim_events_total[1m])) + sum(rate(bulwark_gateway_decisions_total[1m]))'
fi

if run unary; then
log "steady state: ${RATE} orders/s over unary calls"
$TOOLS loadgen -peers gateway:7070 -rps "$RATE" -duration 30s -warmup 5s -accounts 10000 \
  -prices-url http://simulator:7095/v1/prices -out /results/steady-unary.json
fi

if run spike; then
log "10x spike: ${SPIKE_BASE} -> $((SPIKE_BASE * 10)) orders/s"
$TOOLS loadgen -peers gateway:7070 -rps "$SPIKE_BASE" -scenario spike -spike-mult 10 -duration 30s \
  -spike-duration 30s -warmup 5s -stream -accounts 10000 -prices-url http://simulator:7095/v1/prices -out /results/spike.json
fi

if run drain; then
log "engine capacity: drain a backlog with one replica"
$DC stop engine >/dev/null
$TOOLS loadgen -peers gateway:7070 -rps "$RATE" -duration 60s -warmup 0s -stream -accounts 10000 \
  -prices-url http://simulator:7095/v1/prices -out /results/backlog-load.json
$DC up -d --scale engine=1 engine >/dev/null
$BIN lag -durable -until-zero -out "$OUT/drain-1-replica.json"
$DC up -d --wait --scale engine=2 engine >/dev/null
fi

if run chaos-engine; then
log "chaos: kill an engine replica under load"
$TOOLS loadgen -peers gateway:7070 -rps "$((RATE / 2))" -duration 75s -warmup 0s -stream -accounts 10000 \
  -prices-url http://simulator:7095/v1/prices -out /results/chaos-engine-load.json &
LOAD=$!
$BIN chaos -duration 60s -action "20s=docker kill bulwark-engine-1" -action "40s=docker start bulwark-engine-1" \
  -out "$OUT/chaos-engine.json"
wait $LOAD
fi

if run chaos-broker; then
log "chaos: kill a Kafka broker under load"
$TOOLS loadgen -peers gateway:7070 -rps "$((RATE / 2))" -duration 75s -warmup 0s -stream -accounts 10000 \
  -prices-url http://simulator:7095/v1/prices -out /results/chaos-broker-load.json &
LOAD=$!
$BIN chaos -duration 60s -action "20s=docker kill bulwark-kafka-2-1" -action "45s=docker start bulwark-kafka-2-1" \
  -out "$OUT/chaos-broker.json"
wait $LOAD
$DC up -d --wait kafka-2 >/dev/null
fi

if run soak && [ "$SOAK_MIN" -gt 0 ]; then
  log "soak: ${SOAK_MIN} minutes at $((RATE / 2)) orders/s"
  $TOOLS loadgen -peers gateway:7070 -rps "$((RATE / 2))" -scenario soak -duration "${SOAK_MIN}m" -warmup 0s -stream \
    -accounts 10000 -prices-url http://simulator:7095/v1/prices -out /results/soak.json
fi

if run replay; then
log "replay: rebuild every account from the log and diff against Postgres"
sleep 15 # let the engines commit their last batch
$BIN replay -out "$OUT/replay.json"
fi

if run costsim; then
log "cost simulation (uses the measured drain rate)"
CAP=$(python3 -c "import json; print(int(json.load(open('$OUT/drain-1-replica.json'))['records_per_sec']))")
for t in 0.2 0.35 0.5; do
  $BIN costsim -capacity "$CAP" -trough "$t" -out "$OUT/costsim-trough-$t.json"
done
fi

log "render docs/benchmarks.md"
python3 scripts/render-benchmarks.py
