#!/bin/sh
# Docker benchmarks for one transport: three 20 s write runs at 256 clients, one at
# 16 clients, then leader kills. Usage: scripts/bench.sh grpc|tcp OUTDIR [TRIALS]
set -e
T=$1; OUT=$(cd "$2" && pwd); TRIALS=${3:-30}
export RAFT_TRANSPORT=$T
# Record every container not in this cluster before each step, so the output shows whether the VM was shared.
others() {
  echo "$(date +%H:%M:%S) $1: $(docker ps --format '{{.Names}}' | grep -v '^raft-kv-' | tr '\n' ' ')| $(docker stats --no-stream --format '{{.Name}} cpu {{.CPUPerc}} mem {{.MemUsage}}' $(docker ps -q --filter name=e2x2-pg) 2>/dev/null)" >> "$OUT/$T-other-containers.txt"
}
docker compose up -d --force-recreate node1 node2 node3 node4 node5 >/dev/null 2>&1
sleep 3
docker compose logs node1 2>&1 | grep -m1 "raft (" > "$OUT/$T-startup.txt" || true
uptime > "$OUT/$T-host-load.txt"
for i in 1 2 3; do
  others "bench256 run$i"
  docker compose run --rm -v "$OUT:/out" bench -clients 256 -duration 20s -json /out/$T-bench256-run$i.json \
    > "$OUT/$T-bench256-run$i.txt" 2>&1
done
others bench16
docker compose run --rm -v "$OUT:/out" bench -clients 16 -duration 20s -json /out/$T-bench16.json > "$OUT/$T-bench16.txt" 2>&1
others failover
go run ./cmd/failover -trials "$TRIALS" -json "$OUT/$T-failover.json" > "$OUT/$T-failover.txt" 2>&1
others end
uptime >> "$OUT/$T-host-load.txt"
