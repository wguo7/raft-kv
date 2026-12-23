#!/bin/sh
# Five nodes as plain processes on this machine, no Docker, then one write run at
# 256 clients. On macOS Go's fsync is F_FULLFSYNC, so every commit reaches the
# physical disk. Also samples each node's resident memory while the run goes on.
# Usage: scripts/native_bench.sh OUTDIR [SECONDS]
set -e
OUT=$(cd "$1" && pwd); SECS=${2:-60}
cd "$(dirname "$0")/.."
TMP=$(mktemp -d); PIDS=
trap 'kill $PIDS 2>/dev/null; wait 2>/dev/null; rm -rf "$TMP"' EXIT
go build -o "$TMP/" ./cmd/kvnode ./cmd/kvbench
C=; N=
for i in 1 2 3 4 5; do C="$C,$i=127.0.0.1:1710$i:1808$i"; N="$N,127.0.0.1:1808$i"; done
for i in 1 2 3 4 5; do
  "$TMP/kvnode" -id $i -cluster "${C#,}" -data "$TMP/data$i" 2> "$TMP/node$i.log" & PIDS="$PIDS $!"
done
sleep 3
uptime > "$OUT/native-host-load.txt"
"$TMP/kvbench" -nodes "${N#,}" -clients 256 -duration "${SECS}s" -json "$OUT/native-bench256.json" > "$OUT/native-bench256.txt" 2>&1 & B=$!
: > "$OUT/native-memory.txt"
T=0
while kill -0 $B 2>/dev/null; do
  sleep 10; T=$((T + 10))
  echo "${T}s, resident MB per node: $(for p in $PIDS; do ps -o rss= -p $p; done | awk '{printf "%d ", $1/1024}')" >> "$OUT/native-memory.txt"
done
wait $B
cat "$OUT/native-bench256.txt" "$OUT/native-memory.txt"
