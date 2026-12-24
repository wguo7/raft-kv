# raft-kv

A linearizable key-value store replicated with Raft, written in Go. Nodes talk to each other over gRPC with Protocol Buffers (`google.golang.org/grpc`, `google.golang.org/protobuf`); the only other dependency is the Porcupine linearizability checker in the test harness. It is a from-scratch implementation for learning and demonstrating how consensus behaves under failure, with a Jepsen-style fault-injection harness and benchmarks on a 5-node Docker cluster.

## Run it

```sh
docker compose up -d --build                 # 5 nodes, HTTP on localhost:8081-8085
curl localhost:8081/status                   # shows the leader's id; node N listens on localhost:808N
curl -X PUT -d hello localhost:8083/kv/greeting     # if the leader is node 3
curl localhost:8083/kv/greeting              # a follower answers 421 and names the leader in X-Leader

docker compose run --rm bench -clients 256 -duration 20s    # write benchmark, inside the cluster network
go run ./cmd/failover -trials 30                            # kill the leader 30 times, time recovery
scripts/bench.sh grpc bench/results-2026-11-19              # all of the above for one transport, raw output to the folder
RAFT_TRANSPORT=tcp docker compose up -d --force-recreate    # same cluster on the net/rpc transport

go test ./...                                               # unit tests, rule tests, transport tests, 10 harness runs
RAFTKV_WIRE=grpc go test ./...                              # the same, with harness messages sent over gRPC
RAFTKV_WIRE=grpc go test ./harness -run TestJepsen -v -args -seeds 300   # 300 randomized fault runs over gRPC
python3 scripts/mutation_test.py                            # does the harness catch planted bugs?
scripts/native_bench.sh OUTDIR                              # five plain processes, no Docker, real fsync on macOS
```

## Results

Measured on 2026-11-19 on one Apple M-series Mac: five node containers and the load generator in a 6-CPU Linux VM (colima, a Docker runtime for macOS), each node with its WAL on its own Docker volume. The gRPC and net/rpc runs ran back to back on the same cluster with `scripts/bench.sh`, 14:46 to 14:52. The only other container on the VM was an idle PostgreSQL database (0.00 to 0.16% CPU, logged before every step in `*-other-containers.txt`). The Mac's 1-minute load average was 5.8 to 7.1 on 12 cores (VM load was not recorded). Raw output is in `bench/results-2026-11-19/`. The failover medians are computed from the per-trial times in `*-failover.json`; the printed summaries in `*-failover.txt` came from a version of the tool that reported the upper of the two middle values (238 and 229 ms), since fixed. An earlier run that afternoon, with the same database container present, is in `bench/results-2026-11-19/shared-vm-first-run/`. Runs from October and December are compared further down.

| Measurement | gRPC (default) | net/rpc (`-transport tcp`) |
|---|---|---|
| Write throughput, 256 concurrent clients, three 20 s runs | 72,633, 82,619 and 82,950 acknowledged writes/s | 66,839, 87,696 and 74,423 acknowledged writes/s |
| Write latency in those runs | p50 2.7 ms; p99 7.6 ms without an election, 13.5 ms with one; max 776 ms | p50 2.5 to 2.6 ms; p99 7.3 ms without an election, 13.4 to 16.2 ms with; max 877 ms |
| New terms observed during those runs (elections) | 1 (run 1) | 5 (3 in run 1, 2 in run 3) |
| Write throughput, 16 clients, one 20 s run | 14,755 writes/s, p50 1.02 ms (1 election, max 1.33 s) | 12,334 writes/s, p50 1.00 ms (2 elections, max 2.00 s) |
| Leader killed with `docker kill`, 30 trials: kill to first committed write | min 191, median 237, p90 274, p95 285, max 309 ms; 28 of 30 under 300 ms | min 190, median 227, p90 286, p95 305, max 360 ms; 27 of 30 under 300 ms |

| Other checks | Result |
|---|---|
| Fault-injection harness over gRPC, 300 seeded runs (2026-11-19) | 3.69 million client operations (131 with unknown outcome), 1,604 elections, 13,738 snapshots restored, 4.85 million Raft messages through gRPC; every history linearizable, no safety violation |
| Fault-injection harness, in-process delivery, 300 seeded runs (2026-10-20) | 10.4 million client operations (117 with unknown outcome), 1,567 elections, 44,196 snapshots restored; no non-linearizable history and no safety violation reported |
| The same harness, repeated (2026-12-23) | 12.9 million client operations (107 with unknown outcome), 1,605 elections, 54,792 snapshots restored; every history linearizable, no safety violation |
| Both again after the snapshot fixes (2026-12-23; item 5 under Bugs found) | in-process: 14.6 million client operations (130 with unknown outcome), 1,624 elections, 59,053 snapshots restored; over gRPC: 3.01 million (106), 1,605 elections, 10,394 snapshots restored; every history linearizable, no safety violation |
| Mutation test, 7 planted Raft bugs | harness alone catches 4 or 5 of 7 depending on the run; harness plus rule tests catch 7 of 7 (`results/mutation.txt`) |

A write counts once the leader has it on a majority of disks and has applied it. Inside the VM an fsync may return before the data reaches the Mac's physical disk. With a real fsync on macOS (F_FULLFSYNC), the same five nodes run as plain processes sustained 11,838 writes/s in October and 10,866 in December (next table).

Every slow run had an election in it. Without one, gRPC ran at 82,619 and 82,950 writes/s and net/rpc at 87,696 (one run). net/rpc was slightly ahead on throughput and on p50 latency in all three 256-client runs (2.5 to 2.6 ms against 2.7 ms), but three runs per transport are too few to call a difference this small, and the gap between two runs of one transport is larger.

The elections happened with no fault injected: 9 across the 8 write runs, in the first run on both transports, in both 16-client runs, and in one later net/rpc run. Their cause has not been traced. Each first run began about 3 seconds after the cluster started, so those may be the cluster still settling; the script does not yet wait for a stable leader before measuring. The others may be a node stalled past the 150 ms election timeout by the busy host. Both are guesses, not measurements. Failover time is dominated by that election timeout, 150 to 300 ms, the range the Raft paper suggests. Lowering it shortens failover at the cost of more spurious elections on a loaded host.

### Runs on other dates

| Measurement | Date and setup | Result |
|---|---|---|
| Write throughput, 256 clients, three 20 s runs | 2026-10-20, Docker, net/rpc | 93,148, 84,412 and 67,083 writes/s, no elections |
| Leader killed, 30 trials: kill to first committed write | 2026-10-20, Docker, net/rpc | median 252 ms (the tool printed 253, the upper of the two middle values), p90 295 ms; 27 of 30 under 300 ms |
| Memory per node before snapshots were added | 2026-10-20, Docker, read after 4.7 million log entries | 1.16 to 1.35 GiB |
| Memory per node with snapshots | 2026-10-20, Docker, read once right after about 5.6 million writes | 58 to 89 MiB |
| Memory per node with snapshots | 2026-12-23, plain macOS processes, sampled every 10 s during 60 s of writes | 82 to 158 MiB, no upward trend after the first 30 s |
| Writes with every fsync forced to the physical disk, 256 clients | 2026-10-20, plain macOS processes, 8 s, before snapshots were added, host load not recorded | 11,838 writes/s, p50 21 ms, p99 32 ms |
| Writes with every fsync forced to the physical disk, 256 clients | 2026-12-23, plain macOS processes, 60 s, with snapshots, host load average 8.0 | 10,866 writes/s, p50 20 ms, p99 107 ms |

The two memory readings with snapshots are not directly comparable. October's is `docker stats` once the load had stopped, and December's is each process's resident memory while it was writing. The two forced-fsync runs differ in length, code version and probably host load, so the gap between them has no single known cause.

Output is in `results/`, `bench/results-2026-10-20/` and `bench/results-2026-12-23/`. The October memory, forced-fsync and in-process harness figures were not saved to files at the time. `bench/results-2026-10-20/` holds their terminal output, copied into the repository on 2026-12-23. `scripts/native_bench.sh` reruns the December measurements. The snapshot fixes came after every benchmark above. Three 20-second forced-fsync runs each of the code before and after them, interleaved, had medians of 10,550 and 10,625 writes/s (`bench/results-2026-12-23/snapshot-fix-bench.txt`).

Until 2026-12-23 the harness logged a history the linearizability checker could not finish within 60 seconds instead of failing on it. The full logs of the November and December runs show no such case. Only the summary line of the October run was kept, so that run cannot be checked for it. The harness now fails on one.

## Design

The Raft core (`raft/`) does leader election with pre-vote, so a node that was partitioned away cannot inflate the term and depose a healthy leader when it returns. Leaders step down when they lose contact with a majority (check-quorum), so clients stop sending them writes that cannot commit. A new leader appends a no-op entry so that entries from earlier terms commit (Raft paper, section 5.4.2). A follower that rejects AppendEntries says where its log diverges, so the leader backs up a whole term per round trip.

For durability and throughput, the leader appends proposals to its write-ahead log without syncing and a single flusher goroutine syncs them in batches (group commit); the leader counts itself toward a commit majority only up to what it has synced. Followers sync before acknowledging. Term and vote are written atomically (temp file, fsync, rename, directory fsync) before any reply that depends on them. Each WAL record carries a CRC32, and a torn record at the tail is cut off on restart.

The KV layer snapshots its map and client-session table every 100,000 entries. The node then starts a new WAL segment and deletes the oldest segments, up to the first with entries the snapshot does not cover. A follower that has fallen behind the leader's snapshot receives it through InstallSnapshot.

In the KV layer (`kv/`), every operation, reads included, goes through the log, so reads are linearizable without leases. Each client session carries a sequence number, and a retried command returns its first result instead of applying twice.

Clients use HTTP.

## Transport

Nodes send AppendEntries, RequestVote and InstallSnapshot to each other as gRPC calls. The messages are defined in `proto/raft.proto`, and the generated Go code is checked in under `proto/raftpb/` (regenerate with `protoc --proto_path=proto --go_out=proto/raftpb --go_opt=paths=source_relative --go-grpc_out=proto/raftpb --go-grpc_opt=paths=source_relative proto/raft.proto`). `transport/grpc.go` implements the same `raft.Transport` interface as the original net/rpc transport in `transport/tcp.go`, which stays available with `kvnode -transport tcp` (or `RAFT_TRANSPORT=tcp` for Docker Compose).

Each node holds one HTTP/2 connection per peer and lets gRPC reconnect after a peer restarts. The reconnect backoff is capped at 1 s instead of gRPC's default 120 s, so a restarted follower rejoins within about a second. The Raft core gives every outgoing call its RPC timeout as a context deadline (by default the minimum election timeout, four times that for a snapshot), which gRPC enforces on the caller's side. Stopping a node cancels its outgoing calls. A peer that dies without closing its socket costs one timed-out call; keepalive (a ping after 10 s without traffic) then closes the dead connection so the next call redials. The message size limit is raised from 4 MB to 256 MB because a large AppendEntries batch or a snapshot, sent in one message, can exceed 4 MB. Protocol Buffers cannot tell an empty `bytes` field from an absent one, but the log can: a nil entry is the no-op a new leader appends, and an empty one is a client command, so each entry carries an explicit `noop` flag.

Why gRPC over net/rpc: the wire format is a schema in its own file that any language can generate code from, while net/rpc's gob encoding is Go-only and its schema is whatever the Go structs are. Fields can be added later without breaking nodes that run the old version. Deadline propagation and reconnect are part of the library instead of code in this repository. On these benchmarks throughput and median latency are the same within run-to-run noise (table above).

## Testing

In the fault-injection harness (`harness/`), each run starts five nodes in one process on a simulated network and runs six clients doing gets, puts and appends on three keys. Meanwhile a nemesis (Jepsen's term for the fault injector) picks faults from a seed: random partitions, isolating the leader, leaving the leader with one follower, a bridge topology, one-way links, crashes that lose unsynced writes, crash-and-reboot mid-election, 10% message loss and delays near the heartbeat interval. Batch size and snapshot interval also vary per seed. After the faults the network heals and every node that is down restarts. The harness then checks:

- the client history is linearizable (checked per key with Porcupine, a linearizability checker, where an operation whose outcome the client never learned may take effect at any later time),
- no two nodes lead the same term, and no node votes twice in a term,
- every new leader holds every entry any node has applied,
- every node applies the same command at each index, in order,
- the cluster makes progress within 2 seconds of healing and all nodes converge.

The network is simulated in-process, not a real one cut with iptables as Jepsen does. With `RAFTKV_WIRE=grpc`, each node in the harness also runs a real gRPC server on a loopback port: the simulated network still decides which messages are dropped, delayed or partitioned, and every message it delivers is encoded as Protocol Buffers and sent through the gRPC transport. Timing on real sockets between machines is covered by the Docker benchmarks.

The rule tests (`raft/rules_test.go`) are three deterministic tests for rules whose violations need timing too precise for random faults to hit reliably: a vote survives a crash, a leader never commits an earlier-term entry by counting replicas (Raft paper, figure 8), and a follower commits only the prefix the leader's RPC vouched for.

The harness keeps each node's log in memory, so it does not exercise the files on disk. `raft/storage_crash_test.go` covers those: it stops a snapshot install after each storage write in turn and reloads the files, and it runs random appends, truncations, snapshots and restarts against a plain in-memory log.

The mutation test (`scripts/mutation_test.py`) reintroduces seven classic Raft bugs one at a time into a scratch copy and reports which test layer catches each.

`.github/workflows/ci.yml` runs all of the tests on Linux on every push, the harness once in process and once over gRPC (10 seeds each), and the race detector on everything but the harness.

## Bugs found while building it

The partition harness passed the finished Raft core on its first runs. The first four bugs below came from code review and from running the Docker benchmark, and the fifth from a review on 2026-12-23.

1. Followers acknowledged entries they had not synced. A follower that already held an entry (written while it was leader, never synced) replied success without an fsync, so the leader could count a replica that a crash would erase. Found in review before the first test run.
2. Election storms after a restart. After all nodes restarted with millions of entries, the new leader committed the whole backlog at once and the apply loop copied it while holding the node lock. Heartbeats stalled past the election timeout and leadership changed repeatedly (the term rose from 7 to 12 within a few seconds). Fixed by applying in batches of 1,024.
3. Elections under sustained load. Without log compaction, each node held every entry in memory, about 1.2 GiB per node after a few million writes. The likely cause of the stalls is that growing that slice copied hundreds of megabytes under the node lock, but this was not measured directly. A benchmark run saw 4 elections in 20 seconds and a 2.2 s worst-case write (`bench/results-2026-10-20/before-snapshots.txt`). Fixed by snapshots and a segmented WAL. The three October runs after the fix had 0 elections (`results/`). Some of the November runs had elections again, for a cause not yet traced (see Results).
4. A slow fsync could trigger an election. A follower reset its election timer before syncing, so a sync longer than the timeout made it campaign against a live leader as soon as the sync finished. Fixed by restarting the timer after the sync.
5. Overwritten entries could return after a restart, in two ways. Installing a snapshot saved it before cutting off the follower's conflicting log, so a crash between the two writes reloaded the snapshot with the stale entries after it. Separately, saving a snapshot deleted every WAL segment it fully covered, including one that recorded a truncation, while an older segment still held the truncated entries. The harness missed both because its storage is in memory. Fixed by truncating first and by deleting segments strictly oldest first, with tests that fail on the old code (`raft/storage_crash_test.go`).

The harness itself was too weak at first: it caught 3 of the 7 planted bugs. Adding vote and leader-completeness checks, crash-and-reboot faults, slow links, and small replication batches raised that to 4 or 5, and the three rule tests cover the rest.

## Limitations

- Membership is fixed at startup; there is no joint-consensus reconfiguration.
- Snapshots are sent in one RPC, not in chunks, which is fine for the benchmark's 100,000 keys but not for large state.
- Reads go through the log. ReadIndex or leader leases would make them cheaper.
- The Docker numbers come from one machine, so network latency between nodes is far below a real deployment's. The disk is the VM's virtual disk, and an fsync inside the VM may return before the data reaches the Mac's physical disk. For a conservative number, use the runs as plain macOS processes, where Go's fsync forces data to the physical disk (F_FULLFSYNC): 11,838 and 10,866 acknowledged writes/s with 256 clients.
