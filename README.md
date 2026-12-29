# AgentSpaces Perf

Performance testing, stress testing, and benchmarking for
[AgentSpaces](https://github.com/badmonkeyai/AgentSpaces), Bad Monkey AI's open-source peer-to-peer coordination framework for AI agents and services. The project follows
the approach the Embabel project takes for its performance work:
[JMH](https://github.com/openjdk/jmh) microbenchmarks for the hot paths, kept
apart so measurement code never leaks into the shipped artifacts, plus plain
`main` harnesses for whole-fleet stress runs.

## Building

The build needs JDK 21 and Maven. It runs against the published AgentSpaces
libraries at the version `agentspaces.version` names in `pom.xml`. Until those
artifacts are on Maven Central, install the core into your local repository
first:

```bash
git clone https://github.com/badmonkeyai/AgentSpaces.git agentspaces
mvn -f agentspaces/pom.xml install -DskipTests
```

Then build this project:

```bash
mvn package
```

`mvn package` runs the smoke tests and writes `target/benchmarks.jar`, a
self-contained jar with the benchmarks, the stress harnesses, and every
dependency.

## Microbenchmarks (JMH)

The benchmarks cover the layers whose per-operation cost multiplies through
the whole fabric:

| Benchmark              | What it measures                                                |
|------------------------|-----------------------------------------------------------------|
| `CborCodecBenchmark`   | CBOR (RFC 8949) encode and decode, small records and 16 KiB blobs |
| `CryptoBenchmark`      | SHA-256, Ed25519 (RFC 8032) sign and verify, AES-256-GCM group-key seal and open, at 256 B, 4 KiB, and 64 KiB |
| `HlcBenchmark`         | Hybrid logical clock: local stamp, remote merge, encode, parse   |
| `TemplateBenchmark`    | Template matching, the inner loop of read, take, and notify routing |
| `LocalSpaceBenchmark`  | Space verbs at populations of 100 to 10,000 entries              |
| `CrdtBenchmark`        | Full-state, per-entry, and take-claim CRDT merges at 100 to 10,000 entries |
| `WireCodecBenchmark`   | A complete signed wire frame: encode plus sign, decode plus verify |

Run everything:

```bash
java -jar target/benchmarks.jar
```

Run one family, or pass any JMH option:

```bash
java -jar target/benchmarks.jar Cbor
java -jar target/benchmarks.jar -prof gc CrdtBenchmark
java -jar target/benchmarks.jar -l          # list the benchmarks
```

The class-level defaults (3 warmup and 5 measurement iterations, 1 fork) suit
a laptop; raise forks and iterations on the command line for publishable
numbers. Run JMH from the jar rather than `mvn exec:java`: each fork is a
fresh JVM that inherits the jar's classpath, which a Maven-hosted run cannot
pass on.

## Stress harnesses

The stress harnesses start a real fleet in one JVM: every peer runs its own
node, Ed25519 identity, TCP listener, gossip, and space replica, so results
include the full wire path. Every peer listens on `127.0.0.1` only. Each
harness reads its shape from system properties and prints a compact report
with latency percentiles. They run with no forks, so `mvn exec:java` suits
them (after a `mvn compile`); `FleetThroughputStress` is the default.

```bash
# Contended takes across the fleet: throughput and write-to-take latency
mvn exec:java \
  -Dexec.mainClass=ai.badmonkey.agentspaces.perf.stress.FleetThroughputStress \
  -Dpeers=3 -Dworkers=2 -Dtasks=200 -DsettleMs=100

# Rumor spread: time until a write is visible on every peer
mvn exec:java \
  -Dexec.mainClass=ai.badmonkey.agentspaces.perf.stress.GossipPropagationStress \
  -Dpeers=4 -Dentries=50

# Churn: a peer dies, writes continue, a newcomer joins and catches up
mvn exec:java \
  -Dexec.mainClass=ai.badmonkey.agentspaces.perf.stress.ChurnRecoveryStress \
  -Dpeers=3 -Dentries=100

# The content swarm: one seeder, every other peer fetching at once over TCP;
# aggregate MiB/s and the share of bytes the seeder served against the swarm
mvn exec:java \
  -Dexec.mainClass=ai.badmonkey.agentspaces.perf.stress.ContentSwarmStress \
  -Dpeers=8 -Dmebibytes=64 -DpieceKiB=1024 -Dbinding=tcp -DdeadlineSeconds=1800

# The persistent trees: every mode, a 64 MiB blob across eight peers
MAVEN_OPTS=-Xmx4g mvn exec:java \
  -Dexec.mainClass=ai.badmonkey.agentspaces.perf.stress.PdtStress \
  -Dmodes=all -Dpeers=8 -Dmebibytes=64 -Dbinding=tcp -DdeadlineSeconds=1800

# The chunker and hasher over a 64 MiB array
mvn exec:java \
  -Dexec.mainClass=ai.badmonkey.agentspaces.perf.bench.FastCdcBench -Dmebibytes=64 -Dpasses=3
```

The same harnesses run from the jar, with the properties before `-cp`:

```bash
java -Dpeers=4 -Dentries=50 -cp target/benchmarks.jar \
  ai.badmonkey.agentspaces.perf.stress.GossipPropagationStress
```

The tables below show one recorded run per harness, all on one macOS laptop (10 cores, 32 GiB) with every peer in one
JVM. [RESULTS.md](RESULTS.md) keeps every recorded run, the requirement each figure was checked against, and what each
run found.

### ContentSwarmStress

`ContentSwarmStress` writes the artifact to a temporary file, publishes it from peer 0 with a file-backed piece store on
every peer, and reports per fetcher how many bytes came from the seeder and how many from the other fetchers. With one
holder the seeder share is 100%, and it falls as the fleet grows. `-Dbinding` picks what every peer listens on: `tcp`
(the default), `tls` (the TLS binding with per-peer channel certificates) or `dtls`. QUIC lives in its own module and
is not wired into `MiniFleet`. Every ten seconds the run prints each fetcher's verified pieces, and a fetcher that makes
no progress for thirty seconds prints the tail of its trace.

1 GiB in 1 MiB pieces, recorded on 2026-10-27:

| Peers | Binding | Wall time | Aggregate | Seeder share |
|---|---|---|---|---|
| 2 | tcp | 2.3 s | 444 MiB/s | 100% |
| 8 | tcp | 17.1 s | 411 MiB/s | 26% |
| 2 | tls | 2.5 s | 418 MiB/s | 100% |
| 8 | tls | 18.4 s | 390 MiB/s | 27% |

### PdtStress

`PdtStress` measures the persistent trees on a fleet of pack node stores on disk: peer 0 writes and the others read.
`-Dmodes` is `all` or a list of these:

| Mode | What it measures |
|---|---|
| `map` | A 10,000-entry map fetched whole, then one key changed and fetched by delta. |
| `cold` | The blob fetched by every reader at once, timed against `ContentSwarmStress` moving the same bytes in 1 MiB pieces on the same binding. |
| `blob-edit` | Ten one-byte edits in place. |
| `blob-insert` | Ten inserts of 100 bytes. |
| `blob-append` | Ten appends of 1 MiB. |
| `catch-up` | A reader that held nothing fetches the final version, naming a base it lacks. |
| `verified-window` | A member that holds nothing of the blob reads 2 MiB from its middle through the writer's Bao outboard; the report counts every node it stored by kind. |

The report prints each delta's bytes per reader and round trips, then one PASS or FAIL line per measure against its
bound. The blob modes share one blob, and `catch-up` and `verified-window` each need a peer that the other modes leave
out. Every member advertises the PDT feature level `-Dlevel` (2 by default). At level 2 the writer keeps an intra-chunk
delta frame per edit, so `blob-edit` moves the frame and the changed path in place of the edited chunk; `-Dlevel=1`
moves the chunk whole. No run moves a value above 64 MiB: `PdtStress` and `PdtRefStress` refuse a larger blob.

Eight peers over tcp with a 1 GiB blob, recorded on 2026-11-08 (`-Dmodes=all -Dpeers=8 -Dmebibytes=1024`):

| Measure | Figure |
| --- | --- |
| Map, 10,000 entries whole | 2,202,321 bytes per reader, 2 round trips, 241 ms |
| Map, one key of 10,000 | 4,239 bytes to the costliest reader, 2 round trips, 101 ms |
| Cold 1 GiB blob to 6 readers | 12,820 ms, 480 MiB/s aggregate, writer share 92%, 3 round trips (the flat swarm took 21,644 ms) |
| Ten one-byte edits in place | median 98,902 bytes, max 126,796 bytes, 2 round trips |
| Ten 100-byte inserts | median 83,180 bytes, max 122,774 bytes, 2 round trips |
| Ten 1 MiB appends | max 1,168,605 bytes, 2 round trips |
| Catch-up without the base | 4 round trips, 5,010 ms, complete |

### PushReconcileStress and PdtRefStress

`PdtStress` hands two groups of modes to harnesses with fleets of their own. `PushReconcileStress` runs `push` (every
member writes small heads first so the Plumtree settles, then peer 0 pushes a 200 KB delta to every other member, and
the report counts the bundle copies, the followers' fetches and fallbacks, and each follower's delay) and `reconcile`
(two members reconcile two sets of 100,000 roots that differ by 1,000, once by negentropy and once by RIBLT). Run them
as `-Dmodes=push,reconcile -Dpeers=21`. `PdtRefStress` gives every member a ref facade and runs two content stores:
`store-cold` (peer 0 writes a blob ref, pins it on peers 1 and 2, and leaves; every other peer then fetches the blob
cold), `rrb-splice` (a vector ref of `-Delements` integers, a million by default, then ten insertions at random places)
and `text` (two replicas edit one text of a map ref at once, 1,000 edits each).

Over tcp, recorded on 2026-11-09 and 10, every value at 64 MiB or less:

| Mode | Peers | Figure |
| --- | --- | --- |
| `push` | 21 | 4 to 14 eager edges, 4.10 to 14.36 x the delta; the last follower held the root after 134 to 789 ms (fifteen runs) |
| `reconcile` | 2 | negentropy 14 rounds, 914,557 bytes, 435 ms; RIBLT 2 rounds, 97,644 bytes, 517 ms |
| `store-cold`, 64 MiB to 5 readers after the writer left | 8 | 803 ms against the flat swarm's 1,604 ms; the stores served 100% in 2 round trips |
| `rrb-splice`, ten insertions in 1,000,000 elements | 8 | each insertion 3,559 to 4,880 bytes in 8 to 10 nodes |
| `text`, 1,000 concurrent edits by two replicas | 8 | 28.6 bytes per edit; the slowest first merging read 77.5 ms |

### FastCdcBench

`FastCdcBench` is a plain harness, since the figure is a byte rate over one large input: the best of `-Dpasses` passes
of the cuts alone, the cuts plus a SHA-256 per chunk, and the whole `PBlob` build into a store that keeps nothing, over
a seeded array of `-Dmebibytes` or a file given as `-Dfile`. Over an array it also times BLAKE3: BouncyCastle's
`Blake3Digest` over the whole input, and `BaoOutboard.of`, the identity and the `bo` nodes in one pass, which is what a
publish hashes.

Over a 1,024 MiB array, best of three passes, recorded on 2026-11-08: cuts 2,567 MiB/s, cuts plus SHA-256 1,424 MiB/s,
the whole blob build 1,268 MiB/s (14,369 chunks, mean 74,726 bytes).

The smoke suite asserts the cold-fetch ratio (at most 1.25 times the flat swarm) and the chunker floor (300 MiB/s on cuts
plus SHA-256) on every run; `-Dperf.floors=false` skips both on a slow host.

## Tests

`mvn test` runs two smoke suites. One runs a JMH benchmark in process to prove the generated benchmark list works. The
other runs each stress harness at toy scale to prove fleets start and reports carry data: `PdtStress` on tcp over an
8 MiB blob with `map`, `cold`, `blob-edit`, `blob-insert`, `blob-append` and `catch-up`, and on dtls over a 4 MiB blob;
a verified window of a blob just under 64 MiB; `FastCdcBench` over 16 MiB; `push` and `reconcile` on seven peers;
`store-cold` over 8 MiB on five peers; `rrb-splice` over 200,000 elements; `text`; and the refusal of a value above
64 MiB. They verify the harnesses rather than the numbers.

## Where to read next

- [Performance in the testing chapter of the developer guide](https://badmonkey.ai/agentspaces/developer-guide-testing.html#test-perf): what this project measures and how to read the numbers.
- [The AgentSpaces packages map](https://badmonkey.ai/agentspaces/packages.html): every open package on one page, by layer and language, with its guides and repository.

## Contributing

Contributions are welcome under the Developer Certificate of Origin; see
[CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md).
Report vulnerabilities privately, as [SECURITY.md](SECURITY.md) describes.

## License

Copyright 2026 Bad Monkey, Inc.

AgentSpaces Perf is an open source project from Bad Monkey, Inc., licensed
under the Apache License, Version 2.0; see `LICENSE`.
