# Shoal

Shoal is a Go project that uses SWIM-style membership and consistent hashing to explore **where to send an LLM request when each worker has its own prompt cache**.

Two people ask different questions about the same document. Sending both requests to one worker gives it a chance to reuse the work it did on the document. Sending too many popular documents to one worker can make its failure more expensive. Shoal measures both effects.

[Run the inference experiment](#run-the-inference-experiment) · [Start a UDP cluster](#run-three-nodes) · [Run targeted tests](#test-guide) · [Measurements and profiling](benchmark.md)

## Quick start

Use Go 1.27.4 as declared in [go.mod](go.mod). Shoal uses the standard library. The examples use a POSIX shell. Run commands from the repository root after cloning.

```bash
git clone https://github.com/Rohan-Saxena644/Shoal.git
cd Shoal
go version
go test ./...
```

Choose either path. They run independently.

| Goal | How to run | What you see |
| --- | --- | --- |
| Explore LLM routing | Run the test below in one terminal | Five simulated workers, cache results and an injected crash |
| Observe real membership messages | Start three local processes below | UDP probes, membership changes and sample key ownership |

The inference test needs no model, API key, GPU, or open ports. The UDP executable runs membership and ring tracking. It does not expose an LLM serving endpoint.

## Run the inference experiment

```bash
go test -count=1 -v ./internal/swim -run '^TestInferenceRouting$'
```

The test replays the same 10,000 prompts twice. Each run begins with five workers and empty caches. Round-robin cycles through worker IDs. Prefix affinity uses a shared portion of the prompt as the ring key. Both follow the same observer's SWIM membership decisions.

Look for the `healthy`, `awaiting detection`, `first 100 after removal` and `remaining` lines under each policy. Each line gives hits over served requests, failures, and a per-worker count. `-v` prints the measurements and `-count=1` forces a fresh replay.

In the reference run, prefix affinity improved the healthy hit rate from **37.48% to 88.16%**. The failed worker had received a third of the affinity traffic. Before detection, **283** requests failed under affinity versus **160** under round-robin. Both served every request after removal. See [the full experiment](benchmark.md#prefix-routing) for the denominators and assumptions.

### Follow one request

Consider two prompts in the experiment's format.

```text
System: Answer using document 0.
User: What are the main findings?
```

```text
System: Answer using document 0.
User: Which assumptions matter most?
```

1. [Prefix](internal/inference/router.go) extracts everything before the first `\nUser: ` separator. Both keys are exactly `System: Answer using document 0.` including the period. With no separator, the whole input becomes the key.
2. [Ring.Lookup](internal/ring/ring.go) hashes that string. With the experiment's five IDs and 128 vnodes each, the next clockwise position is `node-004#15`. The resulting owner is `node-004`.
3. [Worker.Handle](internal/inference/worker.go) checks that worker's local list of recently used prefixes. The first request misses on an empty cache. The second hits if the entry is still present. The questions and answers can differ.
4. Each worker retains 32 prefixes. On a hit, the worker moves the prefix to the most recently used end. A miss at capacity evicts the least recently used prefix. Round-robin may spend several workers' limited slots on copies of the same context.
5. [The replay](internal/swim/inference_test.go) stops `node-004` halfway through. Until SWIM reports it dead, requests assigned there fail. The test does not retry them.
6. The observer's `OnStatusChange` callback removes the worker from the router. The same document now maps to `node-003#17`. Its new owner must build its own cache entry. Other prefixes keep their owners unless their former owner was removed.

The simulator stores exact prefix strings. A real inference engine can reuse intermediate model state for matching prompt tokens during prefill. It still has to generate an answer. See [vLLM's prefix caching explanation](https://docs.vllm.ai/en/stable/features/automatic_prefix_caching/). Shoal measures routing and simulated cache reuse, with no tokenization, GPU work, queueing model or inference latency measurement.

## How the pieces fit

```mermaid
flowchart TD
  P[Direct and indirect probes] --> M[Local membership view]
  G[Versioned gossip] --> M
  M -->|OnStatusChange| R[Local routing policy]
  Q[Prompt] --> K[Extract context]
  K -->|Routing key| H[Consistent hash ring]
  R -->|Remove dead worker| H
  H -->|Worker ID| W[Selected worker's local cache]
  W --> O[Hit or miss]
```

The diagram follows the prefix policy. The round-robin baseline bypasses the ring and removes dead workers from its rotation. Each SWIM process has its own view, so different observers can temporarily route the same key differently.

| Component | State it keeps | Purpose |
| --- | --- | --- |
| [SWIM](internal/swim/protocol.go) | Member ID, address, status, incarnation, active probes and deadlines | Decide which configured peers are reachable |
| [Gossip](internal/swim/gossip.go) | Latest queued update and send count per member | Spread membership changes on existing packets |
| [Ring](internal/ring/ring.go) | Sorted positions and their physical member IDs | Compute the current owner of any key |
| [CLI routing table](cmd/swim/routing.go) | Previous owners of 1,000 synthetic keys | Report changes when the local ring changes |
| [Simulated worker](internal/inference/worker.go) | A bounded list of recently used prefixes | Estimate how often reusable context stays local |

### Virtual nodes and ownership

A **virtual node** is one position assigned to a physical member. With five workers and 128 positions each, there are 640 points and five workers. The ring hashes labels such as `node-004#15` to place points. Lookup hashes a separate data key and uses binary search to find the first point at or after that hash, wrapping to the beginning if necessary.

The ring stores the positions. It computes a single owner on demand. A **replica** would be another stored copy of the data. Increasing `-vnodes` splits each worker's ownership into more ranges without storing additional copies. A popular prefix still maps to one worker. Shoal has no persistent database, replication or data-transfer layer.

For background, [Cassandra's architecture](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html) discusses token placement and replication separately. [ScyllaDB's tablet architecture](https://docs.scylladb.com/manual/branch-2025.2/architecture/tablets.html) illustrates another way to distribute partitions. Shoal explores the placement problem on a smaller scale.

## Run three nodes

Build once. Use three terminals in the repository root. Each process needs a unique ID and UDP address, a list of the other two peers, and the same vnode count. The commands extend the suspicion timeout to 30 seconds so you have time to start the processes.

```bash
mkdir -p bin
go build -o bin/swim ./cmd/swim
```

Terminal A:

```bash
./bin/swim -view -suspect-timeout 30s -id node-a -addr 127.0.0.1:9001 -peers 'node-b=127.0.0.1:9002,node-c=127.0.0.1:9003'
```

Terminal B:

```bash
./bin/swim -view -suspect-timeout 30s -id node-b -addr 127.0.0.1:9002 -peers 'node-a=127.0.0.1:9001,node-c=127.0.0.1:9003'
```

Terminal C:

```bash
./bin/swim -view -suspect-timeout 30s -id node-c -addr 127.0.0.1:9003 -peers 'node-a=127.0.0.1:9001,node-b=127.0.0.1:9002'
```

Watch for `probe succeeded` and the table printed every two seconds. Each local table should list three members and 1,000 total sample keys. A configured peer starts as alive even before its first reply. Wait for successful probes before testing failures.

To try five or ten processes, assign another ID and unused port to each one and supply every other member in each `-peers` list before launch. There is no runtime discovery of unknown IDs.

## Demonstrate an indirect probe

Start a fresh cluster with `-drop-ping-from node-a` added to B's command. This
ignores only direct ping messages arriving at B from A. C can still ping B.
Eventually A selects B as its random target and logs these steps:

1. Send a direct ping to B.
2. After its direct deadline, select C as a helper and send a `ping-req`.
3. C sends its own ping to B; B replies to C.
4. C sends an `indirect-ack` to A, carrying A's original sequence and target.
5. A logs `probe succeeded ... via=indirect`, keeping B alive.

The helper assigns its own local sequence to the forwarded ping. Its relay map
remembers which original request that sequence belongs to, even while the helper
has a separate probe of its own outstanding.

## Demonstrate a crash

Once the cluster is healthy, stop B with Ctrl+C. A or C will eventually probe B and fail both checks. The other survivor may learn of B's state through gossip first. Look for `suspect` and then `dead`. With the commands above the suspicion alone lasts 30 seconds. Probe selection adds a variable delay.

While B is suspected it retains its ring positions. Once dead, its sample count goes to zero. The survivors report `sample keys moved`. The count should match B's previous share if that was the only membership change.

Repeated failures and duplicate gossip do not restart a suspicion deadline.
An acknowledgement alone does not clear suspicion: the target must announce
`alive` with a higher incarnation. Dead members are retained in the map but
excluded from target selection. A higher-incarnation alive update can supersede
a dead record; a late acknowledgement cannot. Incarnations are in memory, so
automatic process rejoining is not supported. Restart the cluster for a fresh demo.

## Gossip and incarnation numbers

Every ping, ack, ping-req, and indirect-ack carries membership updates. Each
member has an incarnation (initially zero). Merge the larger incarnation first;
at the same incarnation the order is `dead > suspect > alive`. Only a node
raises its own incarnation to refute an accusation. Example:

1. A suspects B at incarnation 0 and piggybacks that update.
2. B receives the accusation and announces itself alive at incarnation 1.
3. A and other peers accept alive/1 and cancel their old suspicion deadlines.
4. A delayed suspect/0 or dead/0 cannot overwrite alive/1.

Updates about configured peers are accepted only with their configured address.
Unknown senders, unknown members, and address changes are ignored. This is a
trusted local-cluster protocol, not authenticated membership.

The queue retains only the latest accepted update per member. Outgoing packets
carry at most eight updates, with a 1200-byte JSON budget for adding queued
updates. The sender's own alive record is always included; accusations about
the destination are prioritized, then updates with fewer sends. Each queued
update gets `3 * ceil(log2(N+1))` successful local send attempts; successful UDP
sending does not guarantee delivery. Failed local sends do not consume attempts.
Finite retransmission makes dissemination best-effort: permanent loss or a long
partition can prevent convergence. Anti-entropy and automatic partition healing
are not implemented yet.

### Reproduce suspicion refutation

Stop the three-node demo. Start these commands in separate terminals.

```bash
./bin/swim -id node-a -addr 127.0.0.1:9001 -peers node-b=127.0.0.1:9002 -helpers 0 -suspect-timeout 10s -view
```

```bash
./bin/swim -id node-b -addr 127.0.0.1:9002 -peers node-a=127.0.0.1:9001 -helpers 0 -suspect-timeout 10s -view -drop-ping-from node-a
```

B ignores A's pings but can still ping A. A's replies carry the accusation to B. Watch B log `refuting suspicion` and A accept the newer incarnation. The deliberately broken path can cause repeated suspicions.

## CLI reference

Run `./bin/swim -h` for the full usage text.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-id` | `node-a` | Unique local ID |
| `-addr` | `127.0.0.1:9001` | Concrete IPv4 address and nonzero UDP port |
| `-peers` | Empty | Comma-separated `id=host:port` entries excluding self |
| `-peer-id` and `-peer` | Empty | Legacy single-peer pair, supplied together instead of `-peers` |
| `-probe-interval` | 2s | Time between scheduled probes, at most one local probe pending |
| `-probe-timeout` | 1s | Direct probe deadline |
| `-indirect-timeout` | 1s | Additional wait when helpers are available |
| `-helpers` | 3 | Maximum random alive helpers, excluding self and target |
| `-suspect-timeout` | 5s | Time for refutation before declaring death |
| `-vnodes` | 128 | Positions per member, valid range 1–4096 |
| `-view` | Off | Print membership and sample ownership every two seconds |
| `-drop-ping-from` | Empty | Ignore incoming pings from the listed comma-separated IDs |

## Test guide

```bash
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
```

The race detector needs a supported platform, cgo and a C compiler on Linux. The regular tests use virtual time, an in-memory network and a fake packet connection. They run without starting the CLI.

| What to check | Focused command | What to look for |
| --- | --- | --- |
| CLI and transport | `go test -v ./cmd/swim` | Invalid peer lists rejected, malformed packets skipped, receiver exits, status changes update the ring |
| Direct and indirect probes | `go test -v ./internal/swim -run 'Probe\|Ack\|Relay\|Helper'` | Old ACKs cannot complete newer probes, helpers rescue a lost direct path, expired relays are removed |
| Gossip | `go test -v ./internal/swim -run 'Gossip\|Membership\|Refut\|Piggyback\|Suspicion'` | Newer records win, duplicate suspicions preserve deadlines, refutations reach a third node |
| Network faults | `go test -v ./internal/swim -run 'Partition\|Delayed\|Crash'` | Recovery before the deadline, exclusion across a prolonged split, survivors agree after a crash |
| Ring | `go test -v ./internal/ring` | Empty and wraparound lookups, 100,000-key distribution, only affected owners change |
| Simulated workers | `go test -v ./internal/inference` | LRU eviction, round-robin removal, cache reuse, cold replacement owner |
| Combined experiment | `go test -count=1 -v ./internal/swim -run '^TestInferenceRouting$'` | Both policies see the SWIM removal, no requests go to the failed worker afterward |

See [benchmark.md](benchmark.md) for reproducible timing, allocation, traffic and pprof commands.

## Troubleshooting and limits

- **Address already in use** — stop the previous process with Ctrl+C. Ctrl+Z suspends it and can keep the socket bound. Use `jobs` and `fg` in the original shell to resume it first.
- **No outgoing probes** — a standalone node has no targets. Check the ID, address and peer list on every node. Each sender must match its configured source address.
- **A node died during setup** — restart the demo with all terminals ready or use a longer suspicion timeout. Incarnations are in memory. Persistent rejoin and dynamic discovery are outside this implementation.
- **A partition lasted past the deadline** — a death record means the observer considers that node unavailable. The process could still be running. Both sides can exclude each other and there is no automatic reconciliation once both stop probing across the split.
- **Cannot open sockets** — use the simulated tests in restricted environments. The UDP demo needs permission to bind loopback ports.

## Further reading

The starting point was [SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf) by Das, Gupta and Motivala. Compare the paper's failure detection and dissemination mechanisms with [protocol.go](internal/swim/protocol.go) and [gossip.go](internal/swim/gossip.go). The local [event loop](cmd/swim/main.go) owns protocol state while a receiver goroutine decodes UDP packets.
