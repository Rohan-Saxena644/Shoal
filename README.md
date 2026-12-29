# SWIM learning project

Go implementation of SWIM membership and consistent hashing.
The core features include UDP,
periodic direct/indirect probes, alive/suspect/dead transitions, piggybacked gossip,
incarnation-based suspicion refutation, and a virtual-node ring.
Peer discovery and automatic rejoining are still pending.

## Run three nodes

Use three terminals from the repository root. Each node needs the same static
list of other members. Unknown sender IDs/addresses are ignored. A configured
peer starts as alive; configuration alone is not evidence of reachability.

Terminal A:

```bash
go run -race ./cmd/swim -id node-a -addr 127.0.0.1:9001 -peers 'node-b=127.0.0.1:9002,node-c=127.0.0.1:9003'
```

Terminal B:

```bash
go run -race ./cmd/swim -id node-b -addr 127.0.0.1:9002 -peers 'node-a=127.0.0.1:9001,node-c=127.0.0.1:9003'
```

Terminal C:

```bash
go run -race ./cmd/swim -id node-c -addr 127.0.0.1:9003 -peers 'node-a=127.0.0.1:9001,node-b=127.0.0.1:9002'
```

Start all three promptly (within the suspicion window), or use
`-suspect-timeout 30s` on all three while arranging terminals. Ctrl+C shuts down
and waits for the receiver to exit. Ctrl+Z suspends a process and keeps its port
occupied. The legacy `-peer` and `-peer-id` pair still works for two nodes; configure
both directions. Do not combine it with `-peers`.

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

Once the cluster is healthy, stop B with Ctrl+C. A and C eventually select B,
fail the direct and indirect checks, and log `alive -> suspect`, then
`suspect -> dead`. The timing includes random target selection.

Repeated failures and duplicate gossip do not restart a suspicion deadline.
An acknowledgement alone does not clear suspicion: the target must announce
`alive` with a higher incarnation. Dead members are retained in the map but
excluded from target selection. A higher-incarnation alive update can supersede
a dead record; a late acknowledgement cannot. Incarnations are in memory, so
automatic process rejoining is not supported. Restart the cluster for a fresh demo.

## Consistent hashing

Each process builds a ring from its local membership view. Use the same
`-vnodes` value on every node (default 128). Each virtual node hashes a
member ID and replica index to a point. A key belongs to the first point at
or after its hash, wrapping to the first point when necessary.

Suspected nodes keep their keys. A local or gossiped death removes the
member's points. A newer alive record restores them. During the crash demo,
each survivor logs how many of 1,000 sample keys changed owners. This measures
routing changes only. The program does not store or transfer user data.

Run `go test -v ./internal/ring -run TestKeyMovement` for the distribution
of 100,000 keys across five nodes and the effect of joining and removing
the fifth member with 1, 32, 128 and 512 virtual nodes per member.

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

To see refutation, start a fresh two-node cluster with `-helpers 0`,
`-probe-interval 2s`, and `-suspect-timeout 10s`. Add
`-drop-ping-from node-a` to B only. A's direct probes fail, but B's own probes
still reach A. A's acknowledgements carry the suspicion back to B; B logs
`refuting suspicion: alive incarnation=...`, and its next packet carries the
new version. This deliberately broken path can cause repeated suspicion and
refutation; it is a demonstration, not a stable healthy network.

Useful flags (defaults):

- `-probe-interval 2s`: schedule one probe at a time, choosing a random non-dead peer.
- `-probe-timeout 1s`: direct probe deadline.
- `-indirect-timeout 1s`: additional wait for a helper response.
- `-suspect-timeout 5s`: suspicion duration after the failed probe.
- `-helpers 3`: maximum random alive helpers; excludes self and target.
- `-drop-ping-from node-a`: optional demonstration of a failed direct path.

## Code map

- `cmd/swim/main.go`: flags, UDP JSON encoding, receiver goroutine, main event loop,
  and signal-driven shutdown. Main is the only owner of protocol state.
- `cmd/swim/config.go`: parse and validate multiple peer IDs and UDP addresses.
- `cmd/swim/routing.go`: apply status changes and report sample key movement.
- `internal/ring/ring.go`: virtual node placement, membership edits and lookup.
- `internal/swim/node.go`, `member.go`: local node and its membership view.
- `internal/swim/message.go`: wire messages; `Target` identifies an indirect target.
- `internal/swim/transport.go`: open UDP sockets and carry decoded packets.
- `internal/swim/protocol.go`: probe/relay bookkeeping and membership transitions.
- `internal/swim/gossip.go`: version ordering, self-refutation, and bounded gossip.
- `internal/swim/protocol_test.go`: deterministic packet delivery and virtual time.

`Protocol.Tick(now)` advances deadlines and schedules probes. The executable
calls it on a 25 ms clock. `Protocol.Handle(packet, now)` also expires overdue
state before processing a packet, so the order in which ready timer and packet
channels are selected cannot accept an acknowledgement after its final deadline.
The clock is a simple implementation choice, not a performance optimization.

## Checks

```bash
go test -race ./...
go vet ./...
```

Tests cover direct and indirect success, wrong/stale acknowledgement rejection,
source checks, independent helper/local probes, duplicate relay requests, helper
expiry, suspicion recovery and expiry, non-extension of suspicion, a delayed event
loop, peer parsing, receiver shutdown, and ten simulated nodes detecting a crashed
member without declaring healthy peers dead. Gossip tests cover version ordering,
self-refutation through a third node, duplicate suspicion deadlines, packet
budgets, retransmission/replacement, source validation, and dissemination with
packet loss. Protocol tests use virtual time and
no operating-system sockets or sleeps. Receiver tests use an in-memory packet
connection. They supplement the separate-process UDP demo above.

## Fault tests and performance

Use `-view` on a node to print its local membership and sample key counts every
two seconds. Ring changes also print the fraction of sample keys reassigned.
Fault tests exercise packet loss, reordered ACKs, recovery during suspicion and
a prolonged split. After a long partition each side can exclude the other,
so two healthy processes may disagree on key ownership.

Run from the repo root with Go 1.27.4:

```bash
go test ./internal/swim -run TestCrashTraffic -v
go test -run '^$' -bench . -benchmem -benchtime=400ms -count=3 -p 1 ./internal/ring ./internal/swim
go test ./internal/swim -run '^$' -bench HealthyRound/100 -cpuprofile /tmp/shoal.cpu -o /tmp/shoal.test
go tool pprof -top -cum /tmp/shoal.test /tmp/shoal.cpu
```

Median of three runs on Linux amd64, Intel i7-13620H, 128 virtual nodes per
member. Lookup includes hashing a prebuilt key and binary search, with zero
heap allocations per lookup. The membership edit measures removing and adding
one ID back to the ring, excluding data transfer and sample reporting.

| Members | Mean lookup cost | Lookups/s | Remove + re-add | Healthy round |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 128.4 ns | 7.79M | 0.190 ms | 0.024 ms |
| 100 | 154.0 ns | 6.49M | 2.988 ms | 0.638 ms |
| 200 | 162.8 ns | 6.14M | 6.770 ms | 1.282 ms |

A healthy round advances virtual time one probe interval and processes one
ping/ack exchange per node through an in-memory queue. No UDP, network delay,
or transport encoding is included. The first 100-node CPU profile attributed
about 51% of samples to sorting peer IDs. Sorting the fixed ID list once at
startup saved work while keeping status checks and random shuffling per probe.
A paired profile run went from 1.34 ms to 0.57 ms per round.

In a separate seeded 100-node simulation, one node was offline from startup.
Using default timeouts, 25 ms ticks and immediate delivery among survivors,
the first dead record appeared at 9 simulated seconds and all 99 survivors
agreed by 16 s. The run counted 1,644 attempted sends (1.04 per survivor per
second), including packets to the failed node, and 272,888 JSON payload bytes
excluding network headers. Detection time varies with probe choices and loss.

## Next

Compare round-robin and prefix-based routing with simulated inference caches.
