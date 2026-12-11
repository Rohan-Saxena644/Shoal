# SWIM learning project

Go implementation of a membership failure detector, being built toward SWIM
with gossip and a consistent-hash ring. Milestones 1–3 are implemented: UDP,
periodic direct probes, indirect probes, and local alive/suspect/dead transitions.
Gossip, incarnation numbers, joining/rejoining, and the hash ring are still pending.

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

Repeated failed probes do not restart the suspicion deadline. A successful fresh
probe can clear a local suspicion before that deadline. This is a milestone 3
local recovery policy: gossip and incarnation-based suspicion refutation come in
milestone 4. Dead members are retained in the map but excluded from probe target
selection, and are not automatically resurrected by a late acknowledgement or
process restart. Restart the cluster for another fresh demo.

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
- `internal/swim/node.go`, `member.go`: local node and its membership view.
- `internal/swim/message.go`: wire messages; `Target` identifies an indirect target.
- `internal/swim/transport.go`: open UDP sockets and carry decoded packets.
- `internal/swim/protocol.go`: probe/relay bookkeeping and membership transitions.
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
member without declaring healthy peers dead. Protocol tests use virtual time and
no operating-system sockets or sleeps. Receiver tests use an in-memory packet
connection. They supplement the separate-process UDP demo above.

## Remaining milestones

4. Piggybacked gossip, incarnation numbers, and membership convergence.
5. Consistent hashing with virtual nodes and measured key movement.
6. Broader fault injection, partitions, recovery, and automated integration tests.
7. Benchmarks, pprof, optimization, terminal view, and write-up.

First performance questions to investigate later: allocations in JSON encoding,
rebuilding/shuffling peer lists, and the cost of scanning deadlines on each tick.
Measure before optimizing these paths.
