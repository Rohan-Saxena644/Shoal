# SWIM learning project

A Go project for learning SWIM membership, gossip dissemination, and a
consistent-hash ring. The learner writes the implementation.

## Initial layout

- `go.mod`: module identity and Go version. The local module name is `swim`;
  change it to your repository path if you later publish the module.
- `cmd/swim/`: the eventual executable's startup and shutdown wiring.
- `internal/swim/node.go`: the local node's state and lifecycle.
- `internal/swim/member.go`: information this node holds about cluster members.
- `internal/swim/transport.go`: UDP communication and message boundaries.

The three Go files currently contain only package declarations and prompts.
They belong to one package: file boundaries organize related ideas without
forcing interfaces or dependencies before the design is understood.
`internal` keeps these packages private to this module's directory tree.

Put tests next to the code they exercise, using `_test.go` filenames. Add
`internal/ring` at milestone 5. Decide where terminal rendering and simulation
belong once their requirements become concrete.

## Milestones

1. Node state, UDP transport, membership list.
2. Ping/ack loop and timeouts.
3. Indirect probes and suspect/dead transitions.
4. Piggybacked updates and incarnation numbers.
5. Consistent hashing with virtual nodes and membership events.
6. Fault injection and failure scenarios.
7. Benchmarks, pprof, optimization, and write-up.

## Milestone 1 design prompts

Before implementing, describe:

- What identifies a member, and how does that relate to its UDP address?
- How does a node learn its initial peers?
- Who owns the membership list, and who may read or change it?
- How will a running node stop and release its socket?
- Will your first experiment run several nodes in one process or separate processes?

Start with the local node and membership data. Then open and close a UDP socket,
then exchange one message between two local nodes. Add concurrency as needed.

## Small milestone 1 checks to write as behavior appears

- Adding the same member twice follows your chosen duplicate policy.
- Two nodes can bind distinct loopback UDP ports and exchange one message.
  Let the OS allocate ports in tests to avoid collisions.
- Malformed input produces a controlled result without crashing the receiver.
- Closing a node unblocks a waiting receiver and releases its resources.

Use bounded waits in network tests so a missing message cannot hang the suite.

## Development commands

- `go fmt ./...`: format Go sources.
- `go test ./...`: run tests once you write them.
- `go test -race ./...`: check exercised concurrent paths once concurrency exists.

The initial scaffold has no tests, protocol behavior, or runnable command.
