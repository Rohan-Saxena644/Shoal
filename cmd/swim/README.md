# Node executable

Run from the repository root with `go run ./cmd/swim`.

`main.go` configures a local node, opens its UDP socket, starts one receiver
goroutine, and runs the protocol from the main event loop. `config.go` parses
static peer lists. See the root README for three-node commands and failure demos.

The protocol lives in `internal/swim/protocol.go`, where tests can deliver messages
and advance time without sockets. Main owns protocol state; the receiver only
decodes messages and forwards them through a channel.
