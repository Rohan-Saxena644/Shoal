# Node executable

Create main.go here when you are ready to wire up one node.

This directory will handle startup configuration, starting the node, and shutdown.
Keep protocol behavior in internal/swim so tests can exercise it without launching
an executable. Once implemented, run the command with `go run ./cmd/swim`.

There is deliberately no executable implementation yet.
