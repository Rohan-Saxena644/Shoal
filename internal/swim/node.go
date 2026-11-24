package swim

type Node struct {
	Info    Member
	Members map[string]Member
}

// Milestone 1: define the local node and decide which state it owns.
