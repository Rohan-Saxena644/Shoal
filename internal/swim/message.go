package swim

type Message struct {
	Type string
	From string
	Seq  uint64
	// Target is used by ping-req and indirect-ack messages.
	Target  string   `json:",omitempty"`
	Updates []Member `json:",omitempty"`
}
