package swim

type Message struct {
	Type    string
	From    string
	Seq     uint64
	Target  string   `json:",omitempty"`
	Updates []Member `json:",omitempty"`
}
