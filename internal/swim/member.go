package swim

const (
	Alive   = "alive"
	Suspect = "suspect"
	Dead    = "dead"
)

type Member struct {
	ID          string
	Addr        string
	Status      string
	Incarnation uint64
}
