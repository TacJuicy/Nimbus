package task

type State string

const (
	Pending   State = "PENDING"
	Queued    State = "QUEUED"
	Running   State = "RUNNING"
	Retrying  State = "RETRYING"
	Completed State = "COMPLETED"
	Failed    State = "FAILED"
	Cancelled State = "CANCELLED"
)

func (from State) Allows(to State) bool {
	switch from {
	case Pending, Retrying:
		return to == Queued || to == Cancelled
	case Queued:
		return to == Running || to == Cancelled
	case Running:
		return to == Completed || to == Failed || to == Retrying || to == Cancelled
	case Failed:
		return to == Retrying
	default:
		return false
	}
}
