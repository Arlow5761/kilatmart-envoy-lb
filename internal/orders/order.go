package orders

import "time"

// Status is the coordinator's 2PC log.
type Status string

const (
	StatusPrepare Status = "prepare"
	// Past this point the order can no longer be aborted.
	StatusCommit   Status = "commit"
	StatusPlaced   Status = "placed"
	StatusAborting Status = "aborting"
	StatusAborted  Status = "aborted"
)

func (s Status) Terminal() bool {
	return s == StatusPlaced || s == StatusAborted
}

const (
	ReasonProductNotFound = "product not found"
	ReasonTimedOut        = "timed out waiting for inventory"
	ReasonRestarted       = "interrupted by orders service restart"
)

type Order struct {
	ID          string
	Status      Status
	ProductID   string
	ProductName string
	Quantity    int
	AbortReason string
	UpdatedAt   time.Time
}

type Transition struct {
	From        Status
	To          Status
	ProductName string
	AbortReason string
}
