package classify

import "sync/atomic"

type TrustedProcesser[Code comparable, State comparable] struct {
	*processor[Code, State]
	valid atomic.Bool
}

// todo reimpl and ensure valid.Load()
