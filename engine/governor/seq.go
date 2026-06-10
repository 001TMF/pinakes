package governor

import "sync/atomic"

// atomicSeq is a lock-free monotonic counter used to stamp each admission request
// with a global submission order. The order is the FIFO tiebreak the dispatcher
// uses when two tenants have equal weighted-fair deficit, so admission is total
// and deterministic and never depends on goroutine-scheduling races.
type atomicSeq struct{ v atomic.Uint64 }

// next returns the next sequence value, starting at 1.
func (s *atomicSeq) next() uint64 { return s.v.Add(1) }
