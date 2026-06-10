package governor

import (
	"container/heap"
	"sync"
	"time"
)

// virtualClock is a deterministic, manually-advanced clock used by the stress and
// unit tests so the whole Governor can be exercised without any real wall-clock
// sleeps. It satisfies the unexported clock interface (clock.go), so the
// production code path and the test path are byte-for-byte the same — only the
// time source differs.
//
// Advancing the clock is the test's responsibility: Advance(d) moves virtual
// time forward by d, firing every timer whose deadline falls within the step in
// deadline order. Because the dispatcher goroutines block on timer channels, a
// test typically runs a background "pump" goroutine (see RunPump) that advances
// the clock in small steps until the workload completes, which lets the
// Governor's timers, token-bucket refills, adaptive recovery, and breaker
// windows all elapse deterministically.
//
// virtualClock is the ONE component in the package that is internally
// synchronized: it is shared across every dispatcher goroutine and the test
// pump, so it carries its own mutex. The dispatchers themselves remain
// lock-free; they only read Now() and wait on timer channels.
type virtualClock struct {
	mu     sync.Mutex
	now    time.Time
	timers vtimerHeap
	nextID uint64
}

// newVirtualClock returns a virtual clock started at an arbitrary fixed epoch.
func newVirtualClock() *virtualClock {
	return &virtualClock{now: time.Unix(1700000000, 0)}
}

// Now returns the current virtual time.
func (c *virtualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer registers a virtual timer that fires after d of virtual time. A
// non-positive d fires on the very next Advance (or immediately if already
// past), matching time.NewTimer semantics closely enough for the dispatcher.
func (c *virtualClock) NewTimer(d time.Duration) timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	vt := &virtualTimer{
		ch:       make(chan time.Time, 1),
		deadline: c.now.Add(d),
		id:       c.nextID,
		clk:      c,
	}
	heap.Push(&c.timers, vt)
	// A timer whose deadline is already at or before now fires on the next
	// Advance(0)-style flush; flush eagerly here so a zero/negative duration
	// timer does not stall a dispatcher that immediately selects on it.
	if !vt.deadline.After(c.now) {
		c.fireDueLocked(c.now)
	}
	return vt
}

// Advance moves virtual time forward by d, firing every timer due within the
// step. Timers are fired in deadline order so causal ordering is preserved.
func (c *virtualClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	target := c.now.Add(d)
	// Fire all timers due up to and including target, advancing now to each
	// deadline in turn so a timer registered by a fired timer's handler is also
	// considered within this step.
	for c.timers.Len() > 0 && !c.timers[0].deadline.After(target) {
		next := c.timers[0].deadline
		if next.After(c.now) {
			c.now = next
		}
		c.fireDueLocked(c.now)
	}
	c.now = target
}

// fireDueLocked fires (and removes) every timer whose deadline is at or before
// at. The caller must hold c.mu.
func (c *virtualClock) fireDueLocked(at time.Time) {
	for c.timers.Len() > 0 && !c.timers[0].deadline.After(at) {
		vt := heap.Pop(&c.timers).(*virtualTimer)
		if vt.stopped {
			continue
		}
		vt.stopped = true
		select {
		case vt.ch <- vt.deadline:
		default:
		}
	}
}

// removeLocked removes a (not-yet-fired) timer from the heap. Caller holds c.mu.
func (c *virtualClock) removeLocked(id uint64) bool {
	for i, vt := range c.timers {
		if vt.id == id {
			heap.Remove(&c.timers, i)
			return true
		}
	}
	return false
}

// virtualTimer is a single virtual-clock timer satisfying the timer interface.
type virtualTimer struct {
	ch       chan time.Time
	deadline time.Time
	id       uint64
	index    int // heap index, maintained by vtimerHeap
	stopped  bool
	clk      *virtualClock
}

func (t *virtualTimer) C() <-chan time.Time { return t.ch }

// Stop removes the timer if it has not yet fired, mirroring time.Timer.Stop.
func (t *virtualTimer) Stop() bool {
	t.clk.mu.Lock()
	defer t.clk.mu.Unlock()
	if t.stopped {
		return false
	}
	t.stopped = true
	return t.clk.removeLocked(t.id)
}

// vtimerHeap is a min-heap of virtual timers keyed by deadline (then id, so the
// order is total and deterministic for equal deadlines).
type vtimerHeap []*virtualTimer

func (h vtimerHeap) Len() int { return len(h) }
func (h vtimerHeap) Less(i, j int) bool {
	if h[i].deadline.Equal(h[j].deadline) {
		return h[i].id < h[j].id
	}
	return h[i].deadline.Before(h[j].deadline)
}
func (h vtimerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *vtimerHeap) Push(x any) {
	vt := x.(*virtualTimer)
	vt.index = len(*h)
	*h = append(*h, vt)
}
func (h *vtimerHeap) Pop() any {
	old := *h
	n := len(old)
	vt := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return vt
}
