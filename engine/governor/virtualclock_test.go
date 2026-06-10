package governor

import (
	"testing"
	"time"
)

// The virtual clock is the deterministic time source the whole suite depends on.
// If it is wrong, every other test is suspect, so it is exercised directly.

func TestVirtualClock_TimerFiresOnAdvance(t *testing.T) {
	c := newVirtualClock()
	tm := c.NewTimer(time.Second)
	select {
	case <-tm.C():
		t.Fatal("timer must not fire before the clock advances to its deadline")
	default:
	}
	c.Advance(time.Second)
	select {
	case got := <-tm.C():
		if !got.Equal(c.Now()) {
			t.Fatalf("timer fire value should equal its deadline %v, got %v", c.Now(), got)
		}
	default:
		t.Fatal("timer must fire once the clock advances to its deadline")
	}
}

func TestVirtualClock_PartialAdvanceDoesNotFire(t *testing.T) {
	c := newVirtualClock()
	tm := c.NewTimer(time.Second)
	c.Advance(999 * time.Millisecond)
	select {
	case <-tm.C():
		t.Fatal("timer must not fire before its full duration elapses")
	default:
	}
	c.Advance(time.Millisecond)
	select {
	case <-tm.C():
	default:
		t.Fatal("timer must fire once the remaining duration elapses")
	}
}

func TestVirtualClock_FiresInDeadlineOrder(t *testing.T) {
	c := newVirtualClock()
	t3 := c.NewTimer(3 * time.Second)
	t1 := c.NewTimer(1 * time.Second)
	t2 := c.NewTimer(2 * time.Second)
	c.Advance(5 * time.Second)
	// All should have fired; their fire values must be in deadline order.
	v1 := <-t1.C()
	v2 := <-t2.C()
	v3 := <-t3.C()
	if !v1.Before(v2) || !v2.Before(v3) {
		t.Fatalf("timers must fire with deadline-ordered values: %v, %v, %v", v1, v2, v3)
	}
}

func TestVirtualClock_StopPreventsFire(t *testing.T) {
	c := newVirtualClock()
	tm := c.NewTimer(time.Second)
	if !tm.Stop() {
		t.Fatal("Stop must report true for a not-yet-fired timer")
	}
	c.Advance(2 * time.Second)
	select {
	case <-tm.C():
		t.Fatal("a stopped timer must never fire")
	default:
	}
	if tm.Stop() {
		t.Fatal("Stop on an already-stopped timer must report false")
	}
}

func TestVirtualClock_NonPositiveTimerFiresImmediately(t *testing.T) {
	c := newVirtualClock()
	// A zero/negative duration timer fires on registration so a dispatcher that
	// immediately selects on it does not stall.
	tm := c.NewTimer(0)
	select {
	case <-tm.C():
	default:
		t.Fatal("a zero-duration timer must already be fired when registered")
	}
	neg := c.NewTimer(-time.Second)
	select {
	case <-neg.C():
	default:
		t.Fatal("a negative-duration timer must already be fired when registered")
	}
}

func TestVirtualClock_NextDeadlineReportsEarliest(t *testing.T) {
	c := newVirtualClock()
	if _, ok := c.nextDeadline(); ok {
		t.Fatal("no timers armed: nextDeadline must report none")
	}
	want := c.Now().Add(2 * time.Second)
	c.NewTimer(5 * time.Second)
	c.NewTimer(2 * time.Second)
	c.NewTimer(9 * time.Second)
	dl, ok := c.nextDeadline()
	if !ok || !dl.Equal(want) {
		t.Fatalf("nextDeadline must report the earliest deadline %v, got %v (ok=%v)", want, dl, ok)
	}
}

func TestVirtualClock_NowIsMonotonicUnderAdvance(t *testing.T) {
	c := newVirtualClock()
	prev := c.Now()
	for i := 0; i < 10; i++ {
		c.Advance(time.Duration(i) * time.Millisecond)
		now := c.Now()
		if now.Before(prev) {
			t.Fatalf("virtual time must be monotonic: %v then %v", prev, now)
		}
		prev = now
	}
}
