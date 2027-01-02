package quantile

import (
	"testing"
	"time"
)

func TestNonPositiveWindowDoesNotHang(t *testing.T) {
	for _, window := range []time.Duration{0, -time.Second} {
		q := New(window, []float64{0.99})
		done := make(chan struct{})
		go func() {
			q.Insert(time.Now().UnixNano())
			_ = q.Result()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("Insert/Result hung with window %v", window)
		}
	}
}
