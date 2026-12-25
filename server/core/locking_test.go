package core

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// The instruments are made once, whoever asks first (the race detector's).
func TestMetricsMadeOnce(t *testing.T) {
	d := &Deps{}
	var wg sync.WaitGroup
	ms := make([]*Metrics, 8)
	for i := range ms {
		wg.Go(func() { ms[i] = d.metrics() })
	}
	wg.Wait()
	for _, m := range ms {
		require.Same(t, ms[0], m)
	}
}
