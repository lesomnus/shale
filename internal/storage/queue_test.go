package storage

import (
	"context"
	"sync"
	"testing"
	"time"
)

// A backlogged class is served at least once per round: a MAINT job does
// not wait behind every WRITE, and a WRITE does not wait behind a walk.
func TestQueueRoundRobin(t *testing.T) {
	q := NewQueue(Quanta{4, 4, 1}, Caps{100, 100, 100})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Hold the worker until every job is queued.
	gate := make(chan struct{})
	var order []string
	var mu sync.Mutex
	go q.Run(ctx)
	var wg sync.WaitGroup
	submit := func(class Class, cost int64, name string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q.Submit(ctx, class, cost, func() error {
				mu.Lock()
				order = append(order, name)
				mu.Unlock()

				return nil
			})
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		q.Submit(ctx, ClassWrite, 0, func() error { <-gate; return nil })
	}()
	time.Sleep(50 * time.Millisecond)
	for i := range 4 {
		submit(ClassWrite, 4, "w")
		submit(ClassRead, 4, "r")
		_ = i
	}
	submit(ClassMaint, 1, "m")
	time.Sleep(50 * time.Millisecond)
	close(gate)
	wg.Wait()

	// Nine jobs ran; the MAINT one did not run last.
	if len(order) != 9 {
		t.Fatalf("%d jobs ran: %v", len(order), order)
	}
	last := order[len(order)-1]
	if last == "m" {
		t.Fatalf("MAINT starved: %v", order)
	}
}

func TestQueueBacklog(t *testing.T) {
	q := NewQueue(DefaultQuanta, Caps{1, 1, 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// No worker: the first job fills the cap, the second is refused.
	go q.Submit(ctx, ClassRead, 1, func() error { return nil })
	time.Sleep(20 * time.Millisecond)
	if err := q.Submit(ctx, ClassRead, 1, func() error { return nil }); err != ErrBacklog {
		t.Fatalf("got %v", err)
	}
	// A caller that gives up takes its job back.
	cctx, ccancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer ccancel()
	if err := q.Submit(cctx, ClassWrite, 1, func() error { return nil }); err == nil {
		t.Fatal("a job nobody ran did not time out")
	}
	if q.Depth(ClassWrite) != 0 {
		t.Fatal("the abandoned job is still queued")
	}
}

// With two workers, two jobs run at once: each waits for the other to
// start. With one, jobs never overlap.
func TestQueueWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q := NewQueue(Quanta{}, Caps{})
	q.Workers = 2
	go q.Run(ctx)
	var started sync.WaitGroup
	started.Add(2)
	both := make(chan struct{})
	go func() { started.Wait(); close(both) }()
	errs := make(chan error, 2)
	for _, class := range []Class{ClassRead, ClassWrite} {
		go func() {
			errs <- q.Submit(ctx, class, 1, func() error {
				started.Done()
				select {
				case <-both:
					return nil
				case <-time.After(5 * time.Second):
					return context.DeadlineExceeded
				}
			})
		}()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("two workers did not run two jobs at once: %v", err)
		}
	}

	one := NewQueue(Quanta{}, Caps{})
	go one.Run(ctx)
	var mu sync.Mutex
	running, most := 0, 0
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			one.Submit(ctx, Class(i%int(classes)), 1, func() error {
				mu.Lock()
				running++
				most = max(most, running)
				mu.Unlock()
				time.Sleep(5 * time.Millisecond)
				mu.Lock()
				running--
				mu.Unlock()

				return nil
			})
		}()
	}
	wg.Wait()
	if most != 1 {
		t.Fatalf("one worker ran %d jobs at once", most)
	}
}

// A job still queued when the queue closes is answered, not left waiting for
// a worker that is gone: an unlink waits on no context of its own.
func TestQueueCloseAnswersQueued(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	q := NewQueue(DefaultQuanta, DefaultCaps)
	ran := make(chan struct{})
	go func() { q.Run(ctx); close(ran) }()

	gate, held := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- q.Submit(context.Background(), ClassWrite, 1, func() error { close(held); <-gate; return nil })
	}()
	<-held
	queued := make(chan error, 1)
	go func() {
		queued <- q.Submit(context.Background(), ClassMaint, 1, func() error { t.Error("ran on a closed queue"); return nil })
	}()
	for q.Depth(ClassMaint) == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-queued:
		if err == nil {
			t.Fatal("a job that did not run was answered as done")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the queued job was never answered")
	}
	close(gate)
	if err := <-first; err != nil {
		t.Fatalf("the job that was running: %v", err)
	}
	<-ran
}
