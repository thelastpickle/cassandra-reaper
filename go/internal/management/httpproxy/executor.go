package httpproxy

import (
	"errors"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// errRejected is Java's RejectedExecutionException: the executor was shut down.
var errRejected = errors.New("task rejected: executor is shut down")

// serialExecutor is Java's Executors.newSingleThreadExecutor(): one goroutine runs the submitted
// tasks one at a time in submit order, from an unbounded FIFO queue, so submit never blocks.
// After shutdown no task is accepted; tasks already queued still run, then the goroutine exits.
// A panicking task is logged and the goroutine keeps serving, as Java's executor survives a
// throwing task.
type serialExecutor struct {
	mu       sync.Mutex
	cond     *sync.Cond
	queue    []func()
	shutDown bool
	done     chan struct{} // closed when the goroutine exits
}

func newSerialExecutor() *serialExecutor {
	e := &serialExecutor{done: make(chan struct{})}
	e.cond = sync.NewCond(&e.mu)
	go e.run()
	return e
}

func (e *serialExecutor) submit(task func()) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.shutDown {
		return errRejected
	}
	e.queue = append(e.queue, task)
	e.cond.Signal()
	return nil
}

// shutdown stops accepting tasks; it does not wait for queued ones. Calling it again is a no-op.
func (e *serialExecutor) shutdown() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.shutDown = true
	e.cond.Signal()
}

func (e *serialExecutor) run() {
	defer close(e.done)
	for {
		e.mu.Lock()
		for len(e.queue) == 0 && !e.shutDown {
			e.cond.Wait()
		}
		if len(e.queue) == 0 {
			e.mu.Unlock()
			return
		}
		task := e.queue[0]
		e.queue[0] = nil
		e.queue = e.queue[1:]
		e.mu.Unlock()
		runTask(task)
	}
}

func runTask(task func()) {
	defer func() {
		if r := recover(); r != nil {
			logging.For(httpCassandraManagementProxyLogger).Warn("Repair status task panicked", "panic", r)
		}
	}()
	task()
}
