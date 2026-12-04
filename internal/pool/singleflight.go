package pool

import (
	"context"
	"sync"
)

type call[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// singleflight deduplicates concurrent calls with the same key without holding a
// global mutex during network I/O. Waiters also honor their own ctx.Done() without
// cancelling the shared in-flight work for other waiters.
type singleflight[T any] struct {
	mu    sync.Mutex
	calls map[string]*call[T]
}

func newSingleflight[T any]() *singleflight[T] {
	return &singleflight[T]{
		calls: make(map[string]*call[T]),
	}
}

func (g *singleflight[T]) Do(ctx context.Context, key string, fn func() (T, error)) (T, error, bool) {
	g.mu.Lock()
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err, true
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err(), true
		}
	}

	c := &call[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		defer func() {
			if r := recover(); r != nil {
				g.mu.Lock()
				delete(g.calls, key)
				g.mu.Unlock()
				close(c.done)
				panic(r)
			}
		}()
		c.val, c.err = fn()
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		close(c.done)
	}()

	select {
	case <-c.done:
		return c.val, c.err, false
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err(), false
	}
}

// TryStart launches fn in the background ONLY if no call with key is already in flight.
func (g *singleflight[T]) TryStart(key string, fn func() (T, error)) bool {
	g.mu.Lock()
	if _, ok := g.calls[key]; ok {
		g.mu.Unlock()
		return false
	}
	c := &call[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		c.val, c.err = fn()
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		close(c.done)
	}()
	return true
}
