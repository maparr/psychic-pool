package pool

import (
	"context"
	"errors"
	"sync"
)

var ErrPoolClosed = errors.New("pool: closed")

type Pool[T any] struct {
	items     chan T
	done      chan struct{}
	closeOnce sync.Once
}

func New[T any](items []T) *Pool[T] {
	p := &Pool[T]{
		items: make(chan T, len(items)),
		done:  make(chan struct{}),
	}
	for _, item := range items {
		p.items <- item
	}
	return p
}

func (p *Pool[T]) Acquire(ctx context.Context) (T, error) {
	var zero T

	// Fast-path checks
	select {
	case <-p.done:
		return zero, ErrPoolClosed
	default:
	}

	if err := ctx.Err(); err != nil {
		return zero, err
	}

	select {
	case item := <-p.items:
		return item, nil
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-p.done:
		return zero, ErrPoolClosed
	}
}

func (p *Pool[T]) Release(item T) {
	select {
	case p.items <- item:
	default:
		// Prevent over-release which would block
		panic("pool: Release without a matching Acquire")
	}
}

func (p *Pool[T]) Close() {
	p.closeOnce.Do(func() { close(p.done) })
}
