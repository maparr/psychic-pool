# psychic-pool

A generic, concurrency-safe **lease pool** in Go.

A platform hands out shared test environments from a fixed fleet. This package
implements a pool that automation can borrow items from (`Acquire`) and return
them to (`Release`), with clean blocking, context cancellation, and shutdown.

```go
import pool "github.com/maparr/psychic-pool"
```

## API

```go
// New creates a pool pre-filled with the given items.
func New[T any](items []T) *Pool[T]

// Acquire blocks until an item is free, then leases and returns it.
// If ctx is cancelled or its deadline passes first, it returns the zero
// value and ctx.Err(). If the pool is closed, it returns ErrPoolClosed.
func (p *Pool[T]) Acquire(ctx context.Context) (T, error)

// Release returns a previously-acquired item to the pool.
func (p *Pool[T]) Release(item T)

// Close makes the pool reject further Acquire calls and unblocks any waiters.
func (p *Pool[T]) Close()
```

## Guarantees

1. **Concurrency-safe** — safe for use by many goroutines; passes `go test -race`.
2. **No busy-waiting** — no polling loops, no `time.Sleep`; `Acquire` is a plain
   blocking channel receive. No goroutine leaks.
3. **Bounded** — at most `len(items)` items are ever leased at once.
4. **Prompt wakeups** — a blocked `Acquire` wakes as soon as an item is
   `Release`d, its `ctx` is cancelled, or the pool is `Close`d — whichever
   comes first.

## Design

The free items live in a buffered channel sized to the fleet, so:

- `Acquire` = receive on that channel, selected against `ctx.Done()` and a
  `done` channel — the runtime blocks and wakes the goroutine for us.
- `Release` = non-blocking send back onto the channel. Because the buffer is
  sized to the fleet, a legitimate return never blocks; a return with no
  matching acquire panics instead of silently deadlocking.
- `Close` closes the `done` channel once (`sync.Once`); a closed channel is
  permanently readable, which releases every waiter at once.

See `pool.go` for the full commented implementation.

## Running the tests

```bash
go test -race ./...
go vet ./...
```

## License

MIT — see [LICENSE](LICENSE).
