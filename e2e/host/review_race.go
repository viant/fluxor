package main

import (
	"context"
	"sync"
	"time"
)

// File admission happens after checking the reviewed version and before writing
// the decision. Hold each reviewer until both have reached that point.
type reviewRace struct {
	mu    sync.Mutex
	first string
	ready chan struct{}
}

func (r *reviewRace) admit(ctx context.Context, subject string) error {
	r.mu.Lock()
	if r.first == "" {
		r.first = subject
	} else if r.first != subject {
		select {
		case <-r.ready:
		default:
			close(r.ready)
		}
	}
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	select {
	case <-r.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
