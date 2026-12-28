// Valkey-based implementation of database.ILocker.

package valkey

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeylock"

	"github.com/go-yaaf/yaaf-common/database"
)

var _ database.ILocker = (*LockerImpl)(nil)

// LockerImpl represents an obtained distributed lock backed by Valkey.
type LockerImpl struct {
	locker   valkeylock.Locker
	key      string
	token    string
	ctx      context.Context
	ctxFunc  context.CancelFunc
	ttlFunc  context.CancelFunc
	deadline time.Time
	once     sync.Once
}

func (r *ValkeyAdapter) getOrCreateLocker() (valkeylock.Locker, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return nil, errClientNotInitialized
	}

	r.lockerMu.Lock()
	defer r.lockerMu.Unlock()

	if r.locker != nil {
		return r.locker, nil
	}

	options, err := valkey.ParseURL(r.uri)
	if err != nil {
		return nil, sanitizeURLError(err)
	}

	locker, err := valkeylock.NewLocker(valkeylock.LockerOption{
		ClientOption:   options,
		KeyMajority:    1,    // Use KeyMajority=1 for a single Valkey instance.
		NoLoopTracking: true, // Requires Valkey >= 7.0.5.
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create valkey locker: %w", err)
	}
	r.locker = locker
	return locker, nil
}

func (r *ValkeyAdapter) obtainLocker(ctx context.Context, key string, ttl time.Duration) (database.ILocker, error) {
	ctx = normalizeContext(ctx)
	if key == "" {
		return nil, errors.New("lock key cannot be empty")
	}

	locker, err := r.getOrCreateLocker()
	if err != nil {
		return nil, err
	}

	lockCtx := ctx
	var ttlCancel context.CancelFunc
	var deadline time.Time
	if ttl > 0 {
		lockCtx, ttlCancel = context.WithTimeout(ctx, ttl)
		deadline = time.Now().Add(ttl)
	}

	heldCtx, cancel, err := locker.WithContext(lockCtx, key)
	if err != nil {
		if ttlCancel != nil {
			ttlCancel()
		}
		return nil, fmt.Errorf("failed to obtain lock for key %q: %w", key, err)
	}

	return &LockerImpl{
		locker:   locker,
		key:      key,
		ctx:      heldCtx,
		ctxFunc:  cancel,
		ttlFunc:  ttlCancel,
		deadline: deadline,
	}, nil
}

// Key returns the locker key used by the lock.
func (l *LockerImpl) Key() string {
	return l.key
}

// Token returns the token value set by the lock.
func (l *LockerImpl) Token() string {
	return l.token
}

// TTL returns the remaining time-to-live of the lock, or 0 if it has expired or been released.
func (l *LockerImpl) TTL(ctx context.Context) (time.Duration, error) {
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if l.ctx != nil && l.ctx.Err() != nil {
		return 0, nil
	}
	if !l.deadline.IsZero() {
		rem := time.Until(l.deadline)
		if rem <= 0 {
			return 0, nil
		}
		return rem, nil
	}
	return 0, errors.New("lock has no TTL configured")
}

// Refresh is not supported by valkeylock because leases are extended automatically while held.
func (l *LockerImpl) Refresh(ctx context.Context, ttl time.Duration) error {
	return errors.New("refresh is not supported by valkeylock")
}

// Release releases the lock. It is safe to call multiple times or concurrently.
func (l *LockerImpl) Release(ctx context.Context) error {
	l.once.Do(func() {
		if l.ctxFunc != nil {
			l.ctxFunc()
		}
		if l.ttlFunc != nil {
			l.ttlFunc()
		}
	})
	return nil
}
