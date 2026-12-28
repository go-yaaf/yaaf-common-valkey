// Valkey-based implementation of IDataCache and IMessageBus interfaces.

package valkey

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeylock"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/messaging"
)

var (
	_ database.IDataCache   = (*ValkeyAdapter)(nil)
	_ messaging.IMessageBus = (*ValkeyAdapter)(nil)
)

var (
	errClientNotInitialized = errors.New("valkey client not initialized")
	errNilFactory           = errors.New("factory cannot be nil")
	errNilCallback          = errors.New("callback cannot be nil")
	errNoTopics             = errors.New("at least one topic is required")
	errNoKeys               = errors.New("at least one key is required")
	errConsumerClosed       = errors.New("consumer closed")
	errReadTimeout          = errors.New("read timeout")
)

// region Data structure and methods  ----------------------------------------------------------------------------------

type subscriber struct {
	topics []string
	stop   func()
}

// ValkeyAdapter implements database.IDataCache and messaging.IMessageBus backed by Valkey.
type ValkeyAdapter struct {
	rc   valkey.Client
	subs map[string]subscriber
	mu   sync.RWMutex

	uri      string
	lockerMu sync.Mutex
	locker   valkeylock.Locker
	closed   bool
}

// NewValkeyDataCache creates a Valkey-backed database.IDataCache implementation.
//
// URI represents the Valkey connection string in the format valkey://user:password@host:port/db
// (valkeys://, redis://, rediss://, and unix:// are also supported).
func NewValkeyDataCache(URI string) (database.IDataCache, error) {
	valkeyClient, err := getValkeyClient(URI)
	if err != nil {
		return nil, err
	}
	return &ValkeyAdapter{
		rc:   valkeyClient,
		subs: make(map[string]subscriber),
		uri:  URI,
	}, nil
}

// NewValkeyMessageBus creates a Valkey-backed messaging.IMessageBus implementation.
//
// URI represents the Valkey connection string in the format valkey://user:password@host:port/db
// (valkeys://, redis://, rediss://, and unix:// are also supported).
func NewValkeyMessageBus(URI string) (messaging.IMessageBus, error) {
	valkeyClient, err := getValkeyClient(URI)
	if err != nil {
		return nil, err
	}
	return &ValkeyAdapter{
		rc:   valkeyClient,
		subs: make(map[string]subscriber),
		uri:  URI,
	}, nil
}

// Ping tests connectivity to Valkey up to retries times, waiting intervalInSeconds between attempts.
func (r *ValkeyAdapter) Ping(ctx context.Context, retries uint, intervalInSeconds uint) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}

	attempts := retries
	if attempts == 0 {
		attempts = 1
	}

	var lastErr error
	for i := uint(0); i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		cmd := r.rc.B().Ping().Build()
		if err := r.rc.Do(ctx, cmd).Error(); err == nil {
			return nil
		} else {
			lastErr = err
		}

		if i+1 < attempts && intervalInSeconds > 0 {
			timer := time.NewTimer(time.Duration(intervalInSeconds) * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("no connection: %w", lastErr)
}

// Close stops all active subscriptions, closes any shared distributed locker, and releases the Valkey client.
func (r *ValkeyAdapter) Close() error {
	r.mu.Lock()
	r.closed = true
	stops := make([]func(), 0, len(r.subs))
	for _, sub := range r.subs {
		if sub.stop != nil {
			stops = append(stops, sub.stop)
		}
	}
	clear(r.subs)
	r.mu.Unlock()

	for _, stop := range stops {
		stop()
	}

	r.lockerMu.Lock()
	lck := r.locker
	r.locker = nil
	r.lockerMu.Unlock()
	if lck != nil {
		lck.Close()
	}

	if r.rc != nil {
		r.rc.Close()
	}
	return nil
}

// CloneDataCache creates a new database.IDataCache instance using the same URI.
func (r *ValkeyAdapter) CloneDataCache() (database.IDataCache, error) {
	return NewValkeyDataCache(r.uri)
}

// CloneMessageBus creates a new messaging.IMessageBus instance using the same URI.
func (r *ValkeyAdapter) CloneMessageBus() (messaging.IMessageBus, error) {
	return NewValkeyMessageBus(r.uri)
}

// endregion

// region PRIVATE SECTION ----------------------------------------------------------------------------------------------

func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// sanitizeURLError strips raw URL details (which may contain credentials) from *url.Error.
func sanitizeURLError(err error) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("invalid valkey URI: %w", urlErr.Err)
	}
	return fmt.Errorf("invalid valkey URI: %w", err)
}

// getValkeyClient parses URI and constructs a valkey.Client with a default client name.
func getValkeyClient(URI string) (valkey.Client, error) {
	options, err := valkey.ParseURL(URI)
	if err != nil {
		return nil, sanitizeURLError(err)
	}

	if options.ClientName == "" {
		if path, execErr := os.Executable(); execErr == nil {
			options.ClientName = fmt.Sprintf("%s:%d", filepath.Base(path), os.Getpid())
		} else {
			options.ClientName = fmt.Sprintf("_:%d", os.Getpid())
		}
	}

	valkeyClient, err := valkey.NewClient(options)
	if err != nil {
		return nil, fmt.Errorf("failed to create valkey client: %w", err)
	}
	if valkeyClient == nil {
		return nil, errClientNotInitialized
	}
	return valkeyClient, nil
}

// rawToEntity unmarshals raw bytes into a new entity produced by factory.
func rawToEntity(factory entity.EntityFactory, bytes []byte) (entity.Entity, error) {
	if factory == nil {
		return nil, errNilFactory
	}
	ent := factory()
	if err := entity.Unmarshal(bytes, &ent); err != nil {
		return nil, fmt.Errorf("failed to unmarshal entity: %w", err)
	}
	return ent, nil
}

// entityToRaw marshals an entity into raw bytes.
func entityToRaw(ent entity.Entity) ([]byte, error) {
	if ent == nil {
		return nil, errors.New("entity cannot be nil")
	}
	data, err := entity.Marshal(ent)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal entity: %w", err)
	}
	return data, nil
}

// rawToMessage unmarshals raw bytes into a new message produced by factory.
func rawToMessage(factory messaging.MessageFactory, bytes []byte) (messaging.IMessage, error) {
	if factory == nil {
		return nil, errNilFactory
	}
	msg := factory()
	if err := entity.Unmarshal(bytes, &msg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal message: %w", err)
	}
	return msg, nil
}

// messageToRaw marshals a message into raw bytes.
func messageToRaw(msg messaging.IMessage) ([]byte, error) {
	if msg == nil {
		return nil, errors.New("message cannot be nil")
	}
	data, err := entity.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal message: %w", err)
	}
	return data, nil
}

// endregion
