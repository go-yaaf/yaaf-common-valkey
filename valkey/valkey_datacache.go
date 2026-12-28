// Valkey implementation of database.IDataCache.

package valkey

import (
	"context"
	"fmt"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

func expirationMillis(expiration []time.Duration) (int64, bool) {
	if len(expiration) == 0 || expiration[0] <= 0 {
		return 0, false
	}
	return max(1, expiration[0].Milliseconds()), true
}

// region Key actions ----------------------------------------------------------------------------------------------

// GetRaw gets the raw byte value of a key.
func (r *ValkeyAdapter) GetRaw(ctx context.Context, key string) ([]byte, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	cmd := r.rc.B().Get().Key(key).Build()
	return r.rc.Do(ctx, cmd).AsBytes()
}

// Get gets the value of a key and unmarshals it into an Entity.
func (r *ValkeyAdapter) Get(ctx context.Context, factory entity.EntityFactory, key string) (entity.Entity, error) {
	if factory == nil {
		return nil, errNilFactory
	}
	bytes, err := r.GetRaw(ctx, key)
	if err != nil {
		return nil, err
	}
	return rawToEntity(factory, bytes)
}

// SetRaw sets the raw byte value of a key with an optional expiration.
func (r *ValkeyAdapter) SetRaw(ctx context.Context, key string, bytes []byte, expiration ...time.Duration) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}
	var cmd valkey.Completed
	if ms, ok := expirationMillis(expiration); ok {
		cmd = r.rc.B().Set().Key(key).Value(valkey.BinaryString(bytes)).PxMilliseconds(ms).Build()
	} else {
		cmd = r.rc.B().Set().Key(key).Value(valkey.BinaryString(bytes)).Build()
	}
	return r.rc.Do(ctx, cmd).Error()
}

// Set sets the value of a key with an optional expiration.
func (r *ValkeyAdapter) Set(ctx context.Context, key string, ent entity.Entity, expiration ...time.Duration) error {
	bytes, err := entityToRaw(ent)
	if err != nil {
		return err
	}
	return r.SetRaw(ctx, key, bytes, expiration...)
}

// SetNX sets the value of a key only if it does not exist, returning false if it already exists.
func (r *ValkeyAdapter) SetNX(ctx context.Context, key string, ent entity.Entity, expiration ...time.Duration) (bool, error) {
	bytes, err := entityToRaw(ent)
	if err != nil {
		return false, err
	}
	return r.SetRawNX(ctx, key, bytes, expiration...)
}

// SetRawNX sets the raw byte value of a key only if it does not exist, returning false if it already exists.
func (r *ValkeyAdapter) SetRawNX(ctx context.Context, key string, bytes []byte, expiration ...time.Duration) (bool, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return false, errClientNotInitialized
	}
	var cmd valkey.Completed
	if ms, ok := expirationMillis(expiration); ok {
		cmd = r.rc.B().Set().Key(key).Value(valkey.BinaryString(bytes)).Nx().PxMilliseconds(ms).Build()
	} else {
		cmd = r.rc.B().Set().Key(key).Value(valkey.BinaryString(bytes)).Nx().Build()
	}
	ok, err := r.rc.Do(ctx, cmd).AsBool()
	if valkey.IsValkeyNil(err) {
		return false, nil
	}
	return ok, err
}

// Del deletes one or more keys.
func (r *ValkeyAdapter) Del(ctx context.Context, keys ...string) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}
	if len(keys) == 0 {
		return nil
	}
	cmd := r.rc.B().Del().Key(keys...).Build()
	return r.rc.Do(ctx, cmd).Error()
}

// GetKeys retrieves the values of the given keys and unmarshals them into Entities, skipping missing keys.
func (r *ValkeyAdapter) GetKeys(ctx context.Context, factory entity.EntityFactory, keys ...string) ([]entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if factory == nil {
		return nil, errNilFactory
	}
	if len(keys) == 0 {
		return []entity.Entity{}, nil
	}

	cmd := r.rc.B().Mget().Key(keys...).Build()
	values, err := r.rc.Do(ctx, cmd).ToArray()
	if err != nil {
		return nil, err
	}

	entities := make([]entity.Entity, 0, len(values))
	for _, v := range values {
		if v.IsNil() {
			continue
		}
		bytes, err := v.AsBytes()
		if err != nil {
			continue
		}
		if ent, err := rawToEntity(factory, bytes); err == nil {
			entities = append(entities, ent)
		}
	}
	return entities, nil
}

// GetRawKeys retrieves the raw byte values of the given keys, skipping missing keys.
func (r *ValkeyAdapter) GetRawKeys(ctx context.Context, keys ...string) ([]entity.Tuple[string, []byte], error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if len(keys) == 0 {
		return []entity.Tuple[string, []byte]{}, nil
	}

	cmd := r.rc.B().Mget().Key(keys...).Build()
	values, err := r.rc.Do(ctx, cmd).ToArray()
	if err != nil {
		return nil, err
	}

	tuples := make([]entity.Tuple[string, []byte], 0, len(values))
	for i, v := range values {
		if v.IsNil() || i >= len(keys) {
			continue
		}
		bytes, err := v.AsBytes()
		if err != nil {
			continue
		}
		tuples = append(tuples, entity.Tuple[string, []byte]{Key: keys[i], Value: bytes})
	}
	return tuples, nil
}

// AddRaw sets the raw byte value of a key with expiration only if the key does not exist.
func (r *ValkeyAdapter) AddRaw(ctx context.Context, key string, bytes []byte, expiration time.Duration) (bool, error) {
	return r.SetRawNX(ctx, key, bytes, expiration)
}

// Add sets the value of a key with expiration only if the key does not exist.
func (r *ValkeyAdapter) Add(ctx context.Context, key string, ent entity.Entity, expiration time.Duration) (bool, error) {
	bytes, err := entityToRaw(ent)
	if err != nil {
		return false, err
	}
	return r.AddRaw(ctx, key, bytes, expiration)
}

// Rename changes the name of a key.
func (r *ValkeyAdapter) Rename(ctx context.Context, key string, newKey string) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}
	cmd := r.rc.B().Rename().Key(key).Newkey(newKey).Build()
	return r.rc.Do(ctx, cmd).Error()
}

// Scan iterates over keys matching the pattern from the provided cursor.
func (r *ValkeyAdapter) Scan(ctx context.Context, from uint64, match string, count int64) (keys []string, cursor uint64, err error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, 0, errClientNotInitialized
	}
	if len(match) == 0 {
		match = "*"
	}

	var cmd valkey.Completed
	if count > 0 {
		cmd = r.rc.B().Scan().Cursor(from).Match(match).Count(count).Build()
	} else {
		cmd = r.rc.B().Scan().Cursor(from).Match(match).Build()
	}
	se, err := r.rc.Do(ctx, cmd).AsScanEntry()
	if err != nil {
		return nil, 0, err
	}
	return se.Elements, se.Cursor, nil
}

// Exists checks if a key exists.
func (r *ValkeyAdapter) Exists(ctx context.Context, key string) (bool, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return false, errClientNotInitialized
	}
	cmd := r.rc.B().Exists().Key(key).Build()
	return r.rc.Do(ctx, cmd).AsBool()
}

// endregion

// region Hash actions ---------------------------------------------------------------------------------------------

// HGet gets the value of a hash field and unmarshals it into an Entity.
func (r *ValkeyAdapter) HGet(ctx context.Context, factory entity.EntityFactory, key, field string) (entity.Entity, error) {
	if factory == nil {
		return nil, errNilFactory
	}
	bytes, err := r.HGetRaw(ctx, key, field)
	if err != nil {
		return nil, err
	}
	return rawToEntity(factory, bytes)
}

// HGetRaw gets the raw byte value of a hash field.
func (r *ValkeyAdapter) HGetRaw(ctx context.Context, key, field string) ([]byte, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	cmd := r.rc.B().Hget().Key(key).Field(field).Build()
	return r.rc.Do(ctx, cmd).AsBytes()
}

// HKeys gets all field names in a hash.
func (r *ValkeyAdapter) HKeys(ctx context.Context, key string) ([]string, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	cmd := r.rc.B().Hkeys().Key(key).Build()
	return r.rc.Do(ctx, cmd).AsStrSlice()
}

// HGetAll gets all fields and values in a hash, unmarshaling each value into an Entity.
func (r *ValkeyAdapter) HGetAll(ctx context.Context, factory entity.EntityFactory, key string) (map[string]entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if factory == nil {
		return nil, errNilFactory
	}
	cmd := r.rc.B().Hgetall().Key(key).Build()
	list, err := r.rc.Do(ctx, cmd).AsStrMap()
	if err != nil {
		return nil, err
	}

	result := make(map[string]entity.Entity, len(list))
	for k, str := range list {
		if ent, err := rawToEntity(factory, []byte(str)); err == nil {
			result[k] = ent
		}
	}
	return result, nil
}

// HGetRawAll gets all fields and raw byte values in a hash.
func (r *ValkeyAdapter) HGetRawAll(ctx context.Context, key string) (map[string][]byte, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	cmd := r.rc.B().Hgetall().Key(key).Build()
	list, err := r.rc.Do(ctx, cmd).AsStrMap()
	if err != nil {
		return nil, err
	}

	result := make(map[string][]byte, len(list))
	for k, str := range list {
		result[k] = []byte(str)
	}
	return result, nil
}

// HSet sets the value of a hash field.
func (r *ValkeyAdapter) HSet(ctx context.Context, key, field string, ent entity.Entity) error {
	bytes, err := entityToRaw(ent)
	if err != nil {
		return err
	}
	return r.HSetRaw(ctx, key, field, bytes)
}

// HSetRaw sets the raw byte value of a hash field.
func (r *ValkeyAdapter) HSetRaw(ctx context.Context, key, field string, bytes []byte) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}
	cmd := r.rc.B().Hset().Key(key).FieldValue().FieldValue(field, valkey.BinaryString(bytes)).Build()
	return r.rc.Do(ctx, cmd).Error()
}

// HSetNX sets the value of a hash field only if it does not exist.
func (r *ValkeyAdapter) HSetNX(ctx context.Context, key, field string, ent entity.Entity) (bool, error) {
	bytes, err := entityToRaw(ent)
	if err != nil {
		return false, err
	}
	return r.HSetRawNX(ctx, key, field, bytes)
}

// HSetRawNX sets the raw byte value of a hash field only if it does not exist.
func (r *ValkeyAdapter) HSetRawNX(ctx context.Context, key, field string, bytes []byte) (bool, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return false, errClientNotInitialized
	}
	cmd := r.rc.B().Hsetnx().Key(key).Field(field).Value(valkey.BinaryString(bytes)).Build()
	return r.rc.Do(ctx, cmd).AsBool()
}

// HDel deletes one or more hash fields.
func (r *ValkeyAdapter) HDel(ctx context.Context, key string, fields ...string) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}
	if len(fields) == 0 {
		return nil
	}
	cmd := r.rc.B().Hdel().Key(key).Field(fields...).Build()
	return r.rc.Do(ctx, cmd).Error()
}

// HAdd sets the value of a hash field only if it does not exist.
func (r *ValkeyAdapter) HAdd(ctx context.Context, key, field string, ent entity.Entity) (bool, error) {
	return r.HSetNX(ctx, key, field, ent)
}

// HAddRaw sets the raw byte value of a hash field only if it does not exist.
func (r *ValkeyAdapter) HAddRaw(ctx context.Context, key, field string, bytes []byte) (bool, error) {
	return r.HSetRawNX(ctx, key, field, bytes)
}

// HExists checks if a hash field exists.
func (r *ValkeyAdapter) HExists(ctx context.Context, key, field string) (bool, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return false, errClientNotInitialized
	}
	cmd := r.rc.B().Hexists().Key(key).Field(field).Build()
	return r.rc.Do(ctx, cmd).AsBool()
}

// endregion

// region List actions ---------------------------------------------------------------------------------------------

// RPush appends one or multiple values to a list.
func (r *ValkeyAdapter) RPush(ctx context.Context, key string, value ...entity.Entity) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}
	if len(value) == 0 {
		return nil
	}
	values := make([]string, 0, len(value))
	for _, v := range value {
		bytes, err := entityToRaw(v)
		if err != nil {
			return err
		}
		values = append(values, valkey.BinaryString(bytes))
	}
	cmd := r.rc.B().Rpush().Key(key).Element(values...).Build()
	return r.rc.Do(ctx, cmd).Error()
}

// LPush prepends one or multiple values to a list.
func (r *ValkeyAdapter) LPush(ctx context.Context, key string, value ...entity.Entity) error {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return errClientNotInitialized
	}
	if len(value) == 0 {
		return nil
	}
	values := make([]string, 0, len(value))
	for _, v := range value {
		bytes, err := entityToRaw(v)
		if err != nil {
			return err
		}
		values = append(values, valkey.BinaryString(bytes))
	}
	cmd := r.rc.B().Lpush().Key(key).Element(values...).Build()
	return r.rc.Do(ctx, cmd).Error()
}

// RPop removes and returns the last element in a list.
func (r *ValkeyAdapter) RPop(ctx context.Context, factory entity.EntityFactory, key string) (entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if factory == nil {
		return nil, errNilFactory
	}
	cmd := r.rc.B().Rpop().Key(key).Build()
	bytes, err := r.rc.Do(ctx, cmd).AsBytes()
	if err != nil {
		return nil, err
	}
	return rawToEntity(factory, bytes)
}

// LPop removes and returns the first element in a list.
func (r *ValkeyAdapter) LPop(ctx context.Context, factory entity.EntityFactory, key string) (entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if factory == nil {
		return nil, errNilFactory
	}
	cmd := r.rc.B().Lpop().Key(key).Build()
	bytes, err := r.rc.Do(ctx, cmd).AsBytes()
	if err != nil {
		return nil, err
	}
	return rawToEntity(factory, bytes)
}

// BRPop removes and returns the last element in a list, blocking until one is available, ctx is cancelled, or timeout expires.
func (r *ValkeyAdapter) BRPop(ctx context.Context, factory entity.EntityFactory, timeout time.Duration, keys ...string) (string, entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return "", nil, errClientNotInitialized
	}
	if factory == nil {
		return "", nil, errNilFactory
	}
	if len(keys) == 0 {
		return "", nil, errNoKeys
	}
	timeoutSec := timeout.Seconds()
	if timeoutSec < 0 {
		timeoutSec = 0
	}
	cmd := r.rc.B().Brpop().Key(keys...).Timeout(timeoutSec).Build()
	return r.decodeBlockingPop(ctx, cmd, factory)
}

// BLPop removes and returns the first element in a list, blocking until one is available, ctx is cancelled, or timeout expires.
func (r *ValkeyAdapter) BLPop(ctx context.Context, factory entity.EntityFactory, timeout time.Duration, keys ...string) (string, entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return "", nil, errClientNotInitialized
	}
	if factory == nil {
		return "", nil, errNilFactory
	}
	if len(keys) == 0 {
		return "", nil, errNoKeys
	}
	timeoutSec := timeout.Seconds()
	if timeoutSec < 0 {
		timeoutSec = 0
	}
	cmd := r.rc.B().Blpop().Key(keys...).Timeout(timeoutSec).Build()
	return r.decodeBlockingPop(ctx, cmd, factory)
}

func (r *ValkeyAdapter) decodeBlockingPop(ctx context.Context, cmd valkey.Completed, factory entity.EntityFactory) (string, entity.Entity, error) {
	arr, err := r.rc.Do(ctx, cmd).ToArray()
	if err != nil {
		return "", nil, err
	}
	if len(arr) != 2 {
		return "", nil, fmt.Errorf("unexpected response length: got %d, want 2", len(arr))
	}
	poppedKey, err := arr[0].ToString()
	if err != nil {
		return "", nil, err
	}
	bytes, err := arr[1].AsBytes()
	if err != nil {
		return "", nil, err
	}
	ent, err := rawToEntity(factory, bytes)
	if err != nil {
		return "", nil, err
	}
	return poppedKey, ent, nil
}

// LRange gets a range of elements from a list.
func (r *ValkeyAdapter) LRange(ctx context.Context, factory entity.EntityFactory, key string, start, stop int64) ([]entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if factory == nil {
		return nil, errNilFactory
	}
	cmd := r.rc.B().Lrange().Key(key).Start(start).Stop(stop).Build()
	values, err := r.rc.Do(ctx, cmd).ToArray()
	if err != nil {
		return nil, err
	}

	result := make([]entity.Entity, 0, len(values))
	for _, v := range values {
		if v.IsNil() {
			continue
		}
		bytes, err := v.AsBytes()
		if err != nil {
			continue
		}
		if ent, err := rawToEntity(factory, bytes); err == nil {
			result = append(result, ent)
		}
	}
	return result, nil
}

// LLen returns the length of a list, or 0 on error.
func (r *ValkeyAdapter) LLen(ctx context.Context, key string) int64 {
	ctx = normalizeContext(ctx)
	if r.rc == nil {
		return 0
	}
	cmd := r.rc.B().Llen().Key(key).Build()
	rt, err := r.rc.Do(ctx, cmd).AsInt64()
	if err != nil {
		return 0
	}
	return rt
}

// endregion

// region Distribute Locker actions ------------------------------------------------------------------------------------

// ObtainLocker tries to obtain a distributed lock using key with the given TTL.
func (r *ValkeyAdapter) ObtainLocker(ctx context.Context, key string, ttl time.Duration) (database.ILocker, error) {
	return r.obtainLocker(ctx, key, ttl)
}

// endregion
