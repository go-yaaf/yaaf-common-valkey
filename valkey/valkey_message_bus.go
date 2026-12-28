// Valkey implementation of messaging.IMessageBus.

package valkey

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/messaging"
)

const pubSubBufferSize = 1024

var (
	_ messaging.IMessageProducer = (*producer)(nil)
	_ messaging.IMessageConsumer = (*consumer)(nil)
)

// region Message Bus actions ------------------------------------------------------------------------------------------

// Publish sends one or more messages to their respective topics.
func (r *ValkeyAdapter) Publish(ctx context.Context, messages ...messaging.IMessage) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.rc == nil {
		return errClientNotInitialized
	}
	return publishMessages(ctx, r.rc, "", messages)
}

func publishMessages(ctx context.Context, rc valkey.Client, defaultTopic string, messages []messaging.IMessage) error {
	type encodedMsg struct {
		topic string
		data  []byte
	}

	var encoded []encodedMsg
	for _, msg := range messages {
		if msg == nil {
			continue
		}
		bytes, err := messageToRaw(msg)
		if err != nil {
			return err
		}
		topic := msg.Topic()
		if topic == "" {
			topic = defaultTopic
		}
		if len(messages) == 1 {
			cmd := rc.B().Publish().Channel(topic).Message(valkey.BinaryString(bytes)).Build()
			return rc.Do(ctx, cmd).Error()
		}
		if encoded == nil {
			encoded = make([]encodedMsg, 0, len(messages))
		}
		encoded = append(encoded, encodedMsg{topic: topic, data: bytes})
	}

	if len(encoded) == 0 {
		return nil
	}
	if len(encoded) == 1 {
		cmd := rc.B().Publish().Channel(encoded[0].topic).Message(valkey.BinaryString(encoded[0].data)).Build()
		return rc.Do(ctx, cmd).Error()
	}

	cmds := make([]valkey.Completed, len(encoded))
	for i, em := range encoded {
		cmds[i] = rc.B().Publish().Channel(em.topic).Message(valkey.BinaryString(em.data)).Build()
	}
	for _, res := range rc.DoMulti(ctx, cmds...) {
		if err := res.Error(); err != nil {
			return err
		}
	}
	return nil
}

// Subscribe creates a subscription on one or more topics (or glob patterns containing "*").
// Cancelling ctx or calling Unsubscribe stops the subscription and releases its dedicated connection.
func (r *ValkeyAdapter) Subscribe(ctx context.Context, subscriberName string, factory messaging.MessageFactory, callback messaging.SubscriptionCallback, topics ...string) (string, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if r.rc == nil {
		return "", errClientNotInitialized
	}
	if factory == nil {
		return "", errNilFactory
	}
	if callback == nil {
		return "", errNilCallback
	}
	if len(topics) == 0 {
		return "", errNoTopics
	}

	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return "", errClientNotInitialized
	}

	topicArray, isPattern := copyTopics(topics)

	dc, cancelDedicate := r.rc.Dedicate()
	msgCh := make(chan string, pubSubBufferSize)
	done := make(chan struct{})
	var stopOnce sync.Once
	// Close done before cancelDedicate so OnMessage never blocks while the reader drains.
	stop := func() {
		stopOnce.Do(func() {
			close(done)
			cancelDedicate()
		})
	}

	wait := dc.SetPubSubHooks(valkey.PubSubHooks{
		OnMessage: func(m valkey.PubSubMessage) {
			select {
			case msgCh <- m.Message:
			case <-done:
			}
		},
	})

	subCmd := buildSubscribeCmd(dc, topicArray, isPattern)
	if err := dc.Do(ctx, subCmd).Error(); err != nil {
		stop()
		return "", err
	}

	subscriptionID := entity.NanoID()

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		stop()
		return "", errClientNotInitialized
	}
	if r.subs == nil {
		r.subs = make(map[string]subscriber)
	}
	r.subs[subscriptionID] = subscriber{
		topics: topicArray,
		stop:   stop,
	}
	r.mu.Unlock()

	go func() {
		defer func() {
			r.mu.Lock()
			delete(r.subs, subscriptionID)
			r.mu.Unlock()
			stop()
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-wait:
				return
			case payload := <-msgCh:
				msg, err := rawToMessage(factory, []byte(payload))
				if err != nil {
					continue
				}
				callback(msg)
			}
		}
	}()

	return subscriptionID, nil
}

// Unsubscribe removes a subscription by ID and stops its listener goroutine.
func (r *ValkeyAdapter) Unsubscribe(ctx context.Context, subscriptionId string) bool {
	if normalizeContext(ctx).Err() != nil {
		return false
	}

	r.mu.Lock()
	sub, ok := r.subs[subscriptionId]
	if !ok {
		r.mu.Unlock()
		return false
	}
	delete(r.subs, subscriptionId)
	r.mu.Unlock()

	if sub.stop != nil {
		sub.stop()
	}
	return true
}

// Push appends one or multiple messages to their respective queues.
func (r *ValkeyAdapter) Push(ctx context.Context, messages ...messaging.IMessage) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.rc == nil {
		return errClientNotInitialized
	}

	type encodedMsg struct {
		topic string
		data  []byte
	}

	var encoded []encodedMsg
	for _, msg := range messages {
		if msg == nil {
			continue
		}
		bytes, err := messageToRaw(msg)
		if err != nil {
			return err
		}
		if len(messages) == 1 {
			cmd := r.rc.B().Lpush().Key(msg.Topic()).Element(valkey.BinaryString(bytes)).Build()
			return r.rc.Do(ctx, cmd).Error()
		}
		if encoded == nil {
			encoded = make([]encodedMsg, 0, len(messages))
		}
		encoded = append(encoded, encodedMsg{topic: msg.Topic(), data: bytes})
	}

	if len(encoded) == 0 {
		return nil
	}
	if len(encoded) == 1 {
		cmd := r.rc.B().Lpush().Key(encoded[0].topic).Element(valkey.BinaryString(encoded[0].data)).Build()
		return r.rc.Do(ctx, cmd).Error()
	}

	cmds := make([]valkey.Completed, len(encoded))
	for i, em := range encoded {
		cmds[i] = r.rc.B().Lpush().Key(em.topic).Element(valkey.BinaryString(em.data)).Build()
	}
	for _, res := range r.rc.DoMulti(ctx, cmds...) {
		if err := res.Error(); err != nil {
			return err
		}
	}
	return nil
}

// Pop removes and returns the last message in a queue, blocking until one is available, ctx is cancelled, or timeout expires.
func (r *ValkeyAdapter) Pop(ctx context.Context, factory messaging.MessageFactory, timeout time.Duration, queue ...string) (messaging.IMessage, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if factory == nil {
		return nil, errNilFactory
	}

	if len(queue) == 0 {
		msg := factory()
		if msg == nil {
			return nil, errNoTopics
		}
		queue = []string{msg.Topic()}
	}

	if timeout <= 0 {
		for _, q := range queue {
			cmd := r.rc.B().Rpop().Key(q).Build()
			bytes, err := r.rc.Do(ctx, cmd).AsBytes()
			if valkey.IsValkeyNil(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			return rawToMessage(factory, bytes)
		}
		return nil, valkey.Nil
	}

	cmd := r.rc.B().Brpop().Key(queue...).Timeout(timeout.Seconds()).Build()
	arr, err := r.rc.Do(ctx, cmd).ToArray()
	if err != nil {
		return nil, err
	}
	if len(arr) != 2 {
		return nil, valkey.Nil
	}
	bytes, err := arr[1].AsBytes()
	if err != nil {
		return nil, err
	}
	return rawToMessage(factory, bytes)
}

// CreateProducer creates a message producer for a specific topic.
func (r *ValkeyAdapter) CreateProducer(ctx context.Context, topic string) (messaging.IMessageProducer, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	return &producer{
		rc:    r.rc,
		topic: topic,
	}, nil
}

// CreateConsumer creates a message consumer subscribed to one or more topics (or glob patterns containing "*").
func (r *ValkeyAdapter) CreateConsumer(ctx context.Context, subscription string, mf messaging.MessageFactory, topics ...string) (messaging.IMessageConsumer, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.rc == nil {
		return nil, errClientNotInitialized
	}
	if mf == nil {
		return nil, errNilFactory
	}
	if len(topics) == 0 {
		return nil, errNoTopics
	}

	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return nil, errClientNotInitialized
	}

	topicArray, isPattern := copyTopics(topics)

	dc, cancelDedicate := r.rc.Dedicate()
	msgCh := make(chan string, pubSubBufferSize)
	done := make(chan struct{})
	var stopOnce sync.Once
	// Close done before cancelDedicate so OnMessage never blocks while the reader drains.
	stop := func() {
		stopOnce.Do(func() {
			close(done)
			cancelDedicate()
		})
	}

	wait := dc.SetPubSubHooks(valkey.PubSubHooks{
		OnMessage: func(m valkey.PubSubMessage) {
			select {
			case msgCh <- m.Message:
			case <-done:
			}
		},
	})

	subCmd := buildSubscribeCmd(dc, topicArray, isPattern)
	if err := dc.Do(ctx, subCmd).Error(); err != nil {
		stop()
		return nil, err
	}

	return &consumer{
		factory:   mf,
		isPattern: isPattern,
		topics:    topicArray,
		msgCh:     msgCh,
		done:      done,
		wait:      wait,
		stop:      stop,
	}, nil
}

func copyTopics(topics []string) ([]string, bool) {
	topicArray := make([]string, len(topics))
	isPattern := false
	for i, t := range topics {
		if strings.Contains(t, "*") {
			isPattern = true
		}
		topicArray[i] = t
	}
	return topicArray, isPattern
}

func buildSubscribeCmd(dc valkey.DedicatedClient, topics []string, isPattern bool) valkey.Completed {
	if isPattern {
		return dc.B().Psubscribe().Pattern(topics...).Build()
	}
	return dc.B().Subscribe().Channel(topics...).Build()
}

// endregion

// region Producer actions ---------------------------------------------------------------------------------------------

type producer struct {
	rc    valkey.Client
	topic string
}

// Close releases producer resources.
func (p *producer) Close() error {
	return nil
}

// Publish sends one or more messages to their topic (falling back to the producer's default topic if empty).
func (p *producer) Publish(ctx context.Context, messages ...messaging.IMessage) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.rc == nil {
		return errClientNotInitialized
	}
	return publishMessages(ctx, p.rc, p.topic, messages)
}

// endregion

// region Consumer methods  --------------------------------------------------------------------------------------------

type consumer struct {
	factory   messaging.MessageFactory
	isPattern bool
	topics    []string
	msgCh     chan string
	done      chan struct{}
	wait      <-chan error
	stop      func()
}

// Close stops the consumer and releases its dedicated Valkey connection. It is safe to call multiple times.
func (p *consumer) Close() error {
	if p.stop != nil {
		p.stop()
	}
	return nil
}

// Read retrieves a message from the subscribed topics, blocking until a message arrives, ctx is cancelled,
// the consumer is closed, or timeout expires. A timeout <= 0 blocks until a message arrives or cancellation.
func (p *consumer) Read(ctx context.Context, timeout time.Duration) (messaging.IMessage, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.factory == nil {
		return nil, errNilFactory
	}
	if p.done == nil || p.msgCh == nil {
		return nil, errConsumerClosed
	}

	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.done:
			return nil, errConsumerClosed
		case <-p.wait:
			return nil, errConsumerClosed
		case payload := <-p.msgCh:
			return rawToMessage(p.factory, []byte(payload))
		case <-timer.C:
			return nil, errReadTimeout
		}
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.done:
		return nil, errConsumerClosed
	case <-p.wait:
		return nil, errConsumerClosed
	case payload := <-p.msgCh:
		return rawToMessage(p.factory, []byte(payload))
	}
}

// endregion
