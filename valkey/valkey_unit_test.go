package valkey

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/messaging"
)

// region Test entities and messages -----------------------------------------------------------------------------------

type testEntity struct {
	entity.BaseEntity
	Name string `json:"name"`
}

func (e *testEntity) TABLE() string { return "test_entity" }
func (e *testEntity) NAME() string  { return e.Name }

func newTestEntity() entity.Entity { return &testEntity{} }

type testMessage struct {
	messaging.BaseMessage
	Text string `json:"text"`
}

func (m *testMessage) Payload() any { return m.Text }

func newTestMessage() messaging.IMessage { return &testMessage{} }

func makeTestMessage(topic, text string) messaging.IMessage {
	m := &testMessage{Text: text}
	m.MsgTopic = topic
	m.MsgSessionId = "sid-" + text
	return m
}

type failingMarshalEntity struct {
	entity.BaseEntity
}

func (e *failingMarshalEntity) TABLE() string { return "fail" }
func (e *failingMarshalEntity) NAME() string  { return "fail" }
func (e *failingMarshalEntity) MarshalJSON() ([]byte, error) {
	return nil, errors.New("marshal boom")
}

type failingMarshalMessage struct {
	messaging.BaseMessage
}

func (m *failingMarshalMessage) Payload() any { return nil }
func (m *failingMarshalMessage) MarshalJSON() ([]byte, error) {
	return nil, errors.New("msg marshal boom")
}

// endregion

// region In-memory RESP2 fake server ----------------------------------------------------------------------------------

type fakeConn struct {
	conn net.Conn
	out  chan []byte
	done chan struct{}
	once sync.Once

	mu    sync.Mutex
	subs  map[string]struct{}
	psubs map[string]struct{}
}

func newFakeConn(c net.Conn) *fakeConn {
	fc := &fakeConn{
		conn:  c,
		out:   make(chan []byte, 256),
		done:  make(chan struct{}),
		subs:  make(map[string]struct{}),
		psubs: make(map[string]struct{}),
	}
	go func() {
		for {
			select {
			case <-fc.done:
				return
			case data := <-fc.out:
				if _, err := fc.conn.Write(data); err != nil {
					fc.close()
					return
				}
			}
		}
	}()
	return fc
}

func (fc *fakeConn) send(data []byte) {
	select {
	case fc.out <- data:
	case <-fc.done:
	}
}

func (fc *fakeConn) close() {
	fc.once.Do(func() {
		close(fc.done)
		_ = fc.conn.Close()
	})
}

type fakeValkeyServer struct {
	mu           sync.Mutex
	kv           map[string][]byte
	hashes       map[string]map[string][]byte
	lists        map[string][][]byte
	conns        map[*fakeConn]struct{}
	listNotify   chan struct{}
	pingFailures int
	lastSetArgs  []string
	lastPopArgs  []string
	lastScanArgs []string
	closed       bool
	wg           sync.WaitGroup
}

func newFakeValkeyServer() *fakeValkeyServer {
	return &fakeValkeyServer{
		kv:         make(map[string][]byte),
		hashes:     make(map[string]map[string][]byte),
		lists:      make(map[string][][]byte),
		conns:      make(map[*fakeConn]struct{}),
		listNotify: make(chan struct{}),
	}
}

func (s *fakeValkeyServer) dial(ctx context.Context, _ string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
	clientConn, serverConn := net.Pipe()
	fc := newFakeConn(serverConn)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = clientConn.Close()
		fc.close()
		return nil, errors.New("server closed")
	}
	s.conns[fc] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()

	go s.serveConn(fc)
	return clientConn, nil
}

func (s *fakeValkeyServer) close() {
	s.mu.Lock()
	s.closed = true
	conns := make([]*fakeConn, 0, len(s.conns))
	for fc := range s.conns {
		conns = append(conns, fc)
	}
	clear(s.conns)
	s.mu.Unlock()

	for _, fc := range conns {
		fc.close()
	}
	s.wg.Wait()
}

func (s *fakeValkeyServer) notifyList() {
	close(s.listNotify)
	s.listNotify = make(chan struct{})
}

func (s *fakeValkeyServer) serveConn(fc *fakeConn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, fc)
		s.mu.Unlock()
		fc.close()
		s.wg.Done()
	}()

	r := bufio.NewReader(fc.conn)
	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		resp := s.handleCommand(fc, args)
		for _, frame := range resp {
			fc.send(frame)
		}
	}
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if len(line) == 0 || line[0] != '*' {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("invalid RESP array len: %q", line)
	}
	args := make([]string, n)
	for i := range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("invalid RESP bulk header: %q", hdr)
		}
		size, err := strconv.Atoi(hdr[1:])
		if err != nil || size < 0 {
			return nil, fmt.Errorf("invalid RESP bulk size: %q", hdr)
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:size])
	}
	return args, nil
}

func respSimple(s string) []byte { return []byte("+" + s + "\r\n") }
func respErr(s string) []byte    { return []byte("-" + s + "\r\n") }
func respInt(n int64) []byte     { return []byte(fmt.Sprintf(":%d\r\n", n)) }
func respNil() []byte            { return []byte("$-1\r\n") }
func respBulk(b []byte) []byte {
	hdr := fmt.Sprintf("$%d\r\n", len(b))
	out := make([]byte, len(hdr)+len(b)+2)
	copy(out, hdr)
	copy(out[len(hdr):], b)
	out[len(out)-2] = '\r'
	out[len(out)-1] = '\n'
	return out
}
func respArray(items [][]byte) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(items))
	for _, it := range items {
		b.Write(it)
	}
	return []byte(b.String())
}

func (s *fakeValkeyServer) handleCommand(fc *fakeConn, args []string) [][]byte {
	cmd := strings.ToUpper(args[0])
	switch cmd {
	case "HELLO":
		return [][]byte{respErr("ERR unknown command 'HELLO'")}
	case "CLIENT", "SELECT":
		return [][]byte{respSimple("OK")}
	case "PING":
		s.mu.Lock()
		if s.pingFailures > 0 {
			s.pingFailures--
			s.mu.Unlock()
			return [][]byte{respErr("ERR temporary")}
		}
		s.mu.Unlock()
		if len(args) > 1 {
			return [][]byte{respBulk([]byte(args[1]))}
		}
		return [][]byte{respSimple("PONG")}
	case "GET":
		if len(args) < 2 {
			return [][]byte{respErr("ERR wrong number of arguments")}
		}
		s.mu.Lock()
		v, ok := s.kv[args[1]]
		s.mu.Unlock()
		if !ok {
			return [][]byte{respNil()}
		}
		return [][]byte{respBulk(v)}
	case "SET":
		if len(args) < 3 {
			return [][]byte{respErr("ERR wrong number of arguments")}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.lastSetArgs = slices.Clone(args[1:])
		nx := false
		for i := 3; i < len(args); i++ {
			switch strings.ToUpper(args[i]) {
			case "NX":
				nx = true
			case "EX", "PX", "EXAT", "PXAT":
				i++
			}
		}
		if nx {
			if _, exists := s.kv[args[1]]; exists {
				return [][]byte{respNil()}
			}
		}
		s.kv[args[1]] = []byte(args[2])
		return [][]byte{respSimple("OK")}
	case "MGET":
		s.mu.Lock()
		items := make([][]byte, 0, len(args)-1)
		for _, k := range args[1:] {
			if v, ok := s.kv[k]; ok {
				items = append(items, respBulk(v))
			} else {
				items = append(items, respNil())
			}
		}
		s.mu.Unlock()
		return [][]byte{respArray(items)}
	case "DEL":
		s.mu.Lock()
		var n int64
		for _, k := range args[1:] {
			if _, ok := s.kv[k]; ok {
				delete(s.kv, k)
				n++
			}
			if _, ok := s.hashes[k]; ok {
				delete(s.hashes, k)
				n++
			}
			if _, ok := s.lists[k]; ok {
				delete(s.lists, k)
				n++
			}
		}
		s.mu.Unlock()
		return [][]byte{respInt(n)}
	case "RENAME":
		s.mu.Lock()
		defer s.mu.Unlock()
		v, ok := s.kv[args[1]]
		if !ok {
			return [][]byte{respErr("ERR no such key")}
		}
		delete(s.kv, args[1])
		s.kv[args[2]] = v
		return [][]byte{respSimple("OK")}
	case "EXISTS":
		s.mu.Lock()
		var n int64
		for _, k := range args[1:] {
			if _, ok := s.kv[k]; ok {
				n++
			}
		}
		s.mu.Unlock()
		return [][]byte{respInt(n)}
	case "SCAN":
		s.mu.Lock()
		defer s.mu.Unlock()
		s.lastScanArgs = slices.Clone(args[1:])
		cursor, _ := strconv.Atoi(args[1])
		match := "*"
		count := 0
		for i := 2; i < len(args); i++ {
			switch strings.ToUpper(args[i]) {
			case "MATCH":
				if i+1 < len(args) {
					match = args[i+1]
					i++
				}
			case "COUNT":
				if i+1 < len(args) {
					count, _ = strconv.Atoi(args[i+1])
					i++
				}
			}
		}
		all := make([]string, 0, len(s.kv))
		for k := range s.kv {
			if matched, _ := path.Match(match, k); matched {
				all = append(all, k)
			}
		}
		sort.Strings(all)
		if cursor >= len(all) {
			return [][]byte{respArray([][]byte{respBulk([]byte("0")), respArray(nil)})}
		}
		end := len(all)
		nextCursor := 0
		if count > 0 && cursor+count < len(all) {
			end = cursor + count
			nextCursor = end
		}
		page := make([][]byte, 0, end-cursor)
		for _, k := range all[cursor:end] {
			page = append(page, respBulk([]byte(k)))
		}
		return [][]byte{respArray([][]byte{respBulk([]byte(strconv.Itoa(nextCursor))), respArray(page)})}
	case "HSET":
		s.mu.Lock()
		h := s.hashes[args[1]]
		if h == nil {
			h = make(map[string][]byte)
			s.hashes[args[1]] = h
		}
		var added int64
		for i := 2; i+1 < len(args); i += 2 {
			if _, ok := h[args[i]]; !ok {
				added++
			}
			h[args[i]] = []byte(args[i+1])
		}
		s.mu.Unlock()
		return [][]byte{respInt(added)}
	case "HSETNX":
		s.mu.Lock()
		h := s.hashes[args[1]]
		if h == nil {
			h = make(map[string][]byte)
			s.hashes[args[1]] = h
		}
		if _, ok := h[args[2]]; ok {
			s.mu.Unlock()
			return [][]byte{respInt(0)}
		}
		h[args[2]] = []byte(args[3])
		s.mu.Unlock()
		return [][]byte{respInt(1)}
	case "HGET":
		s.mu.Lock()
		v, ok := s.hashes[args[1]][args[2]]
		s.mu.Unlock()
		if !ok {
			return [][]byte{respNil()}
		}
		return [][]byte{respBulk(v)}
	case "HDEL":
		s.mu.Lock()
		var n int64
		if h := s.hashes[args[1]]; h != nil {
			for _, f := range args[2:] {
				if _, ok := h[f]; ok {
					delete(h, f)
					n++
				}
			}
		}
		s.mu.Unlock()
		return [][]byte{respInt(n)}
	case "HEXISTS":
		s.mu.Lock()
		_, ok := s.hashes[args[1]][args[2]]
		s.mu.Unlock()
		if ok {
			return [][]byte{respInt(1)}
		}
		return [][]byte{respInt(0)}
	case "HKEYS":
		s.mu.Lock()
		h := s.hashes[args[1]]
		keys := make([]string, 0, len(h))
		for k := range h {
			keys = append(keys, k)
		}
		s.mu.Unlock()
		sort.Strings(keys)
		items := make([][]byte, 0, len(keys))
		for _, k := range keys {
			items = append(items, respBulk([]byte(k)))
		}
		return [][]byte{respArray(items)}
	case "HGETALL":
		s.mu.Lock()
		h := s.hashes[args[1]]
		keys := make([]string, 0, len(h))
		for k := range h {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		items := make([][]byte, 0, len(keys)*2)
		for _, k := range keys {
			items = append(items, respBulk([]byte(k)), respBulk(h[k]))
		}
		s.mu.Unlock()
		return [][]byte{respArray(items)}
	case "RPUSH":
		s.mu.Lock()
		lst := s.lists[args[1]]
		for _, v := range args[2:] {
			lst = append(lst, []byte(v))
		}
		s.lists[args[1]] = lst
		n := int64(len(lst))
		s.notifyList()
		s.mu.Unlock()
		return [][]byte{respInt(n)}
	case "LPUSH":
		s.mu.Lock()
		lst := s.lists[args[1]]
		for _, v := range args[2:] {
			lst = append([][]byte{[]byte(v)}, lst...)
		}
		s.lists[args[1]] = lst
		n := int64(len(lst))
		s.notifyList()
		s.mu.Unlock()
		return [][]byte{respInt(n)}
	case "RPOP":
		s.mu.Lock()
		lst := s.lists[args[1]]
		if len(lst) == 0 {
			s.mu.Unlock()
			return [][]byte{respNil()}
		}
		v := lst[len(lst)-1]
		s.lists[args[1]] = lst[:len(lst)-1]
		s.mu.Unlock()
		return [][]byte{respBulk(v)}
	case "LPOP":
		s.mu.Lock()
		lst := s.lists[args[1]]
		if len(lst) == 0 {
			s.mu.Unlock()
			return [][]byte{respNil()}
		}
		v := lst[0]
		s.lists[args[1]] = lst[1:]
		s.mu.Unlock()
		return [][]byte{respBulk(v)}
	case "BRPOP", "BLPOP":
		return s.handleBlockingPop(fc, cmd == "BLPOP", args[1:])
	case "LRANGE":
		start, _ := strconv.Atoi(args[2])
		stop, _ := strconv.Atoi(args[3])
		s.mu.Lock()
		lst := s.lists[args[1]]
		if start < 0 {
			start = max(0, len(lst)+start)
		}
		if stop < 0 {
			stop = len(lst) + stop
		}
		if stop >= len(lst) {
			stop = len(lst) - 1
		}
		var items [][]byte
		if start <= stop && start < len(lst) {
			items = make([][]byte, 0, stop-start+1)
			for _, v := range lst[start : stop+1] {
				items = append(items, respBulk(v))
			}
		}
		s.mu.Unlock()
		return [][]byte{respArray(items)}
	case "LLEN":
		s.mu.Lock()
		n := int64(len(s.lists[args[1]]))
		s.mu.Unlock()
		return [][]byte{respInt(n)}
	case "SUBSCRIBE":
		var out [][]byte
		fc.mu.Lock()
		for _, ch := range args[1:] {
			fc.subs[ch] = struct{}{}
			count := int64(len(fc.subs) + len(fc.psubs))
			out = append(out, respArray([][]byte{respBulk([]byte("subscribe")), respBulk([]byte(ch)), respInt(count)}))
		}
		fc.mu.Unlock()
		return out
	case "PSUBSCRIBE":
		var out [][]byte
		fc.mu.Lock()
		for _, pat := range args[1:] {
			fc.psubs[pat] = struct{}{}
			count := int64(len(fc.subs) + len(fc.psubs))
			out = append(out, respArray([][]byte{respBulk([]byte("psubscribe")), respBulk([]byte(pat)), respInt(count)}))
		}
		fc.mu.Unlock()
		return out
	case "UNSUBSCRIBE":
		var out [][]byte
		fc.mu.Lock()
		for _, ch := range args[1:] {
			delete(fc.subs, ch)
			count := int64(len(fc.subs) + len(fc.psubs))
			out = append(out, respArray([][]byte{respBulk([]byte("unsubscribe")), respBulk([]byte(ch)), respInt(count)}))
		}
		fc.mu.Unlock()
		return out
	case "PUNSUBSCRIBE":
		var out [][]byte
		fc.mu.Lock()
		for _, pat := range args[1:] {
			delete(fc.psubs, pat)
			count := int64(len(fc.subs) + len(fc.psubs))
			out = append(out, respArray([][]byte{respBulk([]byte("punsubscribe")), respBulk([]byte(pat)), respInt(count)}))
		}
		fc.mu.Unlock()
		return out
	case "PUBLISH":
		ch := args[1]
		payload := []byte(args[2])
		s.mu.Lock()
		conns := make([]*fakeConn, 0, len(s.conns))
		for c := range s.conns {
			conns = append(conns, c)
		}
		s.mu.Unlock()
		var delivered int64
		for _, c := range conns {
			c.mu.Lock()
			_, exact := c.subs[ch]
			var matchedPat string
			for pat := range c.psubs {
				if ok, _ := path.Match(pat, ch); ok {
					matchedPat = pat
					break
				}
			}
			c.mu.Unlock()
			if exact {
				c.send(respArray([][]byte{respBulk([]byte("message")), respBulk([]byte(ch)), respBulk(payload)}))
				delivered++
			}
			if matchedPat != "" {
				c.send(respArray([][]byte{respBulk([]byte("pmessage")), respBulk([]byte(matchedPat)), respBulk([]byte(ch)), respBulk(payload)}))
				delivered++
			}
		}
		return [][]byte{respInt(delivered)}
	default:
		return [][]byte{respErr("ERR unknown command '" + cmd + "'")}
	}
}

func (s *fakeValkeyServer) handleBlockingPop(fc *fakeConn, fromLeft bool, args []string) [][]byte {
	keys := args[:len(args)-1]
	timeoutSec, _ := strconv.ParseFloat(args[len(args)-1], 64)

	s.mu.Lock()
	s.lastPopArgs = slices.Clone(args)
	pop := func() (string, []byte, bool) {
		for _, k := range keys {
			lst := s.lists[k]
			if len(lst) == 0 {
				continue
			}
			var v []byte
			if fromLeft {
				v = lst[0]
				s.lists[k] = lst[1:]
			} else {
				v = lst[len(lst)-1]
				s.lists[k] = lst[:len(lst)-1]
			}
			return k, v, true
		}
		return "", nil, false
	}
	if k, v, ok := pop(); ok {
		s.mu.Unlock()
		return [][]byte{respArray([][]byte{respBulk([]byte(k)), respBulk(v)})}
	}
	notify := s.listNotify
	s.mu.Unlock()

	if timeoutSec <= 0 {
		timeoutSec = 5
	}
	timer := time.NewTimer(time.Duration(timeoutSec * float64(time.Second)))
	defer timer.Stop()

	for {
		select {
		case <-fc.done:
			return nil
		case <-timer.C:
			return [][]byte{[]byte("*-1\r\n")}
		case <-notify:
			s.mu.Lock()
			if k, v, ok := pop(); ok {
				s.mu.Unlock()
				return [][]byte{respArray([][]byte{respBulk([]byte(k)), respBulk(v)})}
			}
			notify = s.listNotify
			s.mu.Unlock()
		}
	}
}

func newTestAdapter(t *testing.T) (*ValkeyAdapter, *fakeValkeyServer) {
	t.Helper()
	srv := newFakeValkeyServer()
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress:       []string{"mock:6379"},
		AlwaysRESP2:       true,
		DisableCache:      true,
		ForceSingleClient: true,
		DialCtxFn:         srv.dial,
	})
	require.NoError(t, err)

	adapter := &ValkeyAdapter{
		rc:   client,
		subs: make(map[string]subscriber),
		uri:  "valkey://mock:6379",
	}
	t.Cleanup(func() {
		_ = adapter.Close()
		srv.close()
	})
	return adapter, srv
}

// endregion

// region Unit Tests ---------------------------------------------------------------------------------------------------

func TestSanitizeURLErrorRedactsCredentials(t *testing.T) {
	_, err := url.Parse("valkey://admin:supersecret@localhost:badport")
	require.Error(t, err)
	sanitized := sanitizeURLError(err)
	require.Error(t, sanitized)
	assert.NotContains(t, sanitized.Error(), "supersecret")
	assert.NotContains(t, sanitized.Error(), "admin")

	_, err = NewValkeyDataCache("valkey://admin:supersecret@localhost:badport")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "supersecret")

	_, err = NewValkeyMessageBus("valkey://admin:supersecret@localhost:badport")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "supersecret")
}

func TestPingRetriesAndCancellation(t *testing.T) {
	adapter, srv := newTestAdapter(t)
	ctx := context.Background()

	// Success after transient failures (ensures fresh command built each retry).
	srv.mu.Lock()
	srv.pingFailures = 2
	srv.mu.Unlock()
	require.NoError(t, adapter.Ping(ctx, 3, 0))

	// Exhaust retries and wrap underlying error.
	srv.mu.Lock()
	srv.pingFailures = 5
	srv.mu.Unlock()
	err := adapter.Ping(ctx, 2, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no connection")
	assert.Contains(t, err.Error(), "temporary")

	// Cancel during retry interval.
	srv.mu.Lock()
	srv.pingFailures = 5
	srv.mu.Unlock()
	cancelCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	err = adapter.Ping(cancelCtx, 3, 5)
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	// Nil client guard.
	var empty ValkeyAdapter
	assert.ErrorIs(t, empty.Ping(ctx, 1, 0), errClientNotInitialized)
}

func TestDataCacheKeyOperations(t *testing.T) {
	adapter, srv := newTestAdapter(t)
	ctx := context.Background()

	// SetRaw / GetRaw with sub-second expiration.
	require.NoError(t, adapter.SetRaw(ctx, "k1", []byte("val1"), 500*time.Millisecond))
	srv.mu.Lock()
	assert.Equal(t, []string{"k1", "val1", "PX", "500"}, srv.lastSetArgs)
	srv.mu.Unlock()

	raw, err := adapter.GetRaw(ctx, "k1")
	require.NoError(t, err)
	assert.Equal(t, []byte("val1"), raw)

	// Set / Get entity.
	e1 := &testEntity{BaseEntity: entity.BaseEntity{Id: "1"}, Name: "Alpha"}
	e2 := &testEntity{BaseEntity: entity.BaseEntity{Id: "2"}, Name: "Beta"}
	require.NoError(t, adapter.Set(ctx, "e:1", e1))
	got, err := adapter.Get(ctx, newTestEntity, "e:1")
	require.NoError(t, err)
	assert.Equal(t, "Alpha", got.NAME())

	// SetRawNX returns (true, nil) on new key and (false, nil) on existing key.
	ok, err := adapter.SetRawNX(ctx, "nx:1", []byte("first"), 2*time.Second)
	require.NoError(t, err)
	assert.True(t, ok)
	srv.mu.Lock()
	assert.Contains(t, srv.lastSetArgs, "NX")
	assert.Contains(t, srv.lastSetArgs, "PX")
	srv.mu.Unlock()

	ok, err = adapter.SetRawNX(ctx, "nx:1", []byte("second"))
	require.NoError(t, err)
	assert.False(t, ok)
	raw, err = adapter.GetRaw(ctx, "nx:1")
	require.NoError(t, err)
	assert.Equal(t, []byte("first"), raw)

	// Add / AddRaw preserve expiration and NX semantics.
	ok, err = adapter.Add(ctx, "add:1", e2, 3*time.Second)
	require.NoError(t, err)
	assert.True(t, ok)
	srv.mu.Lock()
	assert.Contains(t, srv.lastSetArgs, "NX")
	assert.Contains(t, srv.lastSetArgs, "PX")
	assert.Contains(t, srv.lastSetArgs, "3000")
	srv.mu.Unlock()

	ok, err = adapter.Add(ctx, "add:1", e1, 3*time.Second)
	require.NoError(t, err)
	assert.False(t, ok)

	// GetKeys & GetRawKeys skip missing keys and keep actual key names.
	require.NoError(t, adapter.Set(ctx, "e:2", e2))
	entities, err := adapter.GetKeys(ctx, newTestEntity, "e:1", "missing", "e:2")
	require.NoError(t, err)
	require.Len(t, entities, 2)
	assert.Equal(t, "Alpha", entities[0].NAME())
	assert.Equal(t, "Beta", entities[1].NAME())

	emptyEnts, err := adapter.GetKeys(ctx, newTestEntity)
	require.NoError(t, err)
	assert.Empty(t, emptyEnts)

	tuples, err := adapter.GetRawKeys(ctx, "k1", "missing", "nx:1")
	require.NoError(t, err)
	require.Len(t, tuples, 2)
	assert.Equal(t, "k1", tuples[0].Key)
	assert.Equal(t, []byte("val1"), tuples[0].Value)
	assert.Equal(t, "nx:1", tuples[1].Key)
	assert.Equal(t, []byte("first"), tuples[1].Value)

	emptyTuples, err := adapter.GetRawKeys(ctx)
	require.NoError(t, err)
	assert.Empty(t, emptyTuples)

	// Exists, Rename, Del (including empty Del).
	exists, err := adapter.Exists(ctx, "k1")
	require.NoError(t, err)
	assert.True(t, exists)

	require.NoError(t, adapter.Rename(ctx, "k1", "k1-renamed"))
	exists, err = adapter.Exists(ctx, "k1-renamed")
	require.NoError(t, err)
	assert.True(t, exists)

	require.NoError(t, adapter.Del(ctx))
	require.NoError(t, adapter.Del(ctx, "k1-renamed"))
	exists, err = adapter.Exists(ctx, "k1-renamed")
	require.NoError(t, err)
	assert.False(t, exists)

	// Scan defaults match to "*" and omits COUNT when count <= 0.
	keys, cursor, err := adapter.Scan(ctx, 0, "", 0)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), cursor)
	assert.NotEmpty(t, keys)
	srv.mu.Lock()
	assert.Contains(t, srv.lastScanArgs, "*")
	assert.NotContains(t, srv.lastScanArgs, "COUNT")
	srv.mu.Unlock()

	keys, cursor, err = adapter.Scan(ctx, 0, "e:*", 1)
	require.NoError(t, err)
	assert.Len(t, keys, 1)
	assert.NotEqual(t, uint64(0), cursor)
}

func TestDataCacheHashOperations(t *testing.T) {
	adapter, _ := newTestAdapter(t)
	ctx := context.Background()

	e1 := &testEntity{BaseEntity: entity.BaseEntity{Id: "1"}, Name: "One"}
	e2 := &testEntity{BaseEntity: entity.BaseEntity{Id: "2"}, Name: "Two"}

	require.NoError(t, adapter.HSet(ctx, "h", "f1", e1))
	require.NoError(t, adapter.HSetRaw(ctx, "h", "raw", []byte("abc")))

	ok, err := adapter.HSetNX(ctx, "h", "f1", e2)
	require.NoError(t, err)
	assert.False(t, ok)

	ok, err = adapter.HAdd(ctx, "h", "f2", e2)
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = adapter.HAddRaw(ctx, "h", "raw", []byte("xyz"))
	require.NoError(t, err)
	assert.False(t, ok)

	exists, err := adapter.HExists(ctx, "h", "f1")
	require.NoError(t, err)
	assert.True(t, exists)

	got, err := adapter.HGet(ctx, newTestEntity, "h", "f1")
	require.NoError(t, err)
	assert.Equal(t, "One", got.NAME())

	raw, err := adapter.HGetRaw(ctx, "h", "raw")
	require.NoError(t, err)
	assert.Equal(t, []byte("abc"), raw)

	fields, err := adapter.HKeys(ctx, "h")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"f1", "f2", "raw"}, fields)

	allRaw, err := adapter.HGetRawAll(ctx, "h")
	require.NoError(t, err)
	assert.Len(t, allRaw, 3)

	require.NoError(t, adapter.HDel(ctx, "h"))
	require.NoError(t, adapter.HDel(ctx, "h", "raw"))

	allEnt, err := adapter.HGetAll(ctx, newTestEntity, "h")
	require.NoError(t, err)
	assert.Len(t, allEnt, 2)
	assert.Equal(t, "One", allEnt["f1"].NAME())
	assert.Equal(t, "Two", allEnt["f2"].NAME())
}

func TestDataCacheListOperations(t *testing.T) {
	adapter, srv := newTestAdapter(t)
	ctx := context.Background()

	e1 := &testEntity{BaseEntity: entity.BaseEntity{Id: "1"}, Name: "First"}
	e2 := &testEntity{BaseEntity: entity.BaseEntity{Id: "2"}, Name: "Second"}

	// Empty push is a no-op.
	require.NoError(t, adapter.RPush(ctx, "list"))
	require.NoError(t, adapter.LPush(ctx, "list"))

	// Marshal error is returned instead of silently dropped.
	err := adapter.RPush(ctx, "list", &failingMarshalEntity{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "marshal boom")

	err = adapter.LPush(ctx, "list", &failingMarshalEntity{})
	require.Error(t, err)

	require.NoError(t, adapter.RPush(ctx, "list", e1, e2))
	assert.Equal(t, int64(2), adapter.LLen(ctx, "list"))

	rng, err := adapter.LRange(ctx, newTestEntity, "list", 0, -1)
	require.NoError(t, err)
	require.Len(t, rng, 2)
	assert.Equal(t, "First", rng[0].NAME())
	assert.Equal(t, "Second", rng[1].NAME())

	popped, err := adapter.LPop(ctx, newTestEntity, "list")
	require.NoError(t, err)
	assert.Equal(t, "First", popped.NAME())

	popped, err = adapter.RPop(ctx, newTestEntity, "list")
	require.NoError(t, err)
	assert.Equal(t, "Second", popped.NAME())

	// Blocking pops decode [key, value] and send timeout in seconds.
	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = adapter.RPush(ctx, "bq", e1)
	}()
	key, ent, err := adapter.BRPop(ctx, newTestEntity, 2*time.Second, "bq")
	require.NoError(t, err)
	assert.Equal(t, "bq", key)
	assert.Equal(t, "First", ent.NAME())
	srv.mu.Lock()
	assert.Equal(t, []string{"bq", "2"}, srv.lastPopArgs)
	srv.mu.Unlock()

	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = adapter.LPush(ctx, "blq", e2)
	}()
	key, ent, err = adapter.BLPop(ctx, newTestEntity, 2*time.Second, "blq")
	require.NoError(t, err)
	assert.Equal(t, "blq", key)
	assert.Equal(t, "Second", ent.NAME())
	srv.mu.Lock()
	assert.Equal(t, []string{"blq", "2"}, srv.lastPopArgs)
	srv.mu.Unlock()
}

func TestMessageBusQueueAndPublish(t *testing.T) {
	adapter, srv := newTestAdapter(t)
	ctx := context.Background()

	// Marshal error on Push/Publish fails cleanly without building pooled commands.
	require.Error(t, adapter.Push(ctx, makeTestMessage("q", "ok"), &failingMarshalMessage{}))
	require.Error(t, adapter.Publish(ctx, makeTestMessage("t", "ok"), &failingMarshalMessage{}))

	// Push and non-blocking Pop across multiple queues.
	require.NoError(t, adapter.Push(ctx, makeTestMessage("q2", "m1"), nil, makeTestMessage("q2", "m2")))
	msg, err := adapter.Pop(ctx, newTestMessage, 0, "q1", "q2")
	require.NoError(t, err)
	assert.Equal(t, "m1", msg.Payload())

	// Blocking Pop sends timeout in seconds and decodes [key, value].
	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = adapter.Push(ctx, makeTestMessage("q3", "delayed"))
	}()
	msg, err = adapter.Pop(ctx, newTestMessage, 2*time.Second, "q3")
	require.NoError(t, err)
	assert.Equal(t, "delayed", msg.Payload())
	srv.mu.Lock()
	assert.Equal(t, []string{"q3", "2"}, srv.lastPopArgs)
	srv.mu.Unlock()

	// Pop on empty queues returns valkey.Nil.
	_, err = adapter.Pop(ctx, newTestMessage, 0, "empty-q")
	assert.True(t, valkey.IsValkeyNil(err))
}

func TestMessageBusPubSubLifecycle(t *testing.T) {
	adapter, _ := newTestAdapter(t)
	ctx := context.Background()

	// Unsubscribe unknown ID returns false.
	assert.False(t, adapter.Unsubscribe(ctx, "does-not-exist"))

	// Exact channel subscription with self-unsubscribe inside callback (must not deadlock).
	received := make(chan string, 2)
	var subID string
	var err error
	subID, err = adapter.Subscribe(ctx, "sub1", newTestMessage, func(m messaging.IMessage) bool {
		received <- m.Payload().(string)
		adapter.Unsubscribe(context.Background(), subID)
		return true
	}, "news")
	require.NoError(t, err)
	require.NotEmpty(t, subID)

	require.NoError(t, adapter.Publish(ctx, makeTestMessage("news", "hello")))
	select {
	case got := <-received:
		assert.Equal(t, "hello", got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message")
	}

	// Pattern subscription and context cancellation.
	patCtx, cancelPat := context.WithCancel(ctx)
	patCh := make(chan string, 2)
	patID, err := adapter.Subscribe(patCtx, "pat1", newTestMessage, func(m messaging.IMessage) bool {
		patCh <- m.Payload().(string)
		return true
	}, "events.*")
	require.NoError(t, err)
	require.NotEmpty(t, patID)

	require.NoError(t, adapter.Publish(ctx,
		makeTestMessage("events.a", "p1"),
		makeTestMessage("events.b", "p2"),
	))
	var gotPat []string
	for range 2 {
		select {
		case v := <-patCh:
			gotPat = append(gotPat, v)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for pattern message")
		}
	}
	assert.ElementsMatch(t, []string{"p1", "p2"}, gotPat)
	cancelPat()
}

func TestMessageBusProducerAndConsumer(t *testing.T) {
	adapter, _ := newTestAdapter(t)
	ctx := context.Background()

	prod, err := adapter.CreateProducer(ctx, "default-topic")
	require.NoError(t, err)
	defer func() { _ = prod.Close() }()

	cons, err := adapter.CreateConsumer(ctx, "c1", newTestMessage, "default-topic")
	require.NoError(t, err)

	// Read timeout when no message arrives.
	_, err = cons.Read(ctx, 50*time.Millisecond)
	assert.ErrorIs(t, err, errReadTimeout)

	// Publish with empty topic falls back to producer topic.
	require.NoError(t, prod.Publish(ctx, makeTestMessage("", "fallback")))
	msg, err := cons.Read(ctx, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, "fallback", msg.Payload())

	// Context cancellation unblocks Read.
	cancelCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		_, rErr := cons.Read(cancelCtx, 0)
		errCh <- rErr
	}()
	time.Sleep(25 * time.Millisecond)
	cancel()
	assert.ErrorIs(t, <-errCh, context.Canceled)

	// Close unblocks Read and is idempotent.
	errCh2 := make(chan error, 1)
	go func() {
		_, rErr := cons.Read(ctx, 0)
		errCh2 <- rErr
	}()
	time.Sleep(25 * time.Millisecond)
	require.NoError(t, cons.Close())
	require.NoError(t, cons.Close())
	assert.ErrorIs(t, <-errCh2, errConsumerClosed)
}

func TestAdapterGuardsAndCloneURI(t *testing.T) {
	ctx := context.Background()
	var empty ValkeyAdapter

	_, err := empty.Get(ctx, newTestEntity, "k")
	assert.ErrorIs(t, err, errClientNotInitialized)
	_, err = empty.GetRaw(ctx, "k")
	assert.ErrorIs(t, err, errClientNotInitialized)
	assert.ErrorIs(t, empty.SetRaw(ctx, "k", []byte("v")), errClientNotInitialized)
	assert.ErrorIs(t, empty.Del(ctx, "k"), errClientNotInitialized)
	assert.Equal(t, int64(0), empty.LLen(ctx, "l"))
	assert.ErrorIs(t, empty.Publish(ctx, makeTestMessage("t", "v")), errClientNotInitialized)
	assert.ErrorIs(t, empty.Push(ctx, makeTestMessage("t", "v")), errClientNotInitialized)
	_, err = empty.CreateProducer(ctx, "t")
	assert.ErrorIs(t, err, errClientNotInitialized)
	_, err = empty.CreateConsumer(ctx, "s", newTestMessage, "t")
	assert.ErrorIs(t, err, errClientNotInitialized)

	adapter, _ := newTestAdapter(t)
	_, err = adapter.Get(ctx, nil, "k")
	assert.ErrorIs(t, err, errNilFactory)
	_, err = adapter.GetKeys(ctx, nil, "k")
	assert.ErrorIs(t, err, errNilFactory)
	_, _, err = adapter.BRPop(ctx, newTestEntity, time.Second)
	assert.ErrorIs(t, err, errNoKeys)
	_, _, err = adapter.BLPop(ctx, newTestEntity, time.Second)
	assert.ErrorIs(t, err, errNoKeys)
	_, err = adapter.Subscribe(ctx, "s", nil, func(messaging.IMessage) bool { return true }, "t")
	assert.ErrorIs(t, err, errNilFactory)
	_, err = adapter.Subscribe(ctx, "s", newTestMessage, nil, "t")
	assert.ErrorIs(t, err, errNilCallback)
	_, err = adapter.Subscribe(ctx, "s", newTestMessage, func(messaging.IMessage) bool { return true })
	assert.ErrorIs(t, err, errNoTopics)

	// Verify URI is preserved on NewValkeyDataCache and NewValkeyMessageBus (even if dial fails lazily or succeeds).
	// valkey.NewClient dials synchronously, so test CloneDataCache/CloneMessageBus error propagation with bad URI.
	bad := &ValkeyAdapter{uri: "valkey://user:secret@localhost:badport"}
	_, err = bad.CloneDataCache()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secret")
	_, err = bad.CloneMessageBus()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secret")
}

func TestLockerImplTTLAndConcurrentRelease(t *testing.T) {
	ctx := context.Background()

	// Active TTL.
	lockCtx, cancel := context.WithCancel(ctx)
	l := &LockerImpl{
		key:      "lock:1",
		ctx:      lockCtx,
		ctxFunc:  cancel,
		deadline: time.Now().Add(2 * time.Second),
	}
	assert.Equal(t, "lock:1", l.Key())

	rem, err := l.TTL(ctx)
	require.NoError(t, err)
	assert.Greater(t, rem, time.Duration(0))

	// Cancelled caller ctx.
	cCtx, cCancel := context.WithCancel(ctx)
	cCancel()
	_, err = l.TTL(cCtx)
	assert.ErrorIs(t, err, context.Canceled)

	// Concurrent Release is safe and idempotent.
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, l.Release(ctx))
		}()
	}
	wg.Wait()

	rem, err = l.TTL(ctx)
	require.NoError(t, err)
	assert.Equal(t, time.Duration(0), rem)

	// No TTL configured.
	noTTL := &LockerImpl{key: "lock:2"}
	_, err = noTTL.TTL(ctx)
	require.Error(t, err)

	// Expired deadline.
	expired := &LockerImpl{key: "lock:3", deadline: time.Now().Add(-time.Second)}
	rem, err = expired.TTL(ctx)
	require.NoError(t, err)
	assert.Equal(t, time.Duration(0), rem)

	// Refresh returns clear unsupported error.
	assert.Error(t, l.Refresh(ctx, time.Second))
}

// endregion
