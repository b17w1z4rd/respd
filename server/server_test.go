package server

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/b17w1z4rd/respd/resp"
)

type testClient struct {
	t    *testing.T
	conn net.Conn
	r    *resp.Reader
}

func start(t *testing.T, cfg Config) *Server {
	t.Helper()
	cfg.Addr = "127.0.0.1:0"
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	return s
}

func dial(t *testing.T, s *Server) *testClient {
	t.Helper()
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &testClient{t: t, conn: c, r: resp.NewReader(c)}
}

func (c *testClient) send(args ...string) {
	b := make([][]byte, len(args))
	for i, a := range args {
		b[i] = []byte(a)
	}
	if _, err := c.conn.Write(resp.EncodeCommand(b)); err != nil {
		c.t.Fatal(err)
	}
}

func (c *testClient) read() any {
	c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	v, err := c.r.ReadReply()
	if err != nil {
		c.t.Fatal(err)
	}
	return norm(v)
}

func norm(v any) any {
	switch x := v.(type) {
	case []byte:
		if x == nil {
			return nil
		}
		return string(x)
	case []any:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i := range x {
			out[i] = norm(x[i])
		}
		return out
	case error:
		return "ERR:" + x.Error()
	}
	return v
}

func (c *testClient) do(args ...string) any {
	c.send(args...)
	return c.read()
}

func expect(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func TestStringsAndKeys(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	c := dial(t, s)
	expect(t, c.do("PING"), "PONG")
	expect(t, c.do("SET", "k", "v"), "OK")
	expect(t, c.do("GET", "k"), "v")
	expect(t, c.do("SET", "k", "x", "NX"), nil)
	expect(t, c.do("SET", "nope", "x", "XX"), nil)
	expect(t, c.do("APPEND", "k", "123"), int64(4))
	expect(t, c.do("INCR", "ctr"), int64(1))
	expect(t, c.do("INCRBY", "ctr", "41"), int64(42))
	expect(t, c.do("DECRBY", "ctr", "2"), int64(40))
	expect(t, c.do("INCR", "k"), "ERR:ERR value is not an integer or out of range")
	expect(t, c.do("MSET", "a", "1", "b", "2"), "OK")
	expect(t, c.do("MGET", "a", "missing", "b"), []any{"1", nil, "2"})
	expect(t, c.do("KEYS", "?"), []any{"a", "b", "k"})
	expect(t, c.do("DEL", "a", "b", "missing"), int64(2))
	expect(t, c.do("TYPE", "k"), "string")
	expect(t, c.do("NOSUCHCMD"), "ERR:ERR unknown command 'NOSUCHCMD'")
	expect(t, c.do("GET"), "ERR:ERR wrong number of arguments for 'get' command")
}

func TestTypedCollections(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	c := dial(t, s)
	expect(t, c.do("RPUSH", "l", "a", "b", "c"), int64(3))
	expect(t, c.do("LPUSH", "l", "z"), int64(4))
	expect(t, c.do("LRANGE", "l", "0", "-1"), []any{"z", "a", "b", "c"})
	expect(t, c.do("LRANGE", "l", "-2", "100"), []any{"b", "c"})
	expect(t, c.do("RPOP", "l"), "c")
	expect(t, c.do("HSET", "h", "f1", "v1", "f2", "v2"), int64(2))
	expect(t, c.do("HGET", "h", "f2"), "v2")
	expect(t, c.do("HGETALL", "h"), []any{"f1", "v1", "f2", "v2"})
	expect(t, c.do("SADD", "s", "x", "y", "x"), int64(2))
	expect(t, c.do("SISMEMBER", "s", "y"), int64(1))
	expect(t, c.do("SMEMBERS", "s"), []any{"x", "y"})
	expect(t, c.do("GET", "l"), "ERR:WRONGTYPE Operation against a key holding the wrong kind of value")
	expect(t, c.do("LPOP", "h"), "ERR:WRONGTYPE Operation against a key holding the wrong kind of value")
}

func TestExpiry(t *testing.T) {
	s := start(t, Config{ExpireEvery: 10 * time.Millisecond})
	defer s.Close()
	c := dial(t, s)
	expect(t, c.do("SET", "tmp", "1", "PX", "100"), "OK")
	if ttl := c.do("PTTL", "tmp").(int64); ttl <= 0 || ttl > 100 {
		t.Fatalf("pttl = %d", ttl)
	}
	expect(t, c.do("TTL", "nokey"), int64(-2))
	expect(t, c.do("SET", "forever", "1"), "OK")
	expect(t, c.do("TTL", "forever"), int64(-1))
	expect(t, c.do("EXPIRE", "forever", "100"), int64(1))
	expect(t, c.do("PERSIST", "forever"), int64(1))
	expect(t, c.do("TTL", "forever"), int64(-1))
	// Active expiry: create many volatile keys and never touch them again.
	for i := 0; i < 200; i++ {
		c.do("SET", fmt.Sprintf("v%d", i), "x", "PX", "50")
	}
	time.Sleep(400 * time.Millisecond)
	s.mu.Lock()
	remaining := s.db.Len()
	s.mu.Unlock()
	if remaining != 1 { // only "forever" should be left, reaped without access
		t.Fatalf("active expiry left %d keys", remaining)
	}
	expect(t, c.do("GET", "tmp"), nil)
}

func TestPipelining(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	c := dial(t, s)
	w := bufio.NewWriter(c.conn)
	for i := 0; i < 1000; i++ {
		w.Write(resp.EncodeCommand([][]byte{[]byte("INCR"), []byte("p")}))
	}
	w.Flush()
	var last any
	for i := 0; i < 1000; i++ {
		last = c.read()
	}
	expect(t, last, int64(1000))
}

func TestInlineCommands(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	c := dial(t, s)
	c.conn.Write([]byte("SET greeting \"hello world\"\r\nGET greeting\r\n"))
	expect(t, c.read(), "OK")
	expect(t, c.read(), "hello world")
}

func TestMultiExecAndWatch(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	a, b := dial(t, s), dial(t, s)
	expect(t, a.do("MULTI"), "OK")
	expect(t, a.do("SET", "x", "1"), "QUEUED")
	expect(t, a.do("INCR", "x"), "QUEUED")
	expect(t, a.do("EXEC"), []any{"OK", int64(2)})

	// Optimistic locking: b modifies a watched key, so a's EXEC aborts.
	expect(t, a.do("WATCH", "x"), "OK")
	expect(t, b.do("SET", "x", "changed"), "OK")
	expect(t, a.do("MULTI"), "OK")
	expect(t, a.do("SET", "x", "mine"), "QUEUED")
	expect(t, a.do("EXEC"), nil)
	expect(t, a.do("GET", "x"), "changed")

	// Queue-time errors abort the whole transaction.
	expect(t, a.do("MULTI"), "OK")
	expect(t, a.do("SET", "y", "1"), "QUEUED")
	expect(t, a.do("GET"), "ERR:ERR wrong number of arguments for 'get' command")
	expect(t, a.do("EXEC"), "ERR:EXECABORT Transaction discarded because of previous errors.")
	expect(t, a.do("EXISTS", "y"), int64(0))
}

func TestConcurrentIncrementsAreAtomic(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(t, s)
			for i := 0; i < 250; i++ {
				c.do("INCR", "shared")
			}
		}()
	}
	wg.Wait()
	expect(t, dial(t, s).do("GET", "shared"), "2000")
}

func TestPubSub(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	sub, pub := dial(t, s), dial(t, s)
	expect(t, sub.do("SUBSCRIBE", "news"), []any{"subscribe", "news", int64(1)})
	expect(t, sub.do("GET", "x"), "ERR:ERR only (UN)SUBSCRIBE / PING / QUIT are allowed in this context")
	expect(t, pub.do("PUBLISH", "news", "hello"), int64(1))
	expect(t, sub.read(), []any{"message", "news", "hello"})
	expect(t, sub.do("UNSUBSCRIBE"), []any{"unsubscribe", "news", int64(0)})
	expect(t, pub.do("PUBLISH", "news", "again"), int64(0))
}

func TestAOFPersistenceAndRewrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.aof")
	s := start(t, Config{AOFPath: path, AOFFsync: "always"})
	c := dial(t, s)
	c.do("SET", "a", "1")
	c.do("INCR", "a")
	c.do("RPUSH", "l", "x", "y")
	c.do("HSET", "h", "f", "v")
	c.do("SET", "ttl", "v", "EX", "1000")
	c.do("SET", "gone", "v", "PX", "1")
	for i := 0; i < 100; i++ {
		c.do("SET", "churn", fmt.Sprint(i))
	}
	s.Close()

	s = start(t, Config{AOFPath: path})
	c = dial(t, s)
	expect(t, c.do("GET", "a"), "2")
	expect(t, c.do("LRANGE", "l", "0", "-1"), []any{"x", "y"})
	expect(t, c.do("HGET", "h", "f"), "v")
	expect(t, c.do("GET", "churn"), "99")
	expect(t, c.do("GET", "gone"), nil)
	if ttl := c.do("TTL", "ttl").(int64); ttl < 990 {
		t.Fatalf("TTL not restored as absolute time: %d", ttl)
	}
	before, _ := os.Stat(path)
	expect(t, c.do("BGREWRITEAOF"), "Background append only file rewriting started")
	after, _ := os.Stat(path)
	if after.Size() >= before.Size() {
		t.Fatalf("rewrite did not shrink AOF: %d -> %d", before.Size(), after.Size())
	}
	c.do("SET", "post", "rewrite")
	s.Close()

	// Simulate a crash mid-append: a half-written command at the tail.
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte("*3\r\n$3\r\nSET\r\n$1\r\nz"))
	f.Close()
	s = start(t, Config{AOFPath: path})
	defer s.Close()
	c = dial(t, s)
	expect(t, c.do("GET", "churn"), "99")
	expect(t, c.do("GET", "post"), "rewrite")
	expect(t, c.do("EXISTS", "z"), int64(0))
}

func TestProtocolErrors(t *testing.T) {
	s := start(t, Config{})
	defer s.Close()
	c := dial(t, s)
	c.conn.Write([]byte("*1\r\n$abc\r\n"))
	got := c.read()
	if msg, ok := got.(string); !ok || len(msg) < 4 || msg[:4] != "ERR:" {
		t.Fatalf("expected protocol error, got %#v", got)
	}
	_, err := c.r.ReadReply()
	if err == nil || !errors.Is(err, err) {
		t.Fatal("connection should be closed after a protocol error")
	}
}
