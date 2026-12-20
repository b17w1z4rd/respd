// Package server implements a Redis-compatible TCP server.
package server

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/b17w1z4rd/respd/resp"
	"github.com/b17w1z4rd/respd/store"
)

type Config struct {
	Addr        string
	AOFPath     string // empty disables persistence
	AOFFsync    string // always | everysec | no
	ExpireEvery time.Duration
}

type Server struct {
	cfg Config

	mu       sync.Mutex // guards db, versions, aof writes
	db       *store.Store
	versions map[string]uint64 // per-key modification counters for WATCH
	aof      *aof

	psMu     sync.Mutex
	channels map[string]map[*client]struct{}

	ln        net.Listener
	clients   sync.WaitGroup
	conns     sync.Map
	closing   atomic.Bool
	started   time.Time
	nClients  atomic.Int64
	nCommands atomic.Int64
	nExpired  atomic.Int64
	stop      chan struct{}
}

type client struct {
	conn    net.Conn
	r       *resp.Reader
	wmu     sync.Mutex // publishers write to subscribers from other goroutines
	w       *resp.Writer
	inMulti bool
	dirty   bool // a queued command failed validation → EXECABORT
	queue   [][][]byte
	watched map[string]uint64
	subs    map[string]struct{}
}

func New(cfg Config) (*Server, error) {
	if cfg.ExpireEvery == 0 {
		cfg.ExpireEvery = 100 * time.Millisecond
	}
	s := &Server{
		cfg:      cfg,
		db:       store.New(),
		versions: map[string]uint64{},
		channels: map[string]map[*client]struct{}{},
		started:  time.Now(),
		stop:     make(chan struct{}),
	}
	if cfg.AOFPath != "" {
		a, err := openAOF(cfg.AOFPath, cfg.AOFFsync)
		if err != nil {
			return nil, err
		}
		n, err := a.replay(func(args [][]byte) {
			if spec, ok := commands[strings.ToUpper(string(args[0]))]; ok {
				spec.fn(&ctx{s: s, w: discard, args: args, replay: true})
			}
		})
		if err != nil {
			return nil, err
		}
		log.Printf("respd: loaded %d commands from %s", n, cfg.AOFPath)
		s.aof = a
	}
	return s, nil
}

var discard = resp.NewWriter(io.Discard)

func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	s.ln = ln
	go s.cron()
	return nil
}

func (s *Server) Addr() string { return s.ln.Addr().String() }

// Serve accepts connections until Close is called.
func (s *Server) Serve() error {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			return err
		}
		s.clients.Add(1)
		s.conns.Store(conn, struct{}{})
		go s.handle(conn)
	}
}

func (s *Server) Close() error {
	s.closing.Store(true)
	close(s.stop)
	err := s.ln.Close()
	s.conns.Range(func(k, _ any) bool { k.(net.Conn).Close(); return true })
	s.clients.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.aof != nil {
		s.aof.close()
	}
	return err
}

// cron runs the active expiry cycle and the AOF everysec fsync.
func (s *Server) cron() {
	t := time.NewTicker(s.cfg.ExpireEvery)
	defer t.Stop()
	lastSync := time.Now()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		s.mu.Lock()
		if n := s.db.ActiveExpireCycle(5 * time.Millisecond); n > 0 {
			s.nExpired.Add(int64(n))
		}
		if s.aof != nil && time.Since(lastSync) >= time.Second {
			s.aof.syncIfEverysec()
			lastSync = time.Now()
		}
		s.mu.Unlock()
	}
}

func (s *Server) handle(conn net.Conn) {
	defer s.clients.Done()
	defer s.conns.Delete(conn)
	defer conn.Close()
	s.nClients.Add(1)
	defer s.nClients.Add(-1)
	c := &client{conn: conn, r: resp.NewReader(conn), w: resp.NewWriter(conn)}
	defer s.unsubscribeAll(c)
	for {
		args, err := c.r.ReadCommand()
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				c.wmu.Lock()
				c.w.Error("ERR " + err.Error())
				c.w.Flush()
				c.wmu.Unlock()
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		s.nCommands.Add(1)
		quit := s.dispatch(c, args)
		if c.r.Buffered() == 0 || quit { // batch replies to pipelined requests
			c.wmu.Lock()
			err = c.w.Flush()
			c.wmu.Unlock()
			if err != nil || quit {
				return
			}
		}
	}
}

func (s *Server) dispatch(c *client, args [][]byte) (quit bool) {
	name := strings.ToUpper(string(args[0]))
	c.wmu.Lock()
	defer c.wmu.Unlock()
	w := c.w

	if name == "QUIT" {
		w.Simple("OK")
		return true
	}
	if len(c.subs) > 0 && !map[string]bool{"SUBSCRIBE": true, "UNSUBSCRIBE": true, "PING": true}[name] {
		w.Error("ERR only (UN)SUBSCRIBE / PING / QUIT are allowed in this context")
		return
	}
	switch name {
	case "MULTI":
		if c.inMulti {
			w.Error("ERR MULTI calls can not be nested")
			return
		}
		c.inMulti, c.dirty, c.queue = true, false, nil
		w.Simple("OK")
		return
	case "DISCARD":
		if !c.inMulti {
			w.Error("ERR DISCARD without MULTI")
			return
		}
		c.inMulti, c.queue, c.watched = false, nil, nil
		w.Simple("OK")
		return
	case "EXEC":
		s.exec(c)
		return
	case "WATCH":
		if c.inMulti {
			w.Error("ERR WATCH inside MULTI is not allowed")
			return
		}
		if len(args) < 2 {
			w.Error("ERR wrong number of arguments for 'watch' command")
			return
		}
		s.mu.Lock()
		if c.watched == nil {
			c.watched = map[string]uint64{}
		}
		for _, k := range args[1:] {
			c.watched[string(k)] = s.versions[string(k)]
		}
		s.mu.Unlock()
		w.Simple("OK")
		return
	case "UNWATCH":
		c.watched = nil
		w.Simple("OK")
		return
	case "SUBSCRIBE", "UNSUBSCRIBE", "PUBLISH":
		s.pubsub(c, name, args)
		return
	}

	spec, ok := commands[name]
	if !ok {
		c.dirty = c.dirty || c.inMulti
		w.Error(fmt.Sprintf("ERR unknown command '%s'", args[0]))
		return
	}
	if !spec.arityOK(len(args)) {
		c.dirty = c.dirty || c.inMulti
		w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(name)))
		return
	}
	if c.inMulti {
		c.queue = append(c.queue, args)
		w.Simple("QUEUED")
		return
	}
	s.mu.Lock()
	s.run(spec, w, args)
	s.mu.Unlock()
	return
}

// run executes one command with s.mu held.
func (s *Server) run(spec *cmdSpec, w *resp.Writer, args [][]byte) {
	cx := &ctx{s: s, w: w, args: args}
	spec.fn(cx)
	if spec.write && cx.modified {
		for _, k := range spec.keys(args) {
			s.versions[k]++
		}
	}
}

func (s *Server) exec(c *client) {
	w := c.w
	if !c.inMulti {
		w.Error("ERR EXEC without MULTI")
		return
	}
	queue, dirty, watched := c.queue, c.dirty, c.watched
	c.inMulti, c.queue, c.dirty, c.watched = false, nil, false, nil
	if dirty {
		w.Error("EXECABORT Transaction discarded because of previous errors.")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range watched {
		if s.versions[k] != v {
			w.NullArray() // optimistic lock failed
			return
		}
	}
	w.ArrayHeader(len(queue))
	for _, args := range queue {
		s.run(commands[strings.ToUpper(string(args[0]))], w, args)
	}
}

// ---- pub/sub ----

func (s *Server) pubsub(c *client, name string, args [][]byte) {
	w := c.w
	switch name {
	case "PUBLISH":
		if len(args) != 3 {
			w.Error("ERR wrong number of arguments for 'publish' command")
			return
		}
		ch, msg := string(args[1]), args[2]
		s.psMu.Lock()
		subs := make([]*client, 0, len(s.channels[ch]))
		for sc := range s.channels[ch] {
			subs = append(subs, sc)
		}
		s.psMu.Unlock()
		for _, sc := range subs {
			if sc == c {
				continue // we already hold c.wmu
			}
			sc.wmu.Lock()
			sc.w.ArrayHeader(3)
			sc.w.BulkString("message")
			sc.w.BulkString(ch)
			sc.w.Bulk(msg)
			sc.w.Flush()
			sc.wmu.Unlock()
		}
		w.Int(int64(len(subs)))
	case "SUBSCRIBE":
		if len(args) < 2 {
			w.Error("ERR wrong number of arguments for 'subscribe' command")
			return
		}
		if c.subs == nil {
			c.subs = map[string]struct{}{}
		}
		s.psMu.Lock()
		for _, a := range args[1:] {
			ch := string(a)
			if s.channels[ch] == nil {
				s.channels[ch] = map[*client]struct{}{}
			}
			s.channels[ch][c] = struct{}{}
			c.subs[ch] = struct{}{}
			w.ArrayHeader(3)
			w.BulkString("subscribe")
			w.BulkString(ch)
			w.Int(int64(len(c.subs)))
		}
		s.psMu.Unlock()
	case "UNSUBSCRIBE":
		chans := make([]string, 0)
		if len(args) == 1 {
			for ch := range c.subs {
				chans = append(chans, ch)
			}
			sort.Strings(chans)
		} else {
			for _, a := range args[1:] {
				chans = append(chans, string(a))
			}
		}
		s.psMu.Lock()
		for _, ch := range chans {
			delete(s.channels[ch], c)
			if len(s.channels[ch]) == 0 {
				delete(s.channels, ch)
			}
			delete(c.subs, ch)
			w.ArrayHeader(3)
			w.BulkString("unsubscribe")
			w.BulkString(ch)
			w.Int(int64(len(c.subs)))
		}
		s.psMu.Unlock()
	}
}

func (s *Server) unsubscribeAll(c *client) {
	s.psMu.Lock()
	defer s.psMu.Unlock()
	for ch := range c.subs {
		delete(s.channels[ch], c)
		if len(s.channels[ch]) == 0 {
			delete(s.channels, ch)
		}
	}
}
