package server

import (
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/b17w1z4rd/respd/resp"
	"github.com/b17w1z4rd/respd/store"
)

type ctx struct {
	s        *Server
	w        *resp.Writer
	args     [][]byte
	replay   bool
	modified bool
}

func (c *ctx) arg(i int) string { return string(c.args[i]) }

// propagate records an effect in the AOF. Commands log *effects* rather
// than their literal input: relative TTLs become absolute PEXPIREAT so a
// replay days later reproduces the same state.
func (c *ctx) propagate(args ...string) {
	c.modified = true
	if c.replay || c.s.aof == nil {
		return
	}
	b := make([][]byte, len(args))
	for i, a := range args {
		b[i] = []byte(a)
	}
	c.s.aof.append(resp.EncodeCommand(b))
}

func (c *ctx) wrongType() {
	c.w.Error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

type cmdSpec struct {
	arity    int // >0 exact, <0 minimum (Redis convention, includes the name)
	write    bool
	firstKey int
	lastKey  int // -1 = last argument
	step     int
	fn       func(*ctx)
}

func (c *cmdSpec) arityOK(n int) bool {
	if c.arity > 0 {
		return n == c.arity
	}
	return n >= -c.arity
}

func (c *cmdSpec) keys(args [][]byte) []string {
	if c.firstKey == 0 {
		return nil
	}
	last := c.lastKey
	if last < 0 {
		last = len(args) + last
	}
	var out []string
	for i := c.firstKey; i <= last && i < len(args); i += c.step {
		out = append(out, string(args[i]))
	}
	return out
}

var commands map[string]*cmdSpec

func init() {
	commands = map[string]*cmdSpec{
		"PING":         {arity: -1, fn: cmdPing},
		"ECHO":         {arity: 2, fn: func(c *ctx) { c.w.Bulk(c.args[1]) }},
		"SET":          {arity: -3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdSet},
		"GET":          {arity: 2, fn: cmdGet},
		"GETSET":       {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdGetSet},
		"MSET":         {arity: -3, write: true, firstKey: 1, lastKey: -1, step: 2, fn: cmdMSet},
		"MGET":         {arity: -2, fn: cmdMGet},
		"APPEND":       {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdAppend},
		"STRLEN":       {arity: 2, fn: cmdStrlen},
		"INCR":         {arity: 2, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { incrBy(c, 1) }},
		"DECR":         {arity: 2, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { incrBy(c, -1) }},
		"INCRBY":       {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdIncrBy},
		"DECRBY":       {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdIncrBy},
		"DEL":          {arity: -2, write: true, firstKey: 1, lastKey: -1, step: 1, fn: cmdDel},
		"EXISTS":       {arity: -2, fn: cmdExists},
		"TYPE":         {arity: 2, fn: cmdType},
		"KEYS":         {arity: 2, fn: cmdKeys},
		"DBSIZE":       {arity: 1, fn: func(c *ctx) { c.w.Int(int64(len(c.s.db.Keys()))) }},
		"FLUSHALL":     {arity: -1, write: true, fn: cmdFlush},
		"FLUSHDB":      {arity: -1, write: true, fn: cmdFlush},
		"EXPIRE":       {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { expireGeneric(c, 1000, false) }},
		"PEXPIRE":      {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { expireGeneric(c, 1, false) }},
		"EXPIREAT":     {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { expireGeneric(c, 1000, true) }},
		"PEXPIREAT":    {arity: 3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { expireGeneric(c, 1, true) }},
		"TTL":          {arity: 2, fn: func(c *ctx) { ttlGeneric(c, 1000) }},
		"PTTL":         {arity: 2, fn: func(c *ctx) { ttlGeneric(c, 1) }},
		"PERSIST":      {arity: 2, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdPersist},
		"LPUSH":        {arity: -3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { push(c, true) }},
		"RPUSH":        {arity: -3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { push(c, false) }},
		"LPOP":         {arity: 2, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { pop(c, true) }},
		"RPOP":         {arity: 2, write: true, firstKey: 1, lastKey: 1, step: 1, fn: func(c *ctx) { pop(c, false) }},
		"LLEN":         {arity: 2, fn: cmdLLen},
		"LRANGE":       {arity: 4, fn: cmdLRange},
		"HSET":         {arity: -4, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdHSet},
		"HGET":         {arity: 3, fn: cmdHGet},
		"HDEL":         {arity: -3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdHDel},
		"HGETALL":      {arity: 2, fn: cmdHGetAll},
		"HLEN":         {arity: 2, fn: cmdHLen},
		"SADD":         {arity: -3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdSAdd},
		"SREM":         {arity: -3, write: true, firstKey: 1, lastKey: 1, step: 1, fn: cmdSRem},
		"SMEMBERS":     {arity: 2, fn: cmdSMembers},
		"SISMEMBER":    {arity: 3, fn: cmdSIsMember},
		"SCARD":        {arity: 2, fn: cmdSCard},
		"INFO":         {arity: -1, fn: cmdInfo},
		"BGREWRITEAOF": {arity: 1, fn: cmdRewriteAOF},
		"COMMAND":      {arity: -1, fn: func(c *ctx) { c.w.ArrayHeader(0) }}, // keeps redis-cli happy
	}
}

func cmdPing(c *ctx) {
	if len(c.args) > 1 {
		c.w.Bulk(c.args[1])
		return
	}
	c.w.Simple("PONG")
}

// ---- strings ----

func (c *ctx) getKind(key string, k store.Kind) (*store.Value, bool) {
	v := c.s.db.Get(key)
	if v != nil && v.Kind != k {
		c.wrongType()
		return nil, false
	}
	return v, true
}

func cmdSet(c *ctx) {
	key, val := c.arg(1), c.args[2]
	var nx, xx, keepTTL bool
	expireAt := int64(-1)
	now := c.s.db.Now().UnixMilli()
	for i := 3; i < len(c.args); i++ {
		opt := strings.ToUpper(c.arg(i))
		switch opt {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "KEEPTTL":
			keepTTL = true
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(c.args) {
				c.w.Error("ERR syntax error")
				return
			}
			n, err := strconv.ParseInt(c.arg(i+1), 10, 64)
			if err != nil || n <= 0 {
				c.w.Error("ERR invalid expire time in 'set' command")
				return
			}
			i++
			switch opt {
			case "EX":
				expireAt = now + n*1000
			case "PX":
				expireAt = now + n
			case "EXAT":
				expireAt = n * 1000
			case "PXAT":
				expireAt = n
			}
		default:
			c.w.Error("ERR syntax error")
			return
		}
	}
	if nx && xx {
		c.w.Error("ERR syntax error")
		return
	}
	exists := c.s.db.Exists(key)
	if (nx && exists) || (xx && !exists) {
		c.w.Null()
		return
	}
	oldAt, hadTTL := c.s.db.ExpireAt(key)
	c.s.db.Set(key, &store.Value{Kind: store.KString, Str: append([]byte(nil), val...)})
	c.propagate("SET", key, string(val))
	if expireAt >= 0 {
		c.s.db.SetExpireAt(key, expireAt)
		c.propagate("PEXPIREAT", key, strconv.FormatInt(expireAt, 10))
	} else if keepTTL && hadTTL {
		c.s.db.SetExpireAt(key, oldAt)
		c.propagate("PEXPIREAT", key, strconv.FormatInt(oldAt, 10))
	}
	c.w.Simple("OK")
}

func cmdGet(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KString)
	if !ok {
		return
	}
	if v == nil {
		c.w.Null()
		return
	}
	c.w.Bulk(v.Str)
}

func cmdGetSet(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KString)
	if !ok {
		return
	}
	c.s.db.Set(c.arg(1), &store.Value{Kind: store.KString, Str: append([]byte(nil), c.args[2]...)})
	c.propagate("SET", c.arg(1), c.arg(2))
	if v == nil {
		c.w.Null()
	} else {
		c.w.Bulk(v.Str)
	}
}

func cmdMSet(c *ctx) {
	if len(c.args)%2 != 1 {
		c.w.Error("ERR wrong number of arguments for 'mset' command")
		return
	}
	for i := 1; i < len(c.args); i += 2 {
		c.s.db.Set(c.arg(i), &store.Value{Kind: store.KString, Str: append([]byte(nil), c.args[i+1]...)})
		c.propagate("SET", c.arg(i), c.arg(i+1))
	}
	c.w.Simple("OK")
}

func cmdMGet(c *ctx) {
	out := make([][]byte, 0, len(c.args)-1)
	for _, k := range c.args[1:] {
		v := c.s.db.Get(string(k))
		if v == nil || v.Kind != store.KString {
			out = append(out, nil)
		} else {
			out = append(out, v.Str)
		}
	}
	c.w.BulkArray(out)
}

func cmdAppend(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KString)
	if !ok {
		return
	}
	if v == nil {
		v = &store.Value{Kind: store.KString}
		c.s.db.Set(c.arg(1), v)
	}
	v.Str = append(v.Str, c.args[2]...)
	c.propagate("APPEND", c.arg(1), c.arg(2))
	c.w.Int(int64(len(v.Str)))
}

func cmdStrlen(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KString)
	if !ok {
		return
	}
	if v == nil {
		c.w.Int(0)
		return
	}
	c.w.Int(int64(len(v.Str)))
}

func cmdIncrBy(c *ctx) {
	n, err := strconv.ParseInt(c.arg(2), 10, 64)
	if err != nil {
		c.w.Error("ERR value is not an integer or out of range")
		return
	}
	if strings.EqualFold(c.arg(0), "DECRBY") {
		n = -n
	}
	incrBy(c, n)
}

func incrBy(c *ctx, delta int64) {
	key := c.arg(1)
	v, ok := c.getKind(key, store.KString)
	if !ok {
		return
	}
	var cur int64
	if v != nil {
		var err error
		if cur, err = strconv.ParseInt(string(v.Str), 10, 64); err != nil {
			c.w.Error("ERR value is not an integer or out of range")
			return
		}
	}
	if (delta > 0 && cur > (1<<63-1)-delta) || (delta < 0 && cur < (-1<<63)-delta) {
		c.w.Error("ERR increment or decrement would overflow")
		return
	}
	cur += delta
	s := strconv.FormatInt(cur, 10)
	if v == nil {
		c.s.db.Set(key, &store.Value{Kind: store.KString, Str: []byte(s)})
	} else {
		v.Str = []byte(s) // keeps TTL
	}
	c.propagate("SET", key, s, "KEEPTTL")
	c.w.Int(cur)
}

// ---- keyspace ----

func cmdDel(c *ctx) {
	n := 0
	for _, k := range c.args[1:] {
		if c.s.db.Get(string(k)) != nil && c.s.db.Del(string(k)) {
			n++
			c.propagate("DEL", string(k))
		}
	}
	c.w.Int(int64(n))
}

func cmdExists(c *ctx) {
	n := 0
	for _, k := range c.args[1:] {
		if c.s.db.Exists(string(k)) {
			n++
		}
	}
	c.w.Int(int64(n))
}

func cmdType(c *ctx) {
	v := c.s.db.Get(c.arg(1))
	if v == nil {
		c.w.Simple("none")
		return
	}
	c.w.Simple(v.Kind.String())
}

func cmdKeys(c *ctx) {
	pattern := c.arg(1)
	var out [][]byte
	keys := c.s.db.Keys()
	sort.Strings(keys)
	for _, k := range keys {
		if ok, _ := path.Match(pattern, k); ok {
			out = append(out, []byte(k))
		}
	}
	c.w.BulkArray(out)
}

func cmdFlush(c *ctx) {
	c.s.db.Flush()
	for k := range c.s.versions {
		c.s.versions[k]++
	}
	c.propagate("FLUSHALL")
	c.w.Simple("OK")
}

func expireGeneric(c *ctx, unit int64, absolute bool) {
	n, err := strconv.ParseInt(c.arg(2), 10, 64)
	if err != nil {
		c.w.Error("ERR value is not an integer or out of range")
		return
	}
	at := n * unit
	if !absolute {
		at += c.s.db.Now().UnixMilli()
	}
	key := c.arg(1)
	if !c.s.db.Exists(key) {
		c.w.Int(0)
		return
	}
	if at <= c.s.db.Now().UnixMilli() { // expiring in the past deletes immediately
		c.s.db.Del(key)
		c.propagate("DEL", key)
		c.w.Int(1)
		return
	}
	c.s.db.SetExpireAt(key, at)
	c.propagate("PEXPIREAT", key, strconv.FormatInt(at, 10))
	c.w.Int(1)
}

func ttlGeneric(c *ctx, unit int64) {
	t := c.s.db.TTL(c.arg(1))
	if t < 0 {
		c.w.Int(t)
		return
	}
	c.w.Int((t + unit - 1) / unit)
}

func cmdPersist(c *ctx) {
	if c.s.db.Persist(c.arg(1)) {
		c.propagate("PERSIST", c.arg(1))
		c.w.Int(1)
		return
	}
	c.w.Int(0)
}

// ---- lists ----

func push(c *ctx, left bool) {
	key := c.arg(1)
	v, ok := c.getKind(key, store.KList)
	if !ok {
		return
	}
	if v == nil {
		v = &store.Value{Kind: store.KList}
		c.s.db.Set(key, v)
	}
	for _, a := range c.args[2:] {
		item := append([]byte(nil), a...)
		if left {
			v.List = append([][]byte{item}, v.List...)
		} else {
			v.List = append(v.List, item)
		}
	}
	args := []string{c.arg(0), key}
	for _, a := range c.args[2:] {
		args = append(args, string(a))
	}
	c.propagate(args...)
	c.w.Int(int64(len(v.List)))
}

func pop(c *ctx, left bool) {
	key := c.arg(1)
	v, ok := c.getKind(key, store.KList)
	if !ok {
		return
	}
	if v == nil || len(v.List) == 0 {
		c.w.Null()
		return
	}
	var item []byte
	if left {
		item, v.List = v.List[0], v.List[1:]
	} else {
		item, v.List = v.List[len(v.List)-1], v.List[:len(v.List)-1]
	}
	if len(v.List) == 0 {
		c.s.db.Del(key)
	}
	c.propagate(c.arg(0), key)
	c.w.Bulk(item)
}

func cmdLLen(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KList)
	if !ok {
		return
	}
	if v == nil {
		c.w.Int(0)
		return
	}
	c.w.Int(int64(len(v.List)))
}

func cmdLRange(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KList)
	if !ok {
		return
	}
	start, err1 := strconv.Atoi(c.arg(2))
	stop, err2 := strconv.Atoi(c.arg(3))
	if err1 != nil || err2 != nil {
		c.w.Error("ERR value is not an integer or out of range")
		return
	}
	if v == nil {
		c.w.ArrayHeader(0)
		return
	}
	n := len(v.List)
	if start < 0 {
		start = max(n+start, 0)
	}
	if stop < 0 {
		stop = n + stop
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		c.w.ArrayHeader(0)
		return
	}
	c.w.BulkArray(v.List[start : stop+1])
}

// ---- hashes ----

func cmdHSet(c *ctx) {
	if len(c.args)%2 != 0 {
		c.w.Error("ERR wrong number of arguments for 'hset' command")
		return
	}
	key := c.arg(1)
	v, ok := c.getKind(key, store.KHash)
	if !ok {
		return
	}
	if v == nil {
		v = &store.Value{Kind: store.KHash, Hash: map[string][]byte{}}
		c.s.db.Set(key, v)
	}
	added := 0
	for i := 2; i < len(c.args); i += 2 {
		if _, exists := v.Hash[c.arg(i)]; !exists {
			added++
		}
		v.Hash[c.arg(i)] = append([]byte(nil), c.args[i+1]...)
	}
	args := []string{"HSET"}
	for _, a := range c.args[1:] {
		args = append(args, string(a))
	}
	c.propagate(args...)
	c.w.Int(int64(added))
}

func cmdHGet(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KHash)
	if !ok {
		return
	}
	if v == nil {
		c.w.Null()
		return
	}
	if f, ok := v.Hash[c.arg(2)]; ok {
		c.w.Bulk(f)
		return
	}
	c.w.Null()
}

func cmdHDel(c *ctx) {
	key := c.arg(1)
	v, ok := c.getKind(key, store.KHash)
	if !ok {
		return
	}
	n := 0
	if v != nil {
		for _, f := range c.args[2:] {
			if _, ok := v.Hash[string(f)]; ok {
				delete(v.Hash, string(f))
				n++
				c.propagate("HDEL", key, string(f))
			}
		}
		if len(v.Hash) == 0 {
			c.s.db.Del(key)
		}
	}
	c.w.Int(int64(n))
}

func cmdHGetAll(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KHash)
	if !ok {
		return
	}
	if v == nil {
		c.w.ArrayHeader(0)
		return
	}
	fields := make([]string, 0, len(v.Hash))
	for f := range v.Hash {
		fields = append(fields, f)
	}
	sort.Strings(fields)
	out := make([][]byte, 0, 2*len(fields))
	for _, f := range fields {
		out = append(out, []byte(f), v.Hash[f])
	}
	c.w.BulkArray(out)
}

func cmdHLen(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KHash)
	if !ok {
		return
	}
	if v == nil {
		c.w.Int(0)
		return
	}
	c.w.Int(int64(len(v.Hash)))
}

// ---- sets ----

func cmdSAdd(c *ctx) {
	key := c.arg(1)
	v, ok := c.getKind(key, store.KSet)
	if !ok {
		return
	}
	if v == nil {
		v = &store.Value{Kind: store.KSet, Set: map[string]struct{}{}}
		c.s.db.Set(key, v)
	}
	n := 0
	for _, m := range c.args[2:] {
		if _, ok := v.Set[string(m)]; !ok {
			v.Set[string(m)] = struct{}{}
			n++
			c.propagate("SADD", key, string(m))
		}
	}
	c.w.Int(int64(n))
}

func cmdSRem(c *ctx) {
	key := c.arg(1)
	v, ok := c.getKind(key, store.KSet)
	if !ok {
		return
	}
	n := 0
	if v != nil {
		for _, m := range c.args[2:] {
			if _, ok := v.Set[string(m)]; ok {
				delete(v.Set, string(m))
				n++
				c.propagate("SREM", key, string(m))
			}
		}
		if len(v.Set) == 0 {
			c.s.db.Del(key)
		}
	}
	c.w.Int(int64(n))
}

func cmdSMembers(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KSet)
	if !ok {
		return
	}
	if v == nil {
		c.w.ArrayHeader(0)
		return
	}
	ms := make([]string, 0, len(v.Set))
	for m := range v.Set {
		ms = append(ms, m)
	}
	sort.Strings(ms)
	out := make([][]byte, len(ms))
	for i, m := range ms {
		out[i] = []byte(m)
	}
	c.w.BulkArray(out)
}

func cmdSIsMember(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KSet)
	if !ok {
		return
	}
	if v != nil {
		if _, ok := v.Set[c.arg(2)]; ok {
			c.w.Int(1)
			return
		}
	}
	c.w.Int(0)
}

func cmdSCard(c *ctx) {
	v, ok := c.getKind(c.arg(1), store.KSet)
	if !ok {
		return
	}
	if v == nil {
		c.w.Int(0)
		return
	}
	c.w.Int(int64(len(v.Set)))
}

// ---- server ----

func cmdInfo(c *ctx) {
	s := c.s
	var b strings.Builder
	fmt.Fprintf(&b, "# Server\r\nredis_version:7.0.0-respd\r\nuptime_in_seconds:%d\r\n", int(time.Since(s.started).Seconds()))
	fmt.Fprintf(&b, "# Clients\r\nconnected_clients:%d\r\n", s.nClients.Load())
	fmt.Fprintf(&b, "# Stats\r\ntotal_commands_processed:%d\r\nexpired_keys:%d\r\n", s.nCommands.Load(), s.nExpired.Load())
	fmt.Fprintf(&b, "# Persistence\r\naof_enabled:%d\r\n", boolInt(s.aof != nil))
	if s.aof != nil {
		fmt.Fprintf(&b, "aof_current_size:%d\r\n", s.aof.size)
	}
	fmt.Fprintf(&b, "# Keyspace\r\ndb0:keys=%d\r\n", s.db.Len())
	c.w.BulkString(b.String())
}

func cmdRewriteAOF(c *ctx) {
	if c.s.aof == nil {
		c.w.Error("ERR AOF is disabled")
		return
	}
	if err := c.s.aof.rewrite(c.s.db); err != nil {
		c.w.Error("ERR " + err.Error())
		return
	}
	c.w.Simple("Background append only file rewriting started")
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
