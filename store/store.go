// Package store holds the typed keyspace and implements Redis-style key
// expiration: lazy expiry on access plus an active, probabilistic sweep.
package store

import "time"

type Kind int

const (
	KString Kind = iota
	KList
	KHash
	KSet
)

func (k Kind) String() string {
	return [...]string{"string", "list", "hash", "set"}[k]
}

type Value struct {
	Kind Kind
	Str  []byte
	List [][]byte
	Hash map[string][]byte
	Set  map[string]struct{}
}

// Store is NOT safe for concurrent use; the server serialises access.
type Store struct {
	data    map[string]*Value
	expires map[string]int64 // unix millis
	Now     func() time.Time
}

func New() *Store {
	return &Store{data: map[string]*Value{}, expires: map[string]int64{}, Now: time.Now}
}

func (s *Store) nowMs() int64 { return s.Now().UnixMilli() }

func (s *Store) expired(key string) bool {
	at, ok := s.expires[key]
	return ok && at <= s.nowMs()
}

// Get returns the live value for key, deleting it first if it has expired.
func (s *Store) Get(key string) *Value {
	if s.expired(key) {
		s.Del(key)
		return nil
	}
	return s.data[key]
}

// Set replaces the value and clears any TTL (like Redis SET).
func (s *Store) Set(key string, v *Value) {
	s.data[key] = v
	delete(s.expires, key)
}

// Put stores a value while keeping an existing TTL (used for in-place updates).
func (s *Store) Put(key string, v *Value) { s.data[key] = v }

func (s *Store) Del(key string) bool {
	_, ok := s.data[key]
	delete(s.data, key)
	delete(s.expires, key)
	return ok
}

func (s *Store) Exists(key string) bool { return s.Get(key) != nil }

func (s *Store) SetExpireAt(key string, ms int64) bool {
	if s.Get(key) == nil {
		return false
	}
	s.expires[key] = ms
	return true
}

func (s *Store) Persist(key string) bool {
	if s.Get(key) == nil {
		return false
	}
	_, had := s.expires[key]
	delete(s.expires, key)
	return had
}

// TTL returns remaining milliseconds: -2 if missing, -1 if no expiry.
func (s *Store) TTL(key string) int64 {
	if s.Get(key) == nil {
		return -2
	}
	at, ok := s.expires[key]
	if !ok {
		return -1
	}
	return at - s.nowMs()
}

func (s *Store) ExpireAt(key string) (int64, bool) {
	at, ok := s.expires[key]
	return at, ok
}

func (s *Store) Len() int { return len(s.data) }

func (s *Store) Flush() {
	s.data = map[string]*Value{}
	s.expires = map[string]int64{}
}

// Keys returns all live keys (expired ones are reaped as a side effect).
func (s *Store) Keys() []string {
	out := make([]string, 0, len(s.data))
	for k := range s.data {
		if s.expired(k) {
			s.Del(k)
			continue
		}
		out = append(out, k)
	}
	return out
}

// ActiveExpireCycle implements Redis' adaptive sampling: test up to 20 keys
// with a TTL; if more than 25% were expired, the keyspace is likely dirty,
// so repeat (bounded by a time budget).
func (s *Store) ActiveExpireCycle(budget time.Duration) (reaped int) {
	deadline := time.Now().Add(budget)
	for {
		if len(s.expires) == 0 {
			return
		}
		sampled, expired := 0, 0
		now := s.nowMs()
		for k, at := range s.expires { // Go map iteration order is randomised
			sampled++
			if at <= now {
				s.Del(k)
				expired++
			}
			if sampled >= 20 {
				break
			}
		}
		reaped += expired
		if expired*4 <= sampled || time.Now().After(deadline) {
			return
		}
	}
}

// Iterate calls fn for every live key (used by AOF rewrite).
func (s *Store) Iterate(fn func(key string, v *Value, expireAt int64, hasTTL bool)) {
	for k, v := range s.data {
		if s.expired(k) {
			continue
		}
		at, ok := s.expires[k]
		fn(k, v, at, ok)
	}
}
