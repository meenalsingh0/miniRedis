package main

import (
	"errors"
	"sync"
	"time"
)

// errWrongType matches real Redis: list commands on a string key
// (or GET on a list key) must refuse, not corrupt.
var errWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// keyKind says which shape of value a key holds.
type keyKind int

const (
	kindString keyKind = iota
	kindList
)

// entry is one stored value plus its optional expiry deadline.
// A zero expiresAt (the time.Time zero value) means "never expires".
type entry struct {
	kind      keyKind
	value     string   // used when kind == kindString
	list      []string // used when kind == kindList
	expiresAt time.Time
}

// expired reports whether this entry has a deadline that already passed.
func (e entry) expired() bool {
	return !e.expiresAt.IsZero() && time.Now().After(e.expiresAt)
}

// Store is the in-memory key-value database.
// The RWMutex guards data: many goroutines (one per client)
// touch this map at the same time.
type Store struct {
	mu   sync.RWMutex
	data map[string]entry
}

func NewStore() *Store {
	return &Store{data: make(map[string]entry)}
}

// --- String commands ---

// Set stores a string value with no expiry. Like real Redis, SET
// overwrites anything — including a list — and wipes any TTL.
func (s *Store) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = entry{kind: kindString, value: value}
}

// SetWithTTL stores a string value that self-destructs after ttl.
func (s *Store) SetWithTTL(key, value string, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = entry{kind: kindString, value: value, expiresAt: time.Now().Add(ttl)}
}

// Get returns the value and whether the key exists (and is still alive).
// This is where lazy expiry happens: a dead key found here gets deleted.
func (s *Store) Get(key string) (string, bool, error) {
	s.mu.RLock()
	e, ok := s.data[key]
	s.mu.RUnlock()

	if !ok {
		return "", false, nil
	}
	if e.expired() {
		// The key is past its deadline: lazily delete it, report "not found".
		s.deleteIfExpired(key)
		return "", false, nil
	}
	if e.kind != kindString {
		return "", false, errWrongType
	}
	return e.value, true, nil
}

// deleteIfExpired re-checks under the write lock before deleting, because
// between our RUnlock and this Lock another client may have SET the key anew.
func (s *Store) deleteIfExpired(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.data[key]; ok && e.expired() {
		delete(s.data, key)
	}
}

// --- List commands ---

// liveListLocked fetches the list entry for key, treating expired keys as
// absent (a fresh empty list). Caller must hold the WRITE lock.
func (s *Store) liveListLocked(key string) (entry, error) {
	e, ok := s.data[key]
	if !ok || e.expired() {
		return entry{kind: kindList}, nil
	}
	if e.kind != kindList {
		return entry{}, errWrongType
	}
	return e, nil
}

// LPush prepends values to the front of the list (creating it if needed)
// and returns the new length. LPUSH a b c leaves the list as [c b a],
// because each value is pushed to the front in turn.
func (s *Store) LPush(key string, values ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.liveListLocked(key)
	if err != nil {
		return 0, err
	}
	// Build the new front (values reversed), then attach the old list.
	newList := make([]string, 0, len(values)+len(e.list))
	for i := len(values) - 1; i >= 0; i-- {
		newList = append(newList, values[i])
	}
	newList = append(newList, e.list...)
	e.list = newList
	s.data[key] = e
	return len(e.list), nil
}

// RPush appends values to the back of the list (creating it if needed)
// and returns the new length.
func (s *Store) RPush(key string, values ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.liveListLocked(key)
	if err != nil {
		return 0, err
	}
	e.list = append(e.list, values...)
	s.data[key] = e
	return len(e.list), nil
}

// LPop removes and returns the front element.
// Like Redis, a list that becomes empty is deleted entirely.
func (s *Store) LPop(key string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return "", false, nil
	}
	if e.expired() {
		delete(s.data, key)
		return "", false, nil
	}
	if e.kind != kindList {
		return "", false, errWrongType
	}
	v := e.list[0]
	e.list = e.list[1:]
	if len(e.list) == 0 {
		delete(s.data, key)
	} else {
		s.data[key] = e
	}
	return v, true, nil
}

// RPop removes and returns the back element.
func (s *Store) RPop(key string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return "", false, nil
	}
	if e.expired() {
		delete(s.data, key)
		return "", false, nil
	}
	if e.kind != kindList {
		return "", false, errWrongType
	}
	v := e.list[len(e.list)-1]
	e.list = e.list[:len(e.list)-1]
	if len(e.list) == 0 {
		delete(s.data, key)
	} else {
		s.data[key] = e
	}
	return v, true, nil
}

// LRange returns elements start..stop inclusive, with Redis's rules:
// negative indexes count from the end (-1 = last), out-of-range is clamped,
// and a missing key is just an empty list.
func (s *Store) LRange(key string, start, stop int) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return nil, nil
	}
	if e.expired() {
		delete(s.data, key)
		return nil, nil
	}
	if e.kind != kindList {
		return nil, errWrongType
	}

	n := len(e.list)
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		return nil, nil
	}

	// Copy the window out: the caller must not keep a view into our
	// internal array after the lock is released.
	out := make([]string, stop-start+1)
	copy(out, e.list[start:stop+1])
	return out, nil
}

// --- Expiry commands (type-agnostic: they work on strings and lists) ---

// Expire puts a deadline on an existing key.
// Returns false if the key doesn't exist (or already expired).
func (s *Store) Expire(key string, ttl time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return false
	}
	if e.expired() {
		delete(s.data, key)
		return false
	}
	e.expiresAt = time.Now().Add(ttl)
	s.data[key] = e
	return true
}

// TTL follows Redis's convention:
//   -2 = key doesn't exist, -1 = key exists but never expires,
//   otherwise = whole seconds remaining.
func (s *Store) TTL(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return -2
	}
	if e.expired() {
		delete(s.data, key)
		return -2
	}
	if e.expiresAt.IsZero() {
		return -1
	}
	return int(time.Until(e.expiresAt).Round(time.Second) / time.Second)
}

// Persist removes a key's deadline. Returns true only if the key
// exists and actually had a deadline to remove.
func (s *Store) Persist(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return false
	}
	if e.expired() {
		delete(s.data, key)
		return false
	}
	if e.expiresAt.IsZero() {
		return false
	}
	e.expiresAt = time.Time{}
	s.data[key] = e
	return true
}

// --- Key commands (type-agnostic) ---

// Del removes the given keys and returns how many actually existed
// (an already-expired key is cleaned up but not counted).
func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	deleted := 0
	for _, key := range keys {
		if e, ok := s.data[key]; ok {
			delete(s.data, key)
			if !e.expired() {
				deleted++
			}
		}
	}
	return deleted
}

// Exists returns how many of the given keys are alive (counting duplicates,
// like real Redis). Expired keys found along the way are deleted.
func (s *Store) Exists(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	found := 0
	for _, key := range keys {
		if e, ok := s.data[key]; ok {
			if e.expired() {
				delete(s.data, key)
			} else {
				found++
			}
		}
	}
	return found
}
