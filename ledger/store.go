package ledger

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

type Hook func(point string) error

func Checkpoint(hook Hook, point string) error {
	if hook == nil {
		return nil
	}
	return hook(point)
}

type Store struct {
	mu      sync.RWMutex
	path    string
	lock    *os.File
	current *State
	now     func() time.Time
	hook    Hook
	failed  error
}

type StoreOptions struct {
	Clock func() time.Time
	Hook  Hook
}

func Open(directory string, options StoreOptions) (*Store, error) {
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(directory, lockFilename), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock state directory: %w", err)
	}
	state, err := ReadV1(filepath.Join(directory, Filename))
	if errors.Is(err, fs.ErrNotExist) {
		state = NewState()
		_, err = writeState(directory, state)
	}
	if err != nil {
		lock.Close()
		return nil, err
	}
	if options.Clock == nil {
		options.Clock = time.Now
	}
	return &Store{path: directory, lock: lock, current: state, now: options.Clock, hook: options.Hook}, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil {
		return nil
	}
	err := s.lock.Close()
	s.lock = nil
	return err
}

// Clock exposes the store's timestamp source so other managers can record
// durable facts using the same clock as the ledger.
func (s *Store) Clock() time.Time {
	return s.now()
}

func (s *Store) Snapshot() (*State, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.available(); err != nil {
		return nil, err
	}
	return s.current.Clone(), nil
}

// Inspect lends a read-only state to an in-process reader while holding the read lock.
// The reader must not retain or modify any referenced data.
func (s *Store) Inspect(read func(*State) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.available(); err != nil {
		return err
	}
	return read(s.current)
}

func (s *Store) available() error {
	if s.lock == nil {
		return fmt.Errorf("%w: ledger is closed", ErrUnavailable)
	}
	if s.failed != nil {
		return fmt.Errorf("%w: reopen ledger after uncertain durability: %v", ErrUnavailable, s.failed)
	}
	return nil
}

func (s *Store) Update(kind, resource string, update func(*State) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(); err != nil {
		return err
	}
	if s.current.Revision == math.MaxUint64 {
		return fmt.Errorf("%w: v1 revision space exhausted", ErrExhausted)
	}
	next := s.current.Clone()
	next.Revision++
	if err := update(next); err != nil {
		return err
	}
	if len(next.Events) == EventLimit {
		copy(next.Events, next.Events[1:])
		next.Events = next.Events[:EventLimit-1]
	}
	next.Events = append(next.Events, Event{
		Kind:     kind,
		Resource: resource,
		Revision: next.Revision,
		At:       s.now().UTC(),
	})
	if err := next.Validate(); err != nil {
		return fmt.Errorf("commit %s: %w", kind, err)
	}
	if err := Checkpoint(s.hook, "ledger.before."+kind); err != nil {
		return err
	}
	visible, err := writeState(s.path, next)
	if visible {
		s.current = next
	}
	if err != nil {
		if visible {
			s.failed = err
		}
		return fmt.Errorf("write %s transaction: %w", kind, err)
	}
	return Checkpoint(s.hook, "ledger.after."+kind)
}
