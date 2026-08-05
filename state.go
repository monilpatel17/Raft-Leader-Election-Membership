package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// PersistentState is the state that MUST survive a process restart.
//
// CurrentTerm: so a rebooted node never reuses an old term.
//
// VotedFor: so a rebooted node never votes twice in the same term. Without it a
// node can vote for candidate A, crash, restart with an empty vote record, and
// vote for candidate B in the same term — electing two leaders and breaking the
// one-leader-per-term invariant. See TestDoubleVoteOnRestart, which reproduces
// exactly that bug against an amnesiac storage backend.
type PersistentState struct {
	CurrentTerm uint64 `json:"current_term"`
	VotedFor    int    `json:"voted_for"` // peer id, or NoVote (-1) for none
}

// Storage persists PersistentState. Save MUST be durable (fsync'd) before it
// returns, because callers invoke it before replying to an RPC that changed
// the state.
type Storage interface {
	// Save durably records the state. It must not return until the data would
	// survive a power loss.
	Save(PersistentState) error
	// Load returns the stored state. found is false on a fresh node.
	Load() (state PersistentState, found bool, err error)
}

// ---------------------------------------------------------------------------
// MemoryStorage
// ---------------------------------------------------------------------------

// MemoryStorage keeps state in RAM. It survives raft.Node restarts (which is
// what the simulated cluster's Crash/Restart uses it for) but not process
// restarts. Safe for concurrent use.
type MemoryStorage struct {
	mu    sync.Mutex
	state PersistentState
	found bool
	// writes counts durable writes; tests use it to assert we persist before
	// replying rather than lazily.
	writes int
}

// NewMemoryStorage returns an empty in-RAM storage.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{state: PersistentState{VotedFor: NoVote}}
}

func (m *MemoryStorage) Save(s PersistentState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
	m.found = true
	m.writes++
	return nil
}

func (m *MemoryStorage) Load() (PersistentState, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state, m.found, nil
}

// Writes reports how many times Save has been called.
func (m *MemoryStorage) Writes() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.writes
}

// ---------------------------------------------------------------------------
// AmnesiacStorage — the bug, on purpose
// ---------------------------------------------------------------------------

// AmnesiacStorage persists CurrentTerm but silently forgets VotedFor across a
// restart. It exists solely so the test suite can demonstrate the double-vote
// safety violation that votedFor persistence prevents. Never use it for
// anything real.
type AmnesiacStorage struct {
	mu    sync.Mutex
	state PersistentState
	found bool
}

// NewAmnesiacStorage returns a deliberately broken storage backend.
func NewAmnesiacStorage() *AmnesiacStorage {
	return &AmnesiacStorage{state: PersistentState{VotedFor: NoVote}}
}

func (a *AmnesiacStorage) Save(s PersistentState) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.state = s
	a.found = true
	return nil
}

func (a *AmnesiacStorage) Load() (PersistentState, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.state
	s.VotedFor = NoVote // the bug: the vote record is lost on restart
	return s, a.found, nil
}

// ---------------------------------------------------------------------------
// FileStorage
// ---------------------------------------------------------------------------

// FileStorage writes state to a single small file. Every Save is a
// write-temp + fsync + rename + fsync-directory sequence, so a crash at any
// point leaves either the old state or the new state on disk, never a torn
// record.
type FileStorage struct {
	mu   sync.Mutex
	dir  string
	path string
}

// NewFileStorage creates (if needed) dir and returns storage backed by
// dir/state.json.
func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create state dir: %w", err)
	}
	return &FileStorage{dir: dir, path: filepath.Join(dir, "state.json")}, nil
}

// Path returns the file the state lives in.
func (f *FileStorage) Path() string { return f.path }

func (f *FileStorage) Save(s PersistentState) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	buf, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	buf = append(buf, '\n')

	tmp := f.path + ".tmp"
	fh, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open temp state: %w", err)
	}
	if _, err := fh.Write(buf); err != nil {
		fh.Close()
		return fmt.Errorf("write temp state: %w", err)
	}
	// Durability point 1: the bytes are on the platter before we swap.
	if err := fh.Sync(); err != nil {
		fh.Close()
		return fmt.Errorf("fsync temp state: %w", err)
	}
	if err := fh.Close(); err != nil {
		return fmt.Errorf("close temp state: %w", err)
	}
	if err := os.Rename(tmp, f.path); err != nil {
		return fmt.Errorf("rename state: %w", err)
	}
	// Durability point 2: the rename itself must be durable, or a crash can
	// resurrect the old file.
	dir, err := os.Open(f.dir)
	if err != nil {
		return fmt.Errorf("open state dir: %w", err)
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("fsync state dir: %w", err)
	}
	return nil
}

func (f *FileStorage) Load() (PersistentState, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	buf, err := os.ReadFile(f.path)
	if os.IsNotExist(err) {
		return PersistentState{VotedFor: NoVote}, false, nil
	}
	if err != nil {
		return PersistentState{}, false, fmt.Errorf("read state: %w", err)
	}
	var s PersistentState
	if err := json.Unmarshal(buf, &s); err != nil {
		return PersistentState{}, false, fmt.Errorf("unmarshal state: %w", err)
	}
	return s, true, nil
}
