package raft

import (
	"errors"
	"fmt"
	"sort"
)

// Config is the cluster membership: which peer IDs are voters.
//
// SCOPE NOTE — this is the membership *stub*. Changes are applied as
// single-server additions/removals to a local config, one at a time. Real Raft
// uses joint consensus (or the single-server-change protocol tied to log
// replication) so that the old and new configurations can never independently
// form disjoint majorities. We have no log to replicate a config through, so a
// change here is a local operation the caller is responsible for applying to
// each node. See LIMITATIONS in the README.
type Config struct {
	// Version increments on every change, so a node can report which config it
	// is running.
	Version uint64
	// Members is the sorted set of voter IDs.
	Members []int
}

// Errors returned by membership changes.
var (
	ErrAlreadyMember = errors.New("raft: node is already a member")
	ErrNotMember     = errors.New("raft: node is not a member")
	ErrEmptyConfig   = errors.New("raft: cluster would have no members")
	ErrNotLeader     = errors.New("raft: node is not the leader")
)

// NewConfig builds a config from a member list, de-duplicated and sorted.
func NewConfig(members ...int) Config {
	seen := make(map[int]bool, len(members))
	out := make([]int, 0, len(members))
	for _, m := range members {
		if !seen[m] {
			seen[m] = true
			out = append(out, m)
		}
	}
	sort.Ints(out)
	return Config{Version: 1, Members: out}
}

// Size is the number of voters.
func (c Config) Size() int { return len(c.Members) }

// Majority is the number of votes needed to win an election: n/2 + 1.
//
// For 5 nodes that is 3. Two disjoint groups can never both reach n/2+1, which
// is precisely why a minority partition cannot elect a leader. Odd cluster
// sizes are conventional because 5 and 6 nodes both tolerate 2 failures — the
// sixth node buys no extra fault tolerance while adding a machine that can fail.
func (c Config) Majority() int { return len(c.Members)/2 + 1 }

// Contains reports whether id is a voter.
func (c Config) Contains(id int) bool {
	for _, m := range c.Members {
		if m == id {
			return true
		}
	}
	return false
}

// Others returns every member except id.
func (c Config) Others(id int) []int {
	out := make([]int, 0, len(c.Members))
	for _, m := range c.Members {
		if m != id {
			out = append(out, m)
		}
	}
	return out
}

// Clone returns a deep copy, so callers cannot mutate a live node's config.
func (c Config) Clone() Config {
	members := make([]int, len(c.Members))
	copy(members, c.Members)
	return Config{Version: c.Version, Members: members}
}

// WithMember returns a copy with id added.
func (c Config) WithMember(id int) (Config, error) {
	if c.Contains(id) {
		return c, fmt.Errorf("%w: %d", ErrAlreadyMember, id)
	}
	next := c.Clone()
	next.Members = append(next.Members, id)
	sort.Ints(next.Members)
	next.Version++
	return next, nil
}

// WithoutMember returns a copy with id removed.
func (c Config) WithoutMember(id int) (Config, error) {
	if !c.Contains(id) {
		return c, fmt.Errorf("%w: %d", ErrNotMember, id)
	}
	if len(c.Members) == 1 {
		return c, ErrEmptyConfig
	}
	next := c.Clone()
	out := next.Members[:0]
	for _, m := range next.Members {
		if m != id {
			out = append(out, m)
		}
	}
	next.Members = out
	next.Version++
	return next, nil
}

func (c Config) String() string {
	return fmt.Sprintf("config{v%d members=%v majority=%d}", c.Version, c.Members, c.Majority())
}

// ---------------------------------------------------------------------------
// Node-level membership operations (the stub's public surface)
// ---------------------------------------------------------------------------

// Config returns a copy of the node's current membership config.
func (n *Node) Config() Config {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cfg.Clone()
}

// AddMember adds a voter to this node's config. Leader-only, one change at a
// time — the single-server-change stub described on the Config type.
func (n *Node) AddMember(id int) (Config, error) {
	return n.changeMembership(func(c Config) (Config, error) { return c.WithMember(id) })
}

// RemoveMember drops a voter from this node's config. Leader-only.
//
// A leader that removes itself steps down immediately: it is no longer a voter
// and must not keep asserting leadership over a cluster it does not belong to.
func (n *Node) RemoveMember(id int) (Config, error) {
	return n.changeMembership(func(c Config) (Config, error) { return c.WithoutMember(id) })
}

// ApplyConfig force-installs a config on a non-leader node. In real Raft the
// config would arrive via replicated log entries; with no log, the harness (or
// an operator) pushes it to each node. Kept explicit and ugly so nobody
// mistakes it for joint consensus.
func (n *Node) ApplyConfig(c Config) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cfg = c.Clone()
	if n.role == Leader && !n.cfg.Contains(n.id) {
		n.becomeFollowerLocked(n.currentTerm)
	}
}

func (n *Node) changeMembership(mutate func(Config) (Config, error)) (Config, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return n.cfg.Clone(), ErrNotLeader
	}
	next, err := mutate(n.cfg)
	if err != nil {
		return n.cfg.Clone(), err
	}
	n.cfg = next
	n.logf("membership change applied: %s", n.cfg)

	if !n.cfg.Contains(n.id) {
		n.logf("leader removed itself from the config; stepping down")
		n.becomeFollowerLocked(n.currentTerm)
	}
	return n.cfg.Clone(), nil
}
