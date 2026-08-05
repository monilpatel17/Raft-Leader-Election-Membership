// Package sim provides an in-process simulated network and cluster harness for
// exercising raft.Node under partitions, message loss, and delay.
//
// Everything here is deterministic given a seed: the same seed replays the same
// drops and delays, so a failure like "seed 4471 elected two leaders" is a bug
// you can actually chase.
package sim

import (
	"math/rand"
	"sync"
	"time"

	"github.com/example/raft-election/raft"
)

// SimNetwork routes RPCs between in-process nodes, subject to a partition map,
// a drop rate, and a delay range that tests control.
//
// It implements exactly the same raft.Transport interface the real TCP
// transport does, so the node logic under test is the production logic.
type SimNetwork struct {
	mu sync.Mutex

	handlers map[int]raft.RPCHandler
	// partitions[i] == partitions[j] means i and j can exchange messages.
	// A node absent from the map is in group 0.
	partitions map[int]int
	// down nodes neither send nor receive: a crashed machine, not a partition.
	down map[int]bool

	dropRate float64
	minDelay time.Duration
	maxDelay time.Duration
	rng      *rand.Rand

	stats   Stats
	closeCh chan struct{}
	closed  bool
}

// Stats counts what the network did to messages.
type Stats struct {
	Sent      uint64
	Delivered uint64
	Dropped   uint64 // lost to dropRate
	Blocked   uint64 // refused by a partition or a downed node
}

// Options configures a SimNetwork.
type Options struct {
	// Seed makes drops and delays reproducible.
	Seed int64
	// DropRate is the probability in [0,1) that any single message vanishes.
	DropRate float64
	// MinDelay/MaxDelay bound one-way latency. Each RPC pays it twice (request
	// and reply).
	MinDelay, MaxDelay time.Duration
}

// NewNetwork returns an empty network. Register node handlers with Register.
func NewNetwork(opts Options) *SimNetwork {
	return &SimNetwork{
		handlers:   make(map[int]raft.RPCHandler),
		partitions: make(map[int]int),
		down:       make(map[int]bool),
		dropRate:   opts.DropRate,
		minDelay:   opts.MinDelay,
		maxDelay:   opts.MaxDelay,
		rng:        rand.New(rand.NewSource(opts.Seed)),
		closeCh:    make(chan struct{}),
	}
}

// Register attaches a node's RPC handler at the given id, replacing any
// previous one (which is how a restarted node rejoins).
func (s *SimNetwork) Register(id int, h raft.RPCHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[id] = h
}

// Transport returns the raft.Transport that node id should send through.
func (s *SimNetwork) Transport(id int) raft.Transport {
	return &simTransport{net: s, from: id}
}

// Close aborts any in-flight simulated delays so tests shut down promptly.
func (s *SimNetwork) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.closeCh)
	}
}

// ---------------------------------------------------------------------------
// Fault injection
// ---------------------------------------------------------------------------

// Partition installs a partition. Each group can talk within itself but not
// across groups. Any node not named keeps its current group.
//
//	net.Partition([]int{0, 1}, []int{2, 3, 4})  // 2-3 split
func (s *SimNetwork) Partition(groups ...[]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for gi, g := range groups {
		for _, id := range g {
			s.partitions[id] = gi + 1
		}
	}
}

// Isolate cuts single nodes off from everyone, each into its own group.
func (s *SimNetwork) Isolate(ids ...int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.maxGroupLocked()
	for _, id := range ids {
		next++
		s.partitions[id] = next
	}
}

// Heal removes every partition, putting all nodes back in one group. It does
// not revive downed nodes.
func (s *SimNetwork) Heal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.partitions = make(map[int]int)
}

// SetDown marks a node as crashed (true) or running (false). A downed node's
// messages are neither sent nor delivered.
func (s *SimNetwork) SetDown(id int, down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down[id] = down
}

// SetDropRate changes the message loss probability.
func (s *SimNetwork) SetDropRate(r float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropRate = r
}

// SetDelay changes the one-way latency range.
func (s *SimNetwork) SetDelay(min, max time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.minDelay, s.maxDelay = min, max
}

// Reachable reports whether from can currently deliver to to.
func (s *SimNetwork) Reachable(from, to int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reachableLocked(from, to)
}

// Stats returns a snapshot of message counters.
func (s *SimNetwork) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func (s *SimNetwork) reachableLocked(from, to int) bool {
	if s.closed || s.down[from] || s.down[to] {
		return false
	}
	return s.partitions[from] == s.partitions[to]
}

func (s *SimNetwork) maxGroupLocked() int {
	max := 0
	for _, g := range s.partitions {
		if g > max {
			max = g
		}
	}
	return max
}

// ---------------------------------------------------------------------------
// Delivery
// ---------------------------------------------------------------------------

// prepare performs the send-side checks and returns the delay and target
// handler, or false if the message never left.
func (s *SimNetwork) prepare(from, to int) (time.Duration, raft.RPCHandler, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.stats.Sent++
	if !s.reachableLocked(from, to) {
		s.stats.Blocked++
		return 0, nil, false
	}
	if s.dropRate > 0 && s.rng.Float64() < s.dropRate {
		s.stats.Dropped++
		return 0, nil, false
	}
	h := s.handlers[to]
	if h == nil {
		s.stats.Blocked++
		return 0, nil, false
	}
	return s.delayLocked(), h, true
}

func (s *SimNetwork) delayLocked() time.Duration {
	if s.maxDelay <= s.minDelay {
		return s.minDelay
	}
	return s.minDelay + time.Duration(s.rng.Int63n(int64(s.maxDelay-s.minDelay)))
}

// sleep waits for d, aborting early if the network is closed.
func (s *SimNetwork) sleep(d time.Duration) bool {
	if d <= 0 {
		select {
		case <-s.closeCh:
			return false
		default:
			return true
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-s.closeCh:
		return false
	}
}

// simTransport is one node's view of the network.
type simTransport struct {
	net  *SimNetwork
	from int
}

func (t *simTransport) SendRequestVote(to int, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	var zero raft.RequestVoteReply
	delay, h, ok := t.net.prepare(t.from, to)
	if !ok {
		return zero, raft.ErrUnreachable
	}
	// Flight time out.
	if !t.net.sleep(delay) {
		return zero, raft.ErrUnreachable
	}
	// The partition may have changed while the message was in flight; a
	// message crossing a link that just failed does not arrive.
	if !t.net.Reachable(t.from, to) {
		t.net.countBlocked()
		return zero, raft.ErrUnreachable
	}

	reply := h.HandleRequestVote(args)
	t.net.countDelivered()

	// Flight time back. The reply can be lost independently of the request —
	// which is exactly the case where a vote is granted but never counted.
	if !t.net.sleep(delay) {
		return zero, raft.ErrUnreachable
	}
	if !t.net.Reachable(to, t.from) {
		return zero, raft.ErrUnreachable
	}
	return reply, nil
}

func (t *simTransport) SendAppendEntries(to int, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	var zero raft.AppendEntriesReply
	delay, h, ok := t.net.prepare(t.from, to)
	if !ok {
		return zero, raft.ErrUnreachable
	}
	if !t.net.sleep(delay) {
		return zero, raft.ErrUnreachable
	}
	if !t.net.Reachable(t.from, to) {
		t.net.countBlocked()
		return zero, raft.ErrUnreachable
	}

	reply := h.HandleAppendEntries(args)
	t.net.countDelivered()

	if !t.net.sleep(delay) {
		return zero, raft.ErrUnreachable
	}
	if !t.net.Reachable(to, t.from) {
		return zero, raft.ErrUnreachable
	}
	return reply, nil
}

func (s *SimNetwork) countDelivered() {
	s.mu.Lock()
	s.stats.Delivered++
	s.mu.Unlock()
}

func (s *SimNetwork) countBlocked() {
	s.mu.Lock()
	s.stats.Blocked++
	s.mu.Unlock()
}
