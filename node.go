package raft

import (
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"
)

// Defaults. The invariant that matters: heartbeatInterval must sit well below
// MinElectionTimeout so a healthy leader always refreshes followers before they
// time out. 50ms vs 150ms leaves room for two lost heartbeats.
const (
	DefaultHeartbeatInterval  = 50 * time.Millisecond
	DefaultMinElectionTimeout = 150 * time.Millisecond
	DefaultMaxElectionTimeout = 300 * time.Millisecond
	DefaultTickInterval       = 5 * time.Millisecond
)

// Options configures a Node.
type Options struct {
	// ID is this node's peer id. Must be a member of Config to campaign.
	ID int
	// Config is the cluster membership.
	Config Config
	// Transport sends RPCs to peers. Required.
	Transport Transport
	// Storage persists currentTerm and votedFor. Required.
	Storage Storage

	HeartbeatInterval  time.Duration
	MinElectionTimeout time.Duration
	MaxElectionTimeout time.Duration
	// TickInterval is the main loop's granularity. Smaller means timers fire
	// closer to their deadline at the cost of more wakeups.
	TickInterval time.Duration

	// ElectionTimeoutFn overrides randomized timeout selection entirely. The
	// fault harness uses it to force simultaneous timeouts (scenario 5) and to
	// make failures reproducible.
	ElectionTimeoutFn func() time.Duration

	// Rand seeds timeout randomization. Nil means a fresh source seeded from
	// the node id and the clock. Provide one for reproducible runs.
	Rand *rand.Rand

	// Logger, if non-nil, receives a line for every significant transition.
	Logger *log.Logger

	// ShutdownGrace bounds how long Stop waits for in-flight RPC goroutines.
	ShutdownGrace time.Duration
}

// Metrics are cheap counters for the benchmark and for eyeballing behaviour.
type Metrics struct {
	ElectionsStarted uint64
	LeadershipsWon   uint64
	StepDowns        uint64
	VotesGranted     uint64
	VotesRefused     uint64
	HeartbeatsSent   uint64
	RPCsFailed       uint64
}

// Node is a single Raft server: role, term, and the timers that drive them.
//
// All mutable state is guarded by mu. The cardinal concurrency rule in this
// file: never hold mu while calling into the Transport. Every outbound RPC is
// launched on its own goroutine after the lock is released, so an RPC that
// re-enters another node's handler can never deadlock against us.
type Node struct {
	mu sync.Mutex

	id        int
	cfg       Config
	transport Transport
	storage   Storage
	logger    *log.Logger

	// --- persistent state (durable before any RPC reply that changed it) ---
	currentTerm uint64
	votedFor    int

	// --- volatile state ---
	role     Role
	leaderID int
	votes    map[int]bool // votes received in the current election

	// --- timers ---
	electionDeadline time.Time
	nextHeartbeat    time.Time
	leaderSince      time.Time

	heartbeatInterval time.Duration
	minTimeout        time.Duration
	maxTimeout        time.Duration
	tickInterval      time.Duration
	timeoutFn         func() time.Duration
	rng               *rand.Rand

	metrics Metrics

	// --- lifecycle ---
	started  bool
	stopped  bool
	stopCh   chan struct{}
	stopOnce sync.Once
	loopWG   sync.WaitGroup
	rpcWG    sync.WaitGroup
	grace    time.Duration
}

// NewNode builds a node and loads any persisted term/vote from Storage. The
// node starts as a Follower — always, even if it was a leader before the
// restart. Leadership is never recovered from disk; it must be re-won.
func NewNode(opts Options) (*Node, error) {
	if opts.Transport == nil {
		return nil, fmt.Errorf("raft: Options.Transport is required")
	}
	if opts.Storage == nil {
		return nil, fmt.Errorf("raft: Options.Storage is required")
	}
	if opts.Config.Size() == 0 {
		return nil, fmt.Errorf("raft: Options.Config has no members")
	}

	n := &Node{
		id:                opts.ID,
		cfg:               opts.Config.Clone(),
		transport:         opts.Transport,
		storage:           opts.Storage,
		logger:            opts.Logger,
		role:              Follower,
		leaderID:          NoVote,
		votedFor:          NoVote,
		heartbeatInterval: orDuration(opts.HeartbeatInterval, DefaultHeartbeatInterval),
		minTimeout:        orDuration(opts.MinElectionTimeout, DefaultMinElectionTimeout),
		maxTimeout:        orDuration(opts.MaxElectionTimeout, DefaultMaxElectionTimeout),
		tickInterval:      orDuration(opts.TickInterval, DefaultTickInterval),
		timeoutFn:         opts.ElectionTimeoutFn,
		rng:               opts.Rand,
		grace:             orDuration(opts.ShutdownGrace, 2*time.Second),
		stopCh:            make(chan struct{}),
		votes:             make(map[int]bool),
	}
	if n.maxTimeout < n.minTimeout {
		return nil, fmt.Errorf("raft: MaxElectionTimeout (%v) < MinElectionTimeout (%v)",
			n.maxTimeout, n.minTimeout)
	}
	if n.heartbeatInterval >= n.minTimeout {
		return nil, fmt.Errorf("raft: HeartbeatInterval (%v) must be well below "+
			"MinElectionTimeout (%v) or a healthy leader will be voted out",
			n.heartbeatInterval, n.minTimeout)
	}
	if n.rng == nil {
		n.rng = rand.New(rand.NewSource(time.Now().UnixNano() + int64(opts.ID)*7919))
	}

	state, found, err := n.storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load persistent state: %w", err)
	}
	if found {
		n.currentTerm = state.CurrentTerm
		n.votedFor = state.VotedFor
		n.logf("recovered persistent state: term=%d votedFor=%d", n.currentTerm, n.votedFor)
	}
	n.resetElectionTimerLocked()
	return n, nil
}

// Start launches the main loop.
func (n *Node) Start() {
	n.mu.Lock()
	if n.started || n.stopped {
		n.mu.Unlock()
		return
	}
	n.started = true
	n.resetElectionTimerLocked() // don't count time spent sitting in NewNode
	n.mu.Unlock()

	n.loopWG.Add(1)
	go n.run()
}

// Stop halts the node. It is idempotent and safe to call from any goroutine.
// In-flight RPC goroutines are given ShutdownGrace to drain; any that outlive
// it are harmless because every one of them re-checks `stopped` under the lock
// before touching state.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.stopped = true
		n.mu.Unlock()
		close(n.stopCh)
	})
	n.loopWG.Wait()
	waitTimeout(&n.rpcWG, n.grace)
}

func (n *Node) run() {
	defer n.loopWG.Done()
	ticker := time.NewTicker(n.tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.tick()
		}
	}
}

// tick is the whole clock of the algorithm: leaders send heartbeats, everyone
// else watches for the election deadline.
func (n *Node) tick() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	now := time.Now()
	var (
		callElection bool
		beat         bool
		args         AppendEntriesArgs
		peers        []int
	)
	if n.role == Leader {
		if !now.Before(n.nextHeartbeat) {
			n.nextHeartbeat = now.Add(n.heartbeatInterval)
			beat = true
			args = AppendEntriesArgs{Term: n.currentTerm, LeaderID: n.id}
			peers = n.cfg.Others(n.id)
		}
	} else if !now.Before(n.electionDeadline) {
		callElection = true
	}
	n.mu.Unlock()

	switch {
	case callElection:
		n.startElection()
	case beat:
		n.broadcastHeartbeat(peers, args)
	}
}

// ---------------------------------------------------------------------------
// The universal term rule (§4) — applied on EVERY incoming RPC and reply,
// before anything else.
// ---------------------------------------------------------------------------

// observeTermLocked implements the rule that makes the whole algorithm safe:
//
//	if rpc.Term > currentTerm:
//	    currentTerm = rpc.Term
//	    votedFor = null
//	    role = Follower
//
// It returns true if we stepped down. A leader or candidate from an older term
// must never keep acting once it has seen a newer one.
func (n *Node) observeTermLocked(term uint64) bool {
	if term <= n.currentTerm {
		return false
	}
	was := n.role
	n.currentTerm = term
	n.votedFor = NoVote
	n.leaderID = NoVote
	n.role = Follower
	n.votes = make(map[int]bool)
	n.persistLocked()
	if was != Follower {
		n.metrics.StepDowns++
		n.logf("stepping down from %s: observed higher term %d", was, term)
	}
	return true
}

// becomeFollowerLocked reverts to follower without necessarily advancing the
// term (used when a candidate discovers a current-term leader, and when a
// leader removes itself from the config).
func (n *Node) becomeFollowerLocked(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = NoVote
		n.persistLocked()
	}
	if n.role != Follower {
		n.metrics.StepDowns++
		n.logf("reverting to follower in term %d", n.currentTerm)
	}
	n.role = Follower
	n.votes = make(map[int]bool)
}

// persistLocked writes currentTerm and votedFor durably. Callers invoke it
// BEFORE replying to any RPC that changed either field — that ordering is what
// prevents the double-vote-across-restart bug.
func (n *Node) persistLocked() {
	if err := n.storage.Save(PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
	}); err != nil {
		// A node that cannot persist cannot safely participate. Log loudly;
		// a production build would halt the node here.
		n.logf("FATAL: failed to persist state: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Introspection
// ---------------------------------------------------------------------------

// Status returns a snapshot of the node's externally visible state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:            n.id,
		Role:          n.role,
		Term:          n.currentTerm,
		VotedFor:      n.votedFor,
		LeaderID:      n.leaderID,
		Stopped:       n.stopped,
		ConfigVersion: n.cfg.Version,
	}
}

// ID returns the node's peer id.
func (n *Node) ID() int { return n.id }

// Metrics returns a copy of the node's counters.
func (n *Node) Metrics() Metrics {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.metrics
}

// LeaderSince reports when this node most recently became leader. Zero if it
// is not currently leader.
func (n *Node) LeaderSince() time.Time {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return time.Time{}
	}
	return n.leaderSince
}

func (n *Node) logf(format string, args ...any) {
	if n.logger == nil {
		return
	}
	n.logger.Printf("[node %d term %d %s] %s", n.id, n.currentTerm, n.role,
		fmt.Sprintf(format, args...))
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

func orDuration(v, def time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return v
}

func waitTimeout(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}
