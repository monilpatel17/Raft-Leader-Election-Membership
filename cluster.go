package sim

import (
	"fmt"
	"log"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/example/raft-election/raft"
)

// ClusterOptions configures a simulated cluster.
type ClusterOptions struct {
	// N is the number of nodes, given ids 0..N-1.
	N int
	// Seed drives the network and every node's timeout randomization. Same
	// seed, same run.
	Seed int64

	HeartbeatInterval  time.Duration
	MinElectionTimeout time.Duration
	MaxElectionTimeout time.Duration
	TickInterval       time.Duration

	DropRate           float64
	MinDelay, MaxDelay time.Duration

	// ElectionTimeoutFn, if non-nil, is called once per node at construction to
	// build that node's timeout function. Used to force simultaneous timeouts.
	ElectionTimeoutFn func(id int) func() time.Duration

	// Storage, if non-nil, supplies each node's storage backend. It must return
	// the SAME instance for a given id across restarts, or the node will lose
	// its persistent state. Defaults to a per-id raft.MemoryStorage.
	Storage func(id int) raft.Storage

	// MonitorInterval is how often the safety invariant is sampled.
	MonitorInterval time.Duration

	Logger *log.Logger
}

// Violation records a moment when the safety property was broken.
type Violation struct {
	Term    uint64
	Leaders []int
	At      time.Time
}

func (v Violation) String() string {
	return fmt.Sprintf("SPLIT BRAIN: nodes %v all claim leadership in term %d", v.Leaders, v.Term)
}

// Cluster runs N raft.Nodes over a SimNetwork and continuously audits the
// one-leader-per-term invariant.
type Cluster struct {
	Net  *SimNetwork
	opts ClusterOptions

	mu       sync.Mutex
	nodes    map[int]*raft.Node
	storages map[int]raft.Storage
	crashed  map[int]bool

	violations []Violation
	// firstLeaderAt records when a leader was first observed in each term.
	firstLeaderAt map[uint64]time.Time
	samples       uint64

	monitorStop chan struct{}
	monitorWG   sync.WaitGroup
	stopOnce    sync.Once
}

// NewCluster builds (but does not start) a cluster of N nodes.
func NewCluster(opts ClusterOptions) (*Cluster, error) {
	if opts.N <= 0 {
		return nil, fmt.Errorf("sim: N must be positive")
	}
	if opts.MonitorInterval <= 0 {
		opts.MonitorInterval = time.Millisecond
	}

	net := NewNetwork(Options{
		Seed:     opts.Seed,
		DropRate: opts.DropRate,
		MinDelay: opts.MinDelay,
		MaxDelay: opts.MaxDelay,
	})

	c := &Cluster{
		Net:           net,
		opts:          opts,
		nodes:         make(map[int]*raft.Node, opts.N),
		storages:      make(map[int]raft.Storage, opts.N),
		crashed:       make(map[int]bool, opts.N),
		firstLeaderAt: make(map[uint64]time.Time),
		monitorStop:   make(chan struct{}),
	}

	ids := make([]int, opts.N)
	for i := range ids {
		ids[i] = i
	}
	cfg := raft.NewConfig(ids...)

	for _, id := range ids {
		st := raft.Storage(raft.NewMemoryStorage())
		if opts.Storage != nil {
			st = opts.Storage(id)
		}
		c.storages[id] = st

		n, err := c.build(id, cfg, st)
		if err != nil {
			return nil, err
		}
		c.nodes[id] = n
		net.Register(id, n)
	}
	return c, nil
}

func (c *Cluster) build(id int, cfg raft.Config, st raft.Storage) (*raft.Node, error) {
	var timeoutFn func() time.Duration
	if c.opts.ElectionTimeoutFn != nil {
		timeoutFn = c.opts.ElectionTimeoutFn(id)
	}
	return raft.NewNode(raft.Options{
		ID:                 id,
		Config:             cfg,
		Transport:          c.Net.Transport(id),
		Storage:            st,
		HeartbeatInterval:  c.opts.HeartbeatInterval,
		MinElectionTimeout: c.opts.MinElectionTimeout,
		MaxElectionTimeout: c.opts.MaxElectionTimeout,
		TickInterval:       c.opts.TickInterval,
		ElectionTimeoutFn:  timeoutFn,
		// Per-node stream derived from the cluster seed: reproducible, but the
		// nodes do not all draw identical timeouts.
		Rand:   rand.New(rand.NewSource(c.opts.Seed*1_000_003 + int64(id))),
		Logger: c.opts.Logger,
	})
}

// Start boots every node and the safety monitor.
func (c *Cluster) Start() {
	c.mu.Lock()
	nodes := make([]*raft.Node, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	c.mu.Unlock()

	for _, n := range nodes {
		n.Start()
	}
	c.monitorWG.Add(1)
	go c.monitor()
}

// Stop shuts the cluster down. Idempotent.
func (c *Cluster) Stop() {
	c.stopOnce.Do(func() {
		close(c.monitorStop)
		c.monitorWG.Wait()
		c.Net.Close()
		c.mu.Lock()
		nodes := make([]*raft.Node, 0, len(c.nodes))
		for _, n := range c.nodes {
			nodes = append(nodes, n)
		}
		c.mu.Unlock()
		for _, n := range nodes {
			n.Stop()
		}
	})
}

// ---------------------------------------------------------------------------
// Inspection
// ---------------------------------------------------------------------------

// IDs returns every node id, sorted.
func (c *Cluster) IDs() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]int, 0, len(c.nodes))
	for id := range c.nodes {
		out = append(out, id)
	}
	sort.Ints(out)
	return out
}

// Node returns the current *raft.Node for an id (it changes across restarts).
func (c *Cluster) Node(id int) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// Statuses returns a snapshot of every running node's state.
func (c *Cluster) Statuses() []raft.Status {
	c.mu.Lock()
	nodes := make([]*raft.Node, 0, len(c.nodes))
	ids := make([]int, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		if !c.crashed[id] {
			nodes = append(nodes, c.nodes[id])
		}
	}
	c.mu.Unlock()

	out := make([]raft.Status, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, n.Status())
	}
	return out
}

// Leaders returns every running node that currently believes it is leader.
//
// More than one entry is NOT automatically a bug: an old leader isolated in a
// minority partition still thinks it leads *its own, older* term until it can
// talk to someone again. The invariant is per-term, not global.
func (c *Cluster) Leaders() []raft.Status {
	var out []raft.Status
	for _, s := range c.Statuses() {
		if s.Role == raft.Leader {
			out = append(out, s)
		}
	}
	return out
}

// LeadersAmong returns the leaders restricted to a subset of ids.
func (c *Cluster) LeadersAmong(ids []int) []raft.Status {
	want := make(map[int]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	var out []raft.Status
	for _, s := range c.Leaders() {
		if want[s.ID] {
			out = append(out, s)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// The safety invariant
// ---------------------------------------------------------------------------

// CheckInvariant asserts the one property this whole project exists to
// guarantee: at no point do two nodes both believe they are leader in the same
// term. Returns nil when the cluster is safe.
func (c *Cluster) CheckInvariant() error {
	byTerm := map[uint64][]int{}
	for _, s := range c.Statuses() {
		if s.Role == raft.Leader {
			byTerm[s.Term] = append(byTerm[s.Term], s.ID)
		}
	}
	for term, leaders := range byTerm {
		if len(leaders) > 1 {
			sort.Ints(leaders)
			v := Violation{Term: term, Leaders: leaders, At: time.Now()}
			c.recordViolation(v)
			return fmt.Errorf("%s", v)
		}
	}
	return nil
}

func (c *Cluster) recordViolation(v Violation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, existing := range c.violations {
		if existing.Term == v.Term {
			return // one report per term is enough
		}
	}
	c.violations = append(c.violations, v)
}

// Violations returns every safety violation the monitor has seen.
func (c *Cluster) Violations() []Violation {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Violation, len(c.violations))
	copy(out, c.violations)
	return out
}

// Samples reports how many times the monitor has audited the invariant.
func (c *Cluster) Samples() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.samples
}

// FirstLeaderAt reports when a leader was first observed in the given term.
func (c *Cluster) FirstLeaderAt(term uint64) (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.firstLeaderAt[term]
	return t, ok
}

// monitor samples the invariant continuously, not just after mutations, so a
// violation lasting a few milliseconds mid-election still gets caught.
func (c *Cluster) monitor() {
	defer c.monitorWG.Done()
	ticker := time.NewTicker(c.opts.MonitorInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.monitorStop:
			return
		case now := <-ticker.C:
			byTerm := map[uint64][]int{}
			for _, s := range c.Statuses() {
				if s.Role == raft.Leader {
					byTerm[s.Term] = append(byTerm[s.Term], s.ID)
				}
			}
			c.mu.Lock()
			c.samples++
			for term, leaders := range byTerm {
				if _, seen := c.firstLeaderAt[term]; !seen {
					c.firstLeaderAt[term] = now
				}
				if len(leaders) > 1 {
					sort.Ints(leaders)
					dup := append([]int(nil), leaders...)
					c.mu.Unlock()
					c.recordViolation(Violation{Term: term, Leaders: dup, At: now})
					c.mu.Lock()
				}
			}
			c.mu.Unlock()
		}
	}
}

// ---------------------------------------------------------------------------
// Waiting helpers
// ---------------------------------------------------------------------------

const pollInterval = 200 * time.Microsecond

// WaitForLeader waits until exactly one running node claims leadership.
func (c *Cluster) WaitForLeader(timeout time.Duration) (raft.Status, error) {
	return c.WaitForLeaderAmong(c.IDs(), timeout)
}

// WaitForLeaderAmong waits until exactly one node in ids claims leadership.
func (c *Cluster) WaitForLeaderAmong(ids []int, timeout time.Duration) (raft.Status, error) {
	deadline := time.Now().Add(timeout)
	var last []raft.Status
	for time.Now().Before(deadline) {
		last = c.LeadersAmong(ids)
		if len(last) == 1 {
			return last[0], nil
		}
		time.Sleep(pollInterval)
	}
	return raft.Status{}, fmt.Errorf("no unique leader among %v within %v (saw %d leaders: %v)",
		ids, timeout, len(last), last)
}

// WaitForEstablishedLeader waits for a leader in ids that has actually asserted
// itself: a majority of ids agree on its identity and term. This is the
// definition used for failover-latency measurements — "elected AND sending
// heartbeats", not merely "flipped its own role field".
func (c *Cluster) WaitForEstablishedLeader(ids []int, timeout time.Duration) (raft.Status, error) {
	deadline := time.Now().Add(timeout)
	majority := len(ids)/2 + 1
	want := make(map[int]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	for time.Now().Before(deadline) {
		statuses := c.Statuses()
		var leader raft.Status
		leaders := 0
		for _, s := range statuses {
			if want[s.ID] && s.Role == raft.Leader {
				leaders++
				leader = s
			}
		}
		if leaders == 1 {
			acks := 0
			for _, s := range statuses {
				if want[s.ID] && s.LeaderID == leader.ID && s.Term == leader.Term {
					acks++
				}
			}
			if acks >= majority {
				return leader, nil
			}
		}
		time.Sleep(pollInterval)
	}
	return raft.Status{}, fmt.Errorf("no established leader among %v within %v", ids, timeout)
}

// ExpectNoLeader watches ids for the whole of d and fails if any of them ever
// becomes leader. Used for the minority side of a partition.
func (c *Cluster) ExpectNoLeader(ids []int, d time.Duration) error {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if ls := c.LeadersAmong(ids); len(ls) > 0 {
			return fmt.Errorf("minority side %v elected a leader: %v", ids, ls)
		}
		time.Sleep(pollInterval)
	}
	return nil
}

// WaitFor polls cond until it is true or the timeout expires.
func (c *Cluster) WaitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(pollInterval)
	}
	return cond()
}

// ---------------------------------------------------------------------------
// Failure injection at the node level
// ---------------------------------------------------------------------------

// Crash stops a node and cuts it off the network. Its storage is retained, so
// Restart brings back a node that remembers its term and vote.
func (c *Cluster) Crash(id int) {
	c.mu.Lock()
	n := c.nodes[id]
	c.crashed[id] = true
	c.mu.Unlock()

	c.Net.SetDown(id, true)
	if n != nil {
		n.Stop()
	}
}

// Restart rebuilds a crashed node from its persisted state and starts it. The
// new node always comes up as a Follower, whatever it was before.
func (c *Cluster) Restart(id int) error {
	c.mu.Lock()
	st := c.storages[id]
	ids := make([]int, 0, len(c.nodes))
	for nid := range c.nodes {
		ids = append(ids, nid)
	}
	c.mu.Unlock()
	sort.Ints(ids)

	n, err := c.build(id, raft.NewConfig(ids...), st)
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.nodes[id] = n
	c.crashed[id] = false
	c.mu.Unlock()

	c.Net.Register(id, n)
	c.Net.SetDown(id, false)
	n.Start()
	return nil
}

// Storage exposes a node's storage backend (for restart-behaviour tests).
func (c *Cluster) Storage(id int) raft.Storage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.storages[id]
}

// Dump renders the cluster state, handy in test failure messages.
func (c *Cluster) Dump() string {
	out := ""
	for _, s := range c.Statuses() {
		out += "  " + s.String() + "\n"
	}
	return out
}
