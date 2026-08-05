package raftelection

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/example/raft-election/raft"
	"github.com/example/raft-election/sim"
)

// ---------------------------------------------------------------------------
// Scenario 2: leader failure
// ---------------------------------------------------------------------------

// Kill the leader outright. The four survivors are still a majority of the
// five-node configuration, so they must elect a new leader in a higher term.
func TestLeaderCrashTriggersFailover(t *testing.T) {
	c := newCluster(t, fastOpts(5, 10))

	old, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no initial leader:\n%s", c.Dump())
	}

	survivors := others(c.IDs(), old.ID)
	c.Crash(old.ID)

	fresh, err := c.WaitForEstablishedLeader(survivors, 3*time.Second)
	if err != nil {
		t.Fatalf("survivors never elected a new leader: %v\n%s", err, c.Dump())
	}
	t.Logf("failover: node %d (term %d) -> node %d (term %d)",
		old.ID, old.Term, fresh.ID, fresh.Term)

	if fresh.ID == old.ID {
		t.Fatalf("the crashed node %d came back as leader", old.ID)
	}
	if fresh.Term <= old.Term {
		t.Errorf("new leader's term %d must exceed the old term %d", fresh.Term, old.Term)
	}
	if err := c.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// Isolate the leader instead of killing it. This is the subtler case: the old
// leader is still running and still *believes* it leads, because it has heard
// nothing to the contrary. That is not a violation — its term is stale. The
// invariant is one leader per TERM, not one leader in the universe.
//
// (An isolated leader keeping the title until it can talk again is why real
// deployments add CheckQuorum / leader leases. See LIMITATIONS in the README.)
func TestIsolatedLeaderNeverWinsANewTerm(t *testing.T) {
	c := newCluster(t, fastOpts(5, 11))

	old, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no initial leader:\n%s", c.Dump())
	}
	survivors := others(c.IDs(), old.ID)

	c.Net.Isolate(old.ID)

	fresh, err := c.WaitForEstablishedLeader(survivors, 3*time.Second)
	if err != nil {
		t.Fatalf("majority never elected a new leader: %v\n%s", err, c.Dump())
	}
	if fresh.Term <= old.Term {
		t.Errorf("new term %d does not exceed old term %d", fresh.Term, old.Term)
	}

	// Watch the isolated node for a while: it may keep the title in its own
	// stale term, but it must never advance into the new leader's term as a
	// leader, and it can never win anything with a majority of one.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		s := c.Node(old.ID).Status()
		if s.Role == raft.Leader && s.Term >= fresh.Term {
			t.Fatalf("isolated node %d claims leadership in term %d, colliding with leader %d",
				s.ID, s.Term, fresh.ID)
		}
		if err := c.CheckInvariant(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Reconnect it: the moment it exchanges an RPC with anyone it learns of the
	// higher term and steps down.
	c.Net.Heal()
	ok := c.WaitFor(2*time.Second, func() bool {
		s := c.Node(old.ID).Status()
		return s.Role == raft.Follower && s.Term >= fresh.Term
	})
	if !ok {
		t.Fatalf("reconnected old leader did not step down:\n%s", c.Dump())
	}
	t.Logf("old leader %d stepped down on reconnect and adopted term %d",
		old.ID, c.Node(old.ID).Status().Term)
}

// ---------------------------------------------------------------------------
// Scenario 3: split-brain prevention — the money test
// ---------------------------------------------------------------------------

// Partition {A,B} | {C,D,E} with the leader on the majority side.
// The minority is two nodes; a majority of five is three; therefore the
// minority mathematically cannot elect anyone, no matter how long it campaigns.
func TestSplitBrainPrevention(t *testing.T) {
	c := newCluster(t, fastOpts(5, 12))

	leader, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no initial leader:\n%s", c.Dump())
	}

	// Build a minority of two that excludes the leader.
	rest := others(c.IDs(), leader.ID)
	minority := []int{rest[0], rest[1]}
	majority := []int{leader.ID, rest[2], rest[3]}

	c.Net.Partition(minority, majority)
	if err := c.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
	t.Logf("partitioned: minority %v | majority %v (leader %d)", minority, majority, leader.ID)

	// The minority campaigns and burns through terms, but never wins.
	if err := c.ExpectNoLeader(minority, 1500*time.Millisecond); err != nil {
		t.Fatalf("SAFETY VIOLATION: %v\n%s", err, c.Dump())
	}

	// The majority still has exactly one leader.
	if ls := c.LeadersAmong(majority); len(ls) != 1 {
		t.Fatalf("majority side has %d leaders, want 1: %v\n%s", len(ls), ls, c.Dump())
	}

	// The minority did in fact try — otherwise this test proves nothing.
	for _, id := range minority {
		if got := c.Node(id).Metrics().ElectionsStarted; got == 0 {
			t.Errorf("minority node %d never even attempted an election; "+
				"the test did not exercise the scenario", id)
		} else {
			t.Logf("minority node %d started %d elections, won 0 (term reached %d)",
				id, got, c.Node(id).Status().Term)
		}
	}
	if err := c.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// The same partition, but the old leader is trapped in the minority. Two nodes
// now simultaneously believe they are leader — in DIFFERENT terms. This is
// legal Raft and precisely why the safety property is worded per-term.
func TestPartitionedLeaderCoexistsOnlyInAnOlderTerm(t *testing.T) {
	c := newCluster(t, fastOpts(5, 13))

	old, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no initial leader:\n%s", c.Dump())
	}
	rest := others(c.IDs(), old.ID)
	minority := []int{old.ID, rest[0]}
	majority := []int{rest[1], rest[2], rest[3]}

	c.Net.Partition(minority, majority)

	fresh, err := c.WaitForEstablishedLeader(majority, 3*time.Second)
	if err != nil {
		t.Fatalf("majority never elected: %v\n%s", err, c.Dump())
	}
	t.Logf("old leader %d still claims term %d; new leader %d holds term %d",
		old.ID, old.Term, fresh.ID, fresh.Term)

	if fresh.Term <= old.Term {
		t.Fatalf("new leader term %d must be higher than %d", fresh.Term, old.Term)
	}

	// Continuously verify that no two nodes claim the SAME term.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if err := c.CheckInvariant(); err != nil {
			t.Fatalf("%v\n%s", err, c.Dump())
		}
		for _, s := range c.LeadersAmong(minority) {
			if s.Term >= fresh.Term {
				t.Fatalf("minority node %d claims leadership in term %d", s.ID, s.Term)
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// Scenario 4: heal and converge
// ---------------------------------------------------------------------------

// After the partition is removed the cluster must settle on exactly one leader
// with every node agreeing on the term.
//
// Note which way the convergence runs: the minority spent the partition
// incrementing its term on every failed election, so when the link returns it
// holds the HIGHEST term. Its next RequestVote deposes the perfectly healthy
// majority leader. Safety is never violated, but a rejoining minority node
// disrupting a working leader is exactly the problem Raft's PreVote extension
// solves. See LIMITATIONS.
func TestHealAndConverge(t *testing.T) {
	c := newCluster(t, fastOpts(5, 14))

	leader, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no initial leader:\n%s", c.Dump())
	}
	rest := others(c.IDs(), leader.ID)
	minority := []int{rest[0], rest[1]}
	majority := []int{leader.ID, rest[2], rest[3]}

	c.Net.Partition(minority, majority)
	time.Sleep(1200 * time.Millisecond) // let the minority inflate its term

	minTermBefore := c.Node(minority[0]).Status().Term
	majTermBefore := c.Node(majority[0]).Status().Term
	t.Logf("before heal: minority term %d, majority term %d", minTermBefore, majTermBefore)

	c.Net.Heal()

	// Converge: exactly one leader, and all five nodes agree on term + identity.
	var final raft.Status
	ok := c.WaitFor(5*time.Second, func() bool {
		ls := c.Leaders()
		if len(ls) != 1 {
			return false
		}
		for _, s := range c.Statuses() {
			if s.Term != ls[0].Term || s.LeaderID != ls[0].ID {
				return false
			}
		}
		final = ls[0]
		return true
	})
	if !ok {
		t.Fatalf("cluster did not converge after healing:\n%s", c.Dump())
	}
	t.Logf("converged on leader %d in term %d", final.ID, final.Term)

	if final.Term < minTermBefore {
		t.Errorf("final term %d is below the minority's pre-heal term %d; "+
			"someone reused an old term", final.Term, minTermBefore)
	}
	if err := c.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// Scenario 5: split votes
// ---------------------------------------------------------------------------

// A deterministic split vote: in a 4-node cluster two candidates each collect
// exactly 2 votes. Majority is 3, so neither wins and the term produces no
// leader at all. This is the failure mode randomized timeouts exist to make
// rare.
func TestSplitVoteProducesNoLeader(t *testing.T) {
	const n = 4
	ids := []int{0, 1, 2, 3}
	nodes := make([]*raft.Node, n)
	for i := range nodes {
		node, err := raft.NewNode(raft.Options{
			ID:        i,
			Config:    raft.NewConfig(ids...),
			Transport: nopTransport{},
			Storage:   raft.NewMemoryStorage(),
		})
		if err != nil {
			t.Fatalf("build node %d: %v", i, err)
		}
		nodes[i] = node
	}

	// Candidate 0 wins its own vote plus node 2's. Candidate 1 wins its own
	// vote plus node 3's. Each self-vote is implied by the candidate having
	// voted for itself, which we model by having it refuse everyone else.
	votesFor0 := 1 + boolToInt(nodes[2].HandleRequestVote(
		raft.RequestVoteArgs{Term: 1, CandidateID: 0}).VoteGranted)
	votesFor1 := 1 + boolToInt(nodes[3].HandleRequestVote(
		raft.RequestVoteArgs{Term: 1, CandidateID: 1}).VoteGranted)

	// Now each asks the node that already voted for its rival.
	if nodes[3].HandleRequestVote(raft.RequestVoteArgs{Term: 1, CandidateID: 0}).VoteGranted {
		t.Fatal("node 3 voted twice in term 1")
	}
	if nodes[2].HandleRequestVote(raft.RequestVoteArgs{Term: 1, CandidateID: 1}).VoteGranted {
		t.Fatal("node 2 voted twice in term 1")
	}

	majority := raft.NewConfig(ids...).Majority()
	if votesFor0 >= majority || votesFor1 >= majority {
		t.Fatalf("expected a split: got %d and %d votes, majority is %d",
			votesFor0, votesFor1, majority)
	}
	t.Logf("split vote: candidate 0 has %d, candidate 1 has %d, majority is %d — "+
		"term 1 elects nobody", votesFor0, votesFor1, majority)
}

// lockstepTimeouts hands every node the SAME election timeout for its first
// `rounds` timers, deliberately synchronising them into split votes, then lets
// randomization take over. This is the livelock-versus-randomization
// experiment run as a test.
func lockstepTimeouts(rounds int, fixed, min, max time.Duration, seed int64) func(int) func() time.Duration {
	return func(id int) func() time.Duration {
		var mu sync.Mutex
		rng := rand.New(rand.NewSource(seed*7919 + int64(id)))
		calls := 0
		return func() time.Duration {
			mu.Lock()
			defer mu.Unlock()
			calls++
			if calls <= rounds {
				return fixed
			}
			return min + time.Duration(rng.Int63n(int64(max-min)))
		}
	}
}

func TestRepeatedSplitVotesStillConverge(t *testing.T) {
	opts := fastOpts(5, 15)
	opts.MinDelay, opts.MaxDelay = 0, time.Millisecond // tight timing => real collisions
	opts.TickInterval = time.Millisecond
	opts.ElectionTimeoutFn = lockstepTimeouts(4, 150*time.Millisecond,
		150*time.Millisecond, 300*time.Millisecond, 15)

	c := newCluster(t, opts)

	leader, err := c.WaitForEstablishedLeader(c.IDs(), 5*time.Second)
	if err != nil {
		t.Fatalf("randomized backoff failed to break the split-vote livelock: %v\n%s",
			err, c.Dump())
	}

	total := uint64(0)
	for _, id := range c.IDs() {
		total += c.Node(id).Metrics().ElectionsStarted
	}
	t.Logf("converged on leader %d in term %d after %d total election attempts "+
		"across %d nodes", leader.ID, leader.Term, total, len(c.IDs()))

	if leader.Term > 25 {
		t.Errorf("took %d terms to converge; randomization is not doing its job", leader.Term)
	}
	if err := c.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// Seeded chaos — the headline safety claim
// ---------------------------------------------------------------------------

func chaosOpts(seed int64) sim.ClusterOptions {
	return sim.ClusterOptions{
		N:                  5,
		Seed:               seed,
		HeartbeatInterval:  20 * time.Millisecond,
		MinElectionTimeout: 60 * time.Millisecond,
		MaxElectionTimeout: 120 * time.Millisecond,
		TickInterval:       2 * time.Millisecond,
		DropRate:           0.05,
		MinDelay:           0,
		MaxDelay:           3 * time.Millisecond,
		MonitorInterval:    time.Millisecond,
	}
}

// TestSeededChaosNoSplitBrain is the correctness headline: many independent
// seeds, each subjecting a 5-node cluster to a random sequence of partitions,
// heals, crashes, restarts, and message loss, with the one-leader-per-term
// invariant audited every millisecond throughout.
//
// Any failure is reproducible: the seed is printed with the violation.
func TestSeededChaosNoSplitBrain(t *testing.T) {
	seeds := 24
	if testing.Short() {
		seeds = 6
	}

	var (
		totalSamples uint64
		violations   int
	)

	for s := 0; s < seeds; s++ {
		seed := int64(1000 + s)
		t.Run(seedName(seed), func(t *testing.T) {
			c, err := sim.NewCluster(chaosOpts(seed))
			if err != nil {
				t.Fatalf("build cluster: %v", err)
			}
			c.Start()
			defer c.Stop()

			rng := rand.New(rand.NewSource(seed))
			ids := c.IDs()
			crashed := map[int]bool{}

			// Let an initial leader emerge before the chaos starts.
			if _, err := c.WaitForLeader(2 * time.Second); err != nil {
				t.Fatalf("seed %d: no initial leader:\n%s", seed, c.Dump())
			}

			for step := 0; step < 12; step++ {
				switch rng.Intn(6) {
				case 0: // random two-way split
					perm := rng.Perm(len(ids))
					cut := 1 + rng.Intn(len(ids)-1)
					var a, b []int
					for i, p := range perm {
						if i < cut {
							a = append(a, ids[p])
						} else {
							b = append(b, ids[p])
						}
					}
					c.Net.Partition(a, b)
				case 1: // isolate one node
					c.Net.Isolate(ids[rng.Intn(len(ids))])
				case 2: // heal
					c.Net.Heal()
				case 3: // crash, never below a bare majority of survivors
					if len(crashed) < 2 {
						victim := ids[rng.Intn(len(ids))]
						if !crashed[victim] {
							crashed[victim] = true
							c.Crash(victim)
						}
					}
				case 4: // restart something crashed
					for id := range crashed {
						delete(crashed, id)
						if err := c.Restart(id); err != nil {
							t.Fatalf("seed %d: restart %d: %v", seed, id, err)
						}
						break
					}
				case 5: // vary loss
					c.Net.SetDropRate(rng.Float64() * 0.3)
				}

				// Assert immediately after every mutation, in addition to the
				// background monitor.
				if err := c.CheckInvariant(); err != nil {
					t.Fatalf("seed %d step %d: %v\n%s", seed, step, err, c.Dump())
				}
				time.Sleep(time.Duration(20+rng.Intn(60)) * time.Millisecond)
			}

			// Restore a healthy cluster and require liveness: consensus must
			// not merely be safe, it must come back.
			c.Net.Heal()
			c.Net.SetDropRate(0)
			for id := range crashed {
				if err := c.Restart(id); err != nil {
					t.Fatalf("seed %d: final restart %d: %v", seed, id, err)
				}
			}
			if _, err := c.WaitForEstablishedLeader(ids, 5*time.Second); err != nil {
				t.Fatalf("seed %d: cluster never recovered after healing: %v\n%s",
					seed, err, c.Dump())
			}

			if vs := c.Violations(); len(vs) > 0 {
				violations += len(vs)
				for _, v := range vs {
					t.Errorf("seed %d: %s", seed, v)
				}
			}
			totalSamples += c.Samples()
		})
	}

	t.Logf("SAFETY RUN: %d seeded chaos scenarios, %d invariant samples, %d split-brain events",
		seeds, totalSamples, violations)
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func others(ids []int, except int) []int {
	out := make([]int, 0, len(ids))
	for _, id := range ids {
		if id != except {
			out = append(out, id)
		}
	}
	return out
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func seedName(seed int64) string {
	return "seed_" + itoa(seed)
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [24]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
