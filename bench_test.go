package raftelection

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/example/raft-election/raft"
	"github.com/example/raft-election/sim"
)

// ---------------------------------------------------------------------------
// Failover latency
// ---------------------------------------------------------------------------

// TestFailoverLatency kills the leader repeatedly and measures how long the
// cluster takes to establish a replacement.
//
// "Established" means more than "some node flipped its own role field": we wait
// until exactly one survivor claims leadership AND a majority of survivors have
// received a heartbeat naming it in that term. That is the first moment the
// cluster is actually usable again.
//
// The floor on this number is structural, not an implementation detail — and
// it is NOT the minimum election timeout, which is the tempting wrong answer.
// A follower's timer is reset by every heartbeat, so at the instant the leader
// dies the timer has already been running for up to one heartbeat interval.
// The earliest possible detection is therefore:
//
//	MinElectionTimeout - HeartbeatInterval  =  150ms - 50ms  =  100ms
//
// plus one RequestVote round trip to actually collect a majority. Measured
// minima land just above that bound, which is the sanity check below.
// Anything much above MaxElectionTimeout + a round trip means elections are
// failing and being retried.
func TestFailoverLatency(t *testing.T) {
	trials := 30
	if testing.Short() {
		trials = 5
	}

	opts := fastOpts(5, 900)
	c := newCluster(t, opts)

	if _, err := c.WaitForEstablishedLeader(c.IDs(), 3*time.Second); err != nil {
		t.Fatalf("no initial leader: %v\n%s", err, c.Dump())
	}

	samples := make([]time.Duration, 0, trials)
	for i := 0; i < trials; i++ {
		leader, err := c.WaitForEstablishedLeader(c.IDs(), 5*time.Second)
		if err != nil {
			t.Fatalf("trial %d: cluster unhealthy before kill: %v\n%s", i, err, c.Dump())
		}
		survivors := others(c.IDs(), leader.ID)

		start := time.Now()
		c.Crash(leader.ID)

		fresh, err := c.WaitForEstablishedLeader(survivors, 5*time.Second)
		if err != nil {
			t.Fatalf("trial %d: no failover: %v\n%s", i, err, c.Dump())
		}
		samples = append(samples, time.Since(start))

		if fresh.Term <= leader.Term {
			t.Errorf("trial %d: term did not advance (%d -> %d)", i, leader.Term, fresh.Term)
		}

		// Restore the full cluster before the next trial.
		if err := c.Restart(leader.ID); err != nil {
			t.Fatalf("trial %d: restart: %v", i, err)
		}
		if !c.WaitFor(3*time.Second, func() bool {
			return c.Node(leader.ID).Status().LeaderID != raft.NoVote
		}) {
			t.Fatalf("trial %d: restarted node never rejoined\n%s", i, c.Dump())
		}
	}

	s := summarize(samples)
	t.Logf("FAILOVER LATENCY over %d trials (5 nodes, heartbeat %v, election timeout %v-%v):",
		trials, opts.HeartbeatInterval, opts.MinElectionTimeout, opts.MaxElectionTimeout)
	t.Logf("  %s", s)

	floor := opts.MinElectionTimeout - opts.HeartbeatInterval
	if s.Min < floor {
		t.Errorf("failover in %v beat the structural floor of %v "+
			"(MinElectionTimeout %v - HeartbeatInterval %v); no follower could have "+
			"waited out its timer",
			s.Min, floor, opts.MinElectionTimeout, opts.HeartbeatInterval)
	}
	t.Logf("  structural floor is %v (MinElectionTimeout %v - HeartbeatInterval %v); "+
		"measured minimum %v", floor, opts.MinElectionTimeout, opts.HeartbeatInterval, round(s.Min))
	// Generous ceiling: a couple of retried elections is acceptable, a broken
	// implementation is not.
	if ceiling := 6 * opts.MaxElectionTimeout; s.P99 > ceiling {
		t.Errorf("p99 failover %v exceeds %v; elections are repeatedly failing", s.P99, ceiling)
	}
	if err := c.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// Election rounds under forced split votes
// ---------------------------------------------------------------------------

// TestElectionRoundsUnderSplitVotes quantifies the claim that randomized
// timeouts resolve split votes quickly.
//
// The setup matters. Only the FIRST timer is synchronised across all five
// nodes — every node arms exactly 150ms and they all wake together, which is
// the pathological case randomization exists to fix. Every subsequent timer is
// randomized normally. The winning term is then a real measurement of how many
// rounds randomization needs, rather than an echo of a constant hard-coded into
// the test. (Forcing several lockstep rounds, as TestRepeatedSplitVotes does,
// makes the answer trivially "one more than the number you forced".)
//
// Note that a synchronized start does not guarantee a split: with ~0ms links a
// candidate's RequestVote sometimes reaches a peer before that peer's own tick
// fires, and it wins in term 1. The fraction of trials that actually split is
// reported alongside the rounds.
func TestElectionRoundsUnderSplitVotes(t *testing.T) {
	trials := 20
	if testing.Short() {
		trials = 5
	}

	rounds := make([]float64, 0, trials)
	for i := 0; i < trials; i++ {
		seed := int64(2000 + i)
		opts := fastOpts(5, seed)
		opts.MinDelay, opts.MaxDelay = 0, time.Millisecond
		opts.TickInterval = time.Millisecond
		// 2 fixed draws = the timer armed in NewNode and the one armed in
		// Start. The first election therefore fires simultaneously on every
		// node; everything after that is randomized.
		opts.ElectionTimeoutFn = lockstepTimeouts(2, 150*time.Millisecond,
			150*time.Millisecond, 300*time.Millisecond, seed)

		c, err := sim.NewCluster(opts)
		if err != nil {
			t.Fatalf("build cluster: %v", err)
		}
		c.Start()

		leader, err := c.WaitForEstablishedLeader(c.IDs(), 5*time.Second)
		if err != nil {
			c.Stop()
			t.Fatalf("seed %d: never converged: %v", seed, err)
		}
		if vs := c.Violations(); len(vs) > 0 {
			for _, v := range vs {
				t.Errorf("seed %d: %s", seed, v)
			}
		}
		// The winning term IS the number of election rounds: term 1 is the
		// first attempt, term 2 the second, and so on.
		rounds = append(rounds, float64(leader.Term))
		c.Stop()
	}

	sort.Float64s(rounds)
	sum, split := 0.0, 0
	for _, r := range rounds {
		sum += r
		if r > 1 {
			split++
		}
	}
	mean := sum / float64(len(rounds))
	t.Logf("ELECTION ROUNDS TO CONVERGE from a synchronized start, %d seeded trials: "+
		"min %.0f, median %.0f, mean %.2f, max %.0f",
		trials, rounds[0], rounds[len(rounds)/2], mean, rounds[len(rounds)-1])
	t.Logf("  %d/%d trials (%.0f%%) actually split the vote and needed a second round; "+
		"randomized backoff resolved every one of them",
		split, trials, 100*float64(split)/float64(trials))

	if rounds[len(rounds)-1] > 25 {
		t.Errorf("worst case %.0f rounds; randomized backoff is not converging",
			rounds[len(rounds)-1])
	}
}

// ---------------------------------------------------------------------------
// Hot-path microbenchmarks
// ---------------------------------------------------------------------------

// BenchmarkHandleRequestVote measures the vote path including the durable
// write, since persistence is on the critical path by design.
func BenchmarkHandleRequestVote(b *testing.B) {
	n, err := raft.NewNode(raft.Options{
		ID:        0,
		Config:    raft.NewConfig(0, 1, 2, 3, 4),
		Transport: nopTransport{},
		Storage:   raft.NewMemoryStorage(),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Fresh term each iteration so the vote is actually granted and
		// persisted rather than short-circuiting on "already voted".
		n.HandleRequestVote(raft.RequestVoteArgs{Term: uint64(i + 1), CandidateID: 1})
	}
}

// BenchmarkHandleAppendEntries measures the heartbeat receive path, which runs
// once per follower per heartbeat interval and must stay cheap.
func BenchmarkHandleAppendEntries(b *testing.B) {
	n, err := raft.NewNode(raft.Options{
		ID:        0,
		Config:    raft.NewConfig(0, 1, 2, 3, 4),
		Transport: nopTransport{},
		Storage:   raft.NewMemoryStorage(),
	})
	if err != nil {
		b.Fatal(err)
	}
	n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 1, LeaderID: 1})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 1, LeaderID: 1})
	}
}

// ---------------------------------------------------------------------------
// stats
// ---------------------------------------------------------------------------

type stats struct {
	N                       int
	Min, P50, P90, P99, Max time.Duration
	Mean                    time.Duration
}

func (s stats) String() string {
	return fmt.Sprintf("n=%d min=%v p50=%v p90=%v p99=%v max=%v mean=%v",
		s.N, round(s.Min), round(s.P50), round(s.P90), round(s.P99), round(s.Max), round(s.Mean))
}

func summarize(d []time.Duration) stats {
	if len(d) == 0 {
		return stats{}
	}
	s := make([]time.Duration, len(d))
	copy(s, d)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })

	var total time.Duration
	for _, v := range s {
		total += v
	}
	return stats{
		N:    len(s),
		Min:  s[0],
		P50:  percentile(s, 0.50),
		P90:  percentile(s, 0.90),
		P99:  percentile(s, 0.99),
		Max:  s[len(s)-1],
		Mean: total / time.Duration(len(s)),
	}
}

// percentile uses nearest-rank on the sorted slice. With a few dozen samples a
// "p99" is really "the worst one" — reported honestly rather than dressed up.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(p*float64(len(sorted))+0.5) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(sorted) {
		rank = len(sorted) - 1
	}
	return sorted[rank]
}

func round(d time.Duration) time.Duration { return d.Round(100 * time.Microsecond) }
