package raftelection

import (
	"errors"
	"testing"
	"time"

	"github.com/example/raft-election/raft"
	"github.com/example/raft-election/sim"
)

// fastOpts are the timings used by most tests: the paper-standard 50ms
// heartbeat against a 150-300ms randomized election timeout.
func fastOpts(n int, seed int64) sim.ClusterOptions {
	return sim.ClusterOptions{
		N:                  n,
		Seed:               seed,
		HeartbeatInterval:  50 * time.Millisecond,
		MinElectionTimeout: 150 * time.Millisecond,
		MaxElectionTimeout: 300 * time.Millisecond,
		TickInterval:       5 * time.Millisecond,
		MinDelay:           time.Millisecond,
		MaxDelay:           5 * time.Millisecond,
		MonitorInterval:    time.Millisecond,
	}
}

// newCluster builds and starts a cluster, and registers a cleanup that both
// shuts it down and fails the test if the safety monitor ever saw two leaders
// in one term. Every test in this suite therefore checks the invariant, not
// just the ones that mention it.
func newCluster(t *testing.T, opts sim.ClusterOptions) *sim.Cluster {
	t.Helper()
	c, err := sim.NewCluster(opts)
	if err != nil {
		t.Fatalf("build cluster: %v", err)
	}
	c.Start()
	t.Cleanup(func() {
		if vs := c.Violations(); len(vs) > 0 {
			for _, v := range vs {
				t.Errorf("seed %d: %s", opts.Seed, v)
			}
		}
		c.Stop()
	})
	return c
}

// ---------------------------------------------------------------------------
// Scenario 1: basic election
// ---------------------------------------------------------------------------

func TestBasicElection(t *testing.T) {
	c := newCluster(t, fastOpts(5, 1))

	leader, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no leader elected:\n%s", c.Dump())
	}
	t.Logf("node %d elected leader in term %d", leader.ID, leader.Term)

	if leader.Term == 0 {
		t.Errorf("leader elected in term 0; terms must start at 1")
	}

	// Everyone should converge on the same term and the same leader identity.
	ok := c.WaitFor(time.Second, func() bool {
		for _, s := range c.Statuses() {
			if s.Term != leader.Term || s.LeaderID != leader.ID {
				return false
			}
		}
		return true
	})
	if !ok {
		t.Fatalf("cluster did not agree on term %d / leader %d:\n%s",
			leader.Term, leader.ID, c.Dump())
	}

	// Exactly one leader, four followers.
	followers := 0
	for _, s := range c.Statuses() {
		if s.Role == raft.Follower {
			followers++
		}
	}
	if followers != 4 {
		t.Errorf("expected 4 followers, got %d:\n%s", followers, c.Dump())
	}
}

// A healthy leader must hold its position: heartbeats at 50ms keep every
// follower's 150ms+ timer from ever expiring, so the term must not advance.
func TestLeaderIsStableWithoutFaults(t *testing.T) {
	c := newCluster(t, fastOpts(5, 2))

	leader, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no leader elected:\n%s", c.Dump())
	}

	time.Sleep(1500 * time.Millisecond) // ~30 heartbeat intervals

	now, err := c.WaitForLeader(time.Second)
	if err != nil {
		t.Fatalf("lost leader while healthy:\n%s", c.Dump())
	}
	if now.ID != leader.ID || now.Term != leader.Term {
		t.Errorf("leadership churned without faults: was node %d term %d, now node %d term %d",
			leader.ID, leader.Term, now.ID, now.Term)
	}
}

func TestSingleNodeClusterElectsItself(t *testing.T) {
	c := newCluster(t, fastOpts(1, 3))
	leader, err := c.WaitForLeader(time.Second)
	if err != nil {
		t.Fatalf("single node never elected itself:\n%s", c.Dump())
	}
	if leader.ID != 0 {
		t.Errorf("unexpected leader %d", leader.ID)
	}
}

// A cluster of 3 tolerates one failure. A cluster of 2 tolerates none: majority
// of 2 is 2, so losing either node makes an election impossible. This is the
// concrete reason odd sizes are conventional.
func TestMajorityArithmetic(t *testing.T) {
	cases := []struct {
		size, majority, tolerates int
	}{
		{1, 1, 0}, {2, 2, 0}, {3, 2, 1}, {4, 3, 1}, {5, 3, 2}, {6, 4, 2}, {7, 4, 3},
	}
	for _, tc := range cases {
		ids := make([]int, tc.size)
		for i := range ids {
			ids[i] = i
		}
		cfg := raft.NewConfig(ids...)
		if got := cfg.Majority(); got != tc.majority {
			t.Errorf("majority(%d) = %d, want %d", tc.size, got, tc.majority)
		}
		if got := tc.size - tc.majority; got != tc.tolerates {
			t.Errorf("size %d tolerates %d failures, want %d", tc.size, got, tc.tolerates)
		}
	}
}

// ---------------------------------------------------------------------------
// Vote-granting rules, driven directly against a single node
// ---------------------------------------------------------------------------

// nopTransport lets a node be driven by hand: its outbound RPCs go nowhere.
type nopTransport struct{}

func (nopTransport) SendRequestVote(int, raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	return raft.RequestVoteReply{}, raft.ErrUnreachable
}
func (nopTransport) SendAppendEntries(int, raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	return raft.AppendEntriesReply{}, raft.ErrUnreachable
}

// newIdleNode builds a node that is NOT started, so its timers never fire and
// the test controls every state transition.
func newIdleNode(t *testing.T, id int, st raft.Storage) *raft.Node {
	t.Helper()
	n, err := raft.NewNode(raft.Options{
		ID:        id,
		Config:    raft.NewConfig(0, 1, 2, 3, 4),
		Transport: nopTransport{},
		Storage:   st,
	})
	if err != nil {
		t.Fatalf("build node: %v", err)
	}
	return n
}

func TestVoteGrantedAtMostOncePerTerm(t *testing.T) {
	n := newIdleNode(t, 0, raft.NewMemoryStorage())

	first := n.HandleRequestVote(raft.RequestVoteArgs{Term: 1, CandidateID: 1})
	if !first.VoteGranted {
		t.Fatalf("first vote in term 1 refused: %+v", first)
	}
	second := n.HandleRequestVote(raft.RequestVoteArgs{Term: 1, CandidateID: 2})
	if second.VoteGranted {
		t.Fatalf("granted a SECOND vote in term 1 — this is a split-brain bug")
	}

	// Retransmission from the same candidate is idempotent, not a second vote.
	repeat := n.HandleRequestVote(raft.RequestVoteArgs{Term: 1, CandidateID: 1})
	if !repeat.VoteGranted {
		t.Errorf("refused a retransmitted vote request from the same candidate")
	}

	// A new term unlocks a new vote.
	next := n.HandleRequestVote(raft.RequestVoteArgs{Term: 2, CandidateID: 2})
	if !next.VoteGranted {
		t.Errorf("refused the first vote of term 2: %+v", next)
	}
}

func TestStaleTermRPCsAreRejected(t *testing.T) {
	n := newIdleNode(t, 0, raft.NewMemoryStorage())

	// Advance to term 5 via a heartbeat.
	if reply := n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 5, LeaderID: 1}); !reply.Success {
		t.Fatalf("heartbeat for term 5 rejected: %+v", reply)
	}
	if got := n.Status().Term; got != 5 {
		t.Fatalf("term = %d, want 5", got)
	}

	vote := n.HandleRequestVote(raft.RequestVoteArgs{Term: 4, CandidateID: 2})
	if vote.VoteGranted {
		t.Errorf("granted a vote to a candidate from a stale term")
	}
	if vote.Term != 5 {
		t.Errorf("reply term = %d, want 5 so the stale candidate steps down", vote.Term)
	}

	beat := n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 3, LeaderID: 2})
	if beat.Success {
		t.Errorf("accepted a heartbeat from a deposed leader")
	}
	if beat.Term != 5 {
		t.Errorf("reply term = %d, want 5", beat.Term)
	}
}

// The universal term rule: any RPC carrying a higher term forces a step-down
// and clears the vote record.
func TestHigherTermForcesStepDown(t *testing.T) {
	n := newIdleNode(t, 0, raft.NewMemoryStorage())

	n.HandleRequestVote(raft.RequestVoteArgs{Term: 3, CandidateID: 1})
	if got := n.Status().VotedFor; got != 1 {
		t.Fatalf("votedFor = %d, want 1", got)
	}

	n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 9, LeaderID: 4})
	st := n.Status()
	if st.Term != 9 {
		t.Errorf("term = %d, want 9", st.Term)
	}
	if st.Role != raft.Follower {
		t.Errorf("role = %s, want Follower", st.Role)
	}
	if st.LeaderID != 4 {
		t.Errorf("leaderID = %d, want 4", st.LeaderID)
	}
	// The vote record must be cleared for the new term, or the node could not
	// vote in term 9 at all.
	if st.VotedFor != 4 && st.VotedFor != raft.NoVote {
		t.Errorf("votedFor = %d, want cleared or set to the new leader", st.VotedFor)
	}
}

// ---------------------------------------------------------------------------
// Persistence — the double-vote bug
// ---------------------------------------------------------------------------

// A node that grants a vote, crashes, and restarts must still remember that
// vote. Anything less lets it vote twice in the same term.
func TestVotedForSurvivesRestart(t *testing.T) {
	st := raft.NewMemoryStorage()

	n1 := newIdleNode(t, 0, st)
	if r := n1.HandleRequestVote(raft.RequestVoteArgs{Term: 7, CandidateID: 1}); !r.VoteGranted {
		t.Fatalf("vote refused: %+v", r)
	}
	n1.Stop()

	// Reboot from the same durable state.
	n2 := newIdleNode(t, 0, st)
	got := n2.Status()
	if got.Term != 7 {
		t.Errorf("recovered term = %d, want 7", got.Term)
	}
	if got.VotedFor != 1 {
		t.Errorf("recovered votedFor = %d, want 1", got.VotedFor)
	}
	if got.Role != raft.Leader && got.Role != raft.Follower {
		t.Errorf("unexpected role %s", got.Role)
	}
	if got.Role == raft.Leader {
		t.Errorf("a restarted node must come up as a Follower, never a Leader")
	}

	if r := n2.HandleRequestVote(raft.RequestVoteArgs{Term: 7, CandidateID: 2}); r.VoteGranted {
		t.Fatalf("voted for a second candidate in term 7 after restart — split brain")
	}
}

// TestDoubleVoteOnRestart is the regression test for the bug this project
// actually hit: without persisting votedFor, a node reboots with an empty vote
// record and happily votes a second time in the same term. Two candidates each
// collect a majority; two leaders exist in one term.
//
// AmnesiacStorage reproduces the broken behaviour on demand, so the fix stays
// tested rather than merely asserted.
func TestDoubleVoteOnRestart(t *testing.T) {
	t.Run("amnesiac storage loses the vote (the bug)", func(t *testing.T) {
		st := raft.NewAmnesiacStorage()

		buggy1 := newIdleNode(t, 0, st)
		if r := buggy1.HandleRequestVote(raft.RequestVoteArgs{Term: 7, CandidateID: 1}); !r.VoteGranted {
			t.Fatalf("first vote refused: %+v", r)
		}
		buggy1.Stop()

		buggy2 := newIdleNode(t, 0, st)
		if got := buggy2.Status().Term; got != 7 {
			t.Fatalf("term was lost too: %d", got)
		}
		r := buggy2.HandleRequestVote(raft.RequestVoteArgs{Term: 7, CandidateID: 2})
		if !r.VoteGranted {
			t.Fatalf("AmnesiacStorage no longer reproduces the bug; the regression " +
				"test has stopped testing anything")
		}
		t.Log("reproduced: node voted for candidate 1 AND candidate 2 in term 7 " +
			"because votedFor did not survive the restart")
	})

	t.Run("durable storage prevents it (the fix)", func(t *testing.T) {
		st := raft.NewMemoryStorage()

		fixed1 := newIdleNode(t, 0, st)
		fixed1.HandleRequestVote(raft.RequestVoteArgs{Term: 7, CandidateID: 1})
		fixed1.Stop()

		fixed2 := newIdleNode(t, 0, st)
		if r := fixed2.HandleRequestVote(raft.RequestVoteArgs{Term: 7, CandidateID: 2}); r.VoteGranted {
			t.Fatalf("double vote in term 7 despite durable votedFor")
		}
	})
}

// State must be durable BEFORE the RPC reply goes out, not lazily afterwards.
func TestVoteIsPersistedBeforeReplying(t *testing.T) {
	st := raft.NewMemoryStorage()
	n := newIdleNode(t, 0, st)

	before := st.Writes()
	n.HandleRequestVote(raft.RequestVoteArgs{Term: 4, CandidateID: 3})
	if st.Writes() <= before {
		t.Fatalf("granting a vote performed no durable write (%d writes)", st.Writes())
	}

	got, found, err := st.Load()
	if err != nil || !found {
		t.Fatalf("load: %v found=%v", err, found)
	}
	if got.CurrentTerm != 4 || got.VotedFor != 3 {
		t.Errorf("persisted %+v, want term 4 votedFor 3", got)
	}
}

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs, err := raft.NewFileStorage(dir)
	if err != nil {
		t.Fatalf("new file storage: %v", err)
	}

	if _, found, err := fs.Load(); err != nil || found {
		t.Fatalf("fresh storage should be empty: found=%v err=%v", found, err)
	}
	if err := fs.Save(raft.PersistentState{CurrentTerm: 42, VotedFor: 3}); err != nil {
		t.Fatalf("save: %v", err)
	}

	// A completely separate handle, as after a process restart.
	reopened, err := raft.NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got, found, err := reopened.Load()
	if err != nil || !found {
		t.Fatalf("load after reopen: found=%v err=%v", found, err)
	}
	if got.CurrentTerm != 42 || got.VotedFor != 3 {
		t.Errorf("loaded %+v, want {42 3}", got)
	}
}

// A node that restarts mid-cluster must not disrupt it, and must never reuse an
// old term.
func TestRestartedNodeRejoinsWithoutDisruption(t *testing.T) {
	c := newCluster(t, fastOpts(5, 4))

	leader, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no leader:\n%s", c.Dump())
	}

	victim := (leader.ID + 1) % 5 // a follower, not the leader
	termBefore := c.Node(victim).Status().Term

	c.Crash(victim)
	time.Sleep(300 * time.Millisecond)
	if err := c.Restart(victim); err != nil {
		t.Fatalf("restart: %v", err)
	}

	ok := c.WaitFor(2*time.Second, func() bool {
		s := c.Node(victim).Status()
		return s.LeaderID != raft.NoVote && s.Term >= termBefore
	})
	if !ok {
		t.Fatalf("restarted node never rejoined:\n%s", c.Dump())
	}
	if got := c.Node(victim).Status().Term; got < termBefore {
		t.Errorf("restarted node reused an old term: %d < %d", got, termBefore)
	}
}

// ---------------------------------------------------------------------------
// Membership stub
// ---------------------------------------------------------------------------

func TestMembershipChangeStub(t *testing.T) {
	c := newCluster(t, fastOpts(3, 5))

	leader, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no leader:\n%s", c.Dump())
	}
	ln := c.Node(leader.ID)

	if _, err := ln.AddMember(99); err != nil {
		t.Fatalf("add member: %v", err)
	}
	cfg := ln.Config()
	if !cfg.Contains(99) {
		t.Errorf("99 not in config after add: %s", cfg)
	}
	if cfg.Majority() != 3 { // 4 members -> majority 3
		t.Errorf("majority = %d, want 3 after growing to 4 members", cfg.Majority())
	}

	if _, err := ln.RemoveMember(99); err != nil {
		t.Fatalf("remove member: %v", err)
	}
	if ln.Config().Contains(99) {
		t.Errorf("99 still in config after removal")
	}

	// Followers must refuse membership changes: only the leader may make them.
	for _, s := range c.Statuses() {
		if s.Role == raft.Leader {
			continue
		}
		if _, err := c.Node(s.ID).AddMember(50); !errors.Is(err, raft.ErrNotLeader) {
			t.Errorf("follower %d accepted a membership change: %v", s.ID, err)
		}
	}

	// Duplicate and unknown ids are errors, not silent no-ops.
	if _, err := ln.AddMember(0); !errors.Is(err, raft.ErrAlreadyMember) {
		t.Errorf("adding an existing member: %v, want ErrAlreadyMember", err)
	}
	if _, err := ln.RemoveMember(77); !errors.Is(err, raft.ErrNotMember) {
		t.Errorf("removing an absent member: %v, want ErrNotMember", err)
	}
}

// A leader that removes itself must stop acting as leader immediately.
func TestLeaderRemovingItselfStepsDown(t *testing.T) {
	c := newCluster(t, fastOpts(3, 6))

	leader, err := c.WaitForLeader(2 * time.Second)
	if err != nil {
		t.Fatalf("no leader:\n%s", c.Dump())
	}
	ln := c.Node(leader.ID)
	if _, err := ln.RemoveMember(leader.ID); err != nil {
		t.Fatalf("remove self: %v", err)
	}
	if got := ln.Status().Role; got == raft.Leader {
		t.Errorf("leader %d kept leading a cluster it left", leader.ID)
	}
}

// A misconfigured node — heartbeats slower than the minimum election timeout —
// would be voted out constantly. Refuse to build it.
func TestRejectsHeartbeatSlowerThanElectionTimeout(t *testing.T) {
	_, err := raft.NewNode(raft.Options{
		ID:                 0,
		Config:             raft.NewConfig(0, 1, 2),
		Transport:          nopTransport{},
		Storage:            raft.NewMemoryStorage(),
		HeartbeatInterval:  200 * time.Millisecond,
		MinElectionTimeout: 150 * time.Millisecond,
		MaxElectionTimeout: 300 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("accepted a heartbeat interval above the minimum election timeout")
	}
}
