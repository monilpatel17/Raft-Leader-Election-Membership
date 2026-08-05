# Interview prep

Answers grounded in this codebase, with the file to point at. The value of the
project is being able to answer these from having built it.

---

**Why randomized election timeouts? What breaks without them?**

Without them the cluster livelocks. Every node would use the same timeout, so
they would all expire together, all become candidates, all vote for themselves,
and split the vote so nobody reaches a majority — then repeat forever. The
cluster stays up and never elects anyone, which is worse to debug than a crash.
Randomizing means one node almost always wakes first and wins before the others
time out. It is probabilistic, not absolute: splits still happen, but each round
re-randomizes so the chance of k consecutive splits decays geometrically.

Measured from a deliberately synchronized start: 20/20 trials split in round 1,
20/20 resolved in round 2.

→ `raft/election.go: electionTimeoutLocked`, `TestElectionRoundsUnderSplitVotes`

---

**What exactly does a "term" guarantee?**

A term is a logical clock, not a wall clock. It guarantees a total order on
elections, which lets any node compare two pieces of information and know which
is newer without a synchronized clock. Every RPC carries the sender's term, and
the universal rule is applied before anything else: a higher term forces you to
adopt it and step down to follower; a lower term gets rejected with your term
attached so the stale sender steps down too.

What a term does *not* guarantee is that it had a leader. Split votes produce
terms with no leader at all, which is fine — terms are cheap.

→ `raft/node.go: observeTermLocked`

---

**Why must `votedFor` be persisted? What's the bug if it isn't?**

A node votes for candidate A, crashes, restarts with an empty vote record, and
votes for candidate B in the same term. Both collect a majority; two leaders
exist in one term; the safety property is broken. The vote must be durable
*before* the RPC reply goes out — persisting lazily afterwards has the same bug
with a smaller window.

I hit this. It is now pinned by `TestDoubleVoteOnRestart`, which uses a
deliberately broken storage backend (`AmnesiacStorage`) to assert the bug still
reproduces on the broken path and does not on the real one. A regression test
that only asserts the fix would silently stop testing anything the day the
reproduction breaks.

→ `raft/state.go`, `raft_test.go: TestDoubleVoteOnRestart`

---

**How does Raft prevent two leaders during a network partition?**

Majority overlap. A candidate needs `n/2 + 1` votes, and any two majorities of
the same cluster share at least one node. That node grants at most one vote per
term, so it cannot have voted for both candidates. Two candidates therefore
cannot both win the same term — no matter how the network is cut.

Concretely, with 5 nodes split {A,B} | {C,D,E}: the minority needs 3 votes and
can only ever gather 2. It campaigns hard — in my test it burned through nine
terms — and wins nothing.

→ `TestSplitBrainPrevention`

---

**What's a majority and why odd cluster sizes?**

`n/2 + 1`. A cluster of size n tolerates `n - majority` failures: 5 nodes
tolerate 2, and so do 6. The sixth machine buys no extra fault tolerance while
adding one more thing that can fail, so odd sizes are strictly better per
machine. Asserted directly in `TestMajorityArithmetic`.

Two-node clusters are the trap: majority is 2, so losing either node makes
elections impossible. A two-node cluster is less available than a single node.

---

**What happens when a partitioned old leader reconnects?**

While isolated it keeps believing it is leader, because nothing has told it
otherwise. That is not a safety violation — its term is stale. The invariant is
one leader per *term*, not one leader in the universe. The moment it exchanges
any RPC with the majority it sees the higher term, adopts it, clears
`votedFor`, and reverts to follower.

The subtlety worth mentioning: the step-down triggers on **replies** as well as
requests. Its own outgoing heartbeat comes back carrying the newer term, and
that is what deposes it.

→ `raft/heartbeat.go: sendHeartbeat`, `TestIsolatedLeaderNeverWinsANewTerm`

---

**What did you leave out of full Raft, and where would log replication plug in?**

No log replication, no snapshots, no client state machine, and membership change
is a single-server local stub rather than joint consensus.

Log replication plugs into the election path in exactly one place: an up-to-date
check in `HandleRequestVote`, comparing the candidate's `LastLogTerm` /
`LastLogIndex` against the voter's own, immediately before granting. That is
what guarantees a new leader already holds every committed entry — Leader
Completeness. The spot is marked in the source with the code that would go
there. Everything else replication needs (`nextIndex`, `matchIndex`,
`commitIndex`) lives outside the election path.

→ `raft/election.go: HandleRequestVote`

---

**How is your safety property tested, not just asserted?**

Three layers.

1. `sim.SimNetwork` implements the same `raft.Transport` interface the TCP
   transport does, so the tests drive the real node logic rather than a mock.
2. `sim.Cluster` audits the invariant **every millisecond in the background**,
   not only after mutations — a violation lasting three milliseconds mid-election
   still gets caught. Every test in the suite inherits that audit.
3. `TestSeededChaosNoSplitBrain` runs 24 seeds, each applying 12 random faults
   (splits, isolations, heals, crashes, restarts, varying loss) to a 5-node
   cluster, then requires the cluster to recover — safety *and* liveness.

Result: 24 seeded scenarios, ~14,800 invariant samples, 0 split-brain events,
clean under `-race`. Every random decision is seeded, so any failure replays
from a single integer.

---

**What surprised you?**

Two things.

The failover latency floor is not the minimum election timeout. A follower's
timer is reset by every heartbeat, so when the leader dies the timer has already
been running for up to one heartbeat interval — the real floor is
`MinElectionTimeout - HeartbeatInterval`, 100ms here. My first version of the
benchmark asserted the wrong bound and failed against a correct implementation.

And convergence after healing runs backwards from intuition. The minority side
spends the partition incrementing its term on every failed election, so when the
link returns it holds the *highest* term and deposes a perfectly healthy
majority leader. Safe, but a genuine availability problem — and precisely what
Raft's PreVote extension exists to fix.

---

## Resume bullets

> Implemented Raft leader election in Go with randomized election timeouts,
> term-based voting, and heartbeat-driven leadership maintenance; verified the
> single-leader-per-term safety property across **24** seeded partition
> scenarios (~14,800 continuous invariant samples) with **0** split-brain
> events, race-detector clean.

> Built a simulated-network fault harness injecting partitions, message drops,
> and delays behind the same transport interface as the production TCP path;
> measured leader failover at **173ms p50 / 207ms p99** and reproduced a
> double-vote-on-restart bug, fixed by fsync'ing `votedFor` before replying and
> pinned by a regression test that asserts the bug still reproduces against a
> deliberately broken storage backend.

Both numbers come from `make safety` and `make bench`. Re-measure before quoting
them anywhere — hardware matters.
