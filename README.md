# raft-election

A correct implementation of **the leader-election half of Raft** in Go — terms,
randomized election timeouts, `RequestVote`, heartbeats, and step-down — plus a
simulated-network fault harness that proves the core safety property under
partitions, crashes, and message loss.

**This is deliberately not full Raft.** There is no log replication. Scoping the
project to election is what makes it honest, finishable, and actually correct.
See [Scope](#scope) and [Limitations](#limitations).

```
make test    # full suite, ~45s
make race    # the same suite under the race detector
make bench   # failover latency + split-vote convergence
make smoke   # real 3-node TCP cluster, kill the leader, verify failover
```

---

## The safety property

Everything in this repository exists to guarantee one invariant:

> **At most one leader per term.**

It follows from two rules that are each three lines of code:

1. A node grants **at most one vote per term** (`raft/election.go`).
2. A candidate needs a **majority** to win (`raft/config.go`).

Any two majorities of the same cluster must overlap in at least one node. That
node cannot have voted for two different candidates in the same term. Therefore
two candidates cannot both win the same term. The entire proof fits in a
sentence; the work is in making sure the code never violates either rule —
including across crashes, which is what the [persistence](#persistence) section
is about.

**Note the wording: per *term*, not globally.** Two nodes can simultaneously
believe they are leader, in different terms, and that is legal Raft — an old
leader isolated by a partition keeps the title until it hears from someone.
`TestPartitionedLeaderCoexistsOnlyInAnOlderTerm` demonstrates exactly this, and
it is the single most misunderstood point about the algorithm.

---

## Results

| Measurement | Result |
|---|---|
| Seeded chaos scenarios | **24 seeds, ~14,800 invariant samples, 0 split-brain events** |
| Failover latency (5 nodes) | **p50 173ms, p90 190ms, p99 207ms** (min 115ms, mean 164ms, n=30) |
| Election rounds from a synchronized start | **20/20 trials split the vote; 20/20 resolved in round 2** |
| `RequestVote` handler | 222 ns/op (including the durable write) |
| `AppendEntries` handler | 104 ns/op |
| Race detector | Clean across the full suite |

Reproduce with `make safety`, `make bench`, and `make race`.

Honest caveats on those numbers:

- **The failover p99 is really "the worst of 30 samples."** Across repeated runs
  it ranges roughly **207–350ms**. The upper tail is one election that split and
  needed a second round, costing about one extra timeout (~175ms). The p50 is
  stable at 173–179ms across runs; that is the number to trust.
- Latency is measured over the **in-process simulated network** with 1–5ms
  links, so it isolates algorithmic cost from real network cost.
- "Failover complete" is defined strictly: not "some node flipped its own role
  field," but "exactly one survivor claims leadership **and** a majority of
  survivors have received a heartbeat naming it in that term." That is the first
  moment the cluster is usable again.
- Under `-race`, p50 is unchanged and the tail stretches to ~350ms — instrumentation
  overhead, not a different algorithm.

### The floor on failover latency

The minimum is **not** the minimum election timeout, which is the tempting wrong
answer. A follower's timer is reset by every heartbeat, so when the leader dies
the timer has already been running for up to one heartbeat interval:

```
floor = MinElectionTimeout - HeartbeatInterval = 150ms - 50ms = 100ms
```

plus one `RequestVote` round trip. The measured minimum of 115ms sits just above
that bound, which is asserted in `TestFailoverLatency` — a measurement below the
floor would mean the harness is measuring the wrong thing.

---

## Scope

**In scope**

- Three roles — Follower, Candidate, Leader — and every transition between them
- Terms (a logical clock) and per-term voting
- Randomized election timeouts
- `RequestVote` RPC and the vote-granting rules
- Heartbeats (empty `AppendEntries`) to maintain leadership
- Step-down on observing a higher term, from requests **and** replies
- Persistence of `currentTerm` and `votedFor` across restart, fsync'd
- A simulated network injecting partitions, delays, and drops
- A single-server membership-change **stub**
- A real TCP transport (`cmd/raftd`) running the identical node code

**Explicitly out of scope**

- **No log replication.** This is the single biggest thing full Raft does.
- No snapshots or log compaction.
- No client request handling or state machine application.
- No joint consensus — the membership change is single-server and local.

---

## Layout

```
raft/
  types.go       RPC structs, roles, the RPCHandler interface
  state.go       PersistentState + Memory/File/Amnesiac storage backends
  node.go        the state machine, main loop, and the universal term rule
  election.go    randomized timeouts, RequestVote, vote counting
  heartbeat.go   empty AppendEntries send/receive, step-down
  config.go      membership, majority arithmetic, the change stub
  transport.go   the one interface real and simulated networks share
sim/
  network.go     simulated transport: partitions, drops, delays, seeded RNG
  cluster.go     N in-process nodes + the continuous invariant monitor
cmd/raftd/       runnable node over real TCP (net/rpc) with a status endpoint
scripts/         TCP smoke test
raft_test.go       elections, term rules, persistence, membership
partition_test.go  THE harness: partitions, split brain, healing, chaos
bench_test.go      failover latency, split-vote convergence, microbenchmarks
```

---

## The state machine

```
                  ┌─────────────────────────────────────────┐
                  │                                          │
       times out, │                                          │ discovers
       starts     │                                          │ current leader
       election   ▼                                          │ or higher term
   ┌──────────────────┐   wins majority   ┌──────────────┐   │
   │    CANDIDATE     │──────────────────▶│    LEADER    │   │
   └──────────────────┘                   └──────────────┘   │
       ▲   │                                     │           │
       │   │ discovers higher term               │ discovers │
       │   │ → step down to follower             │ higher    │
       │   ▼                                     │ term      │
   ┌──────────────────┐◀──────────────────────── ┘           │
   │    FOLLOWER      │◀─────────────────────────────────────┘
   └──────────────────┘
       ▲
       │ (start here on boot)
```

- **Follower → Candidate:** the election timeout elapses without a valid
  heartbeat. Increment `currentTerm`, vote for self, persist, send `RequestVote`
  to all peers.
- **Candidate → Leader:** votes from a majority arrive for the current term.
  Send heartbeats *immediately*, before any peer's timer can expire.
- **Candidate → Follower:** an `AppendEntries` for the current term proves a
  leader already exists, or any RPC carries a higher term.
- **Candidate → Candidate:** the timeout elapses again with no winner — a split
  vote. Start a new election in a higher term with a freshly randomized timeout.
- **Leader → Follower:** any RPC, **request or reply**, carries a higher term.
  Step down immediately. A leader from an old term must never keep acting.

A restarted node always comes up as a **Follower**, whatever it was before.
Leadership is never recovered from disk; it has to be re-won.

### The universal term rule

Applied on *every* incoming RPC and *every* reply, before anything else
(`Node.observeTermLocked` in `raft/node.go`):

```
if rpc.Term > currentTerm:
    currentTerm = rpc.Term
    votedFor    = null
    role        = Follower        // step down if candidate or leader
if rpc.Term < currentTerm:
    reject, replying with currentTerm so the stale sender steps down
```

Applying it to replies as well as requests is what makes a partitioned old
leader give up the instant it can talk to the majority again.

---

## Why randomized timeouts

Each node draws its election timeout uniformly from **[150ms, 300ms)**. This is
not a tuning detail — it is the mechanism that makes elections *terminate*.

If every node used the same timeout, they would all expire at the same instant,
all become candidates, all vote for themselves, and split the vote so nobody
reaches a majority — then repeat, forever. That is a **livelock**, not a crash:
the cluster stays up and never elects anyone. Randomizing means one node almost
always wakes first, campaigns, and wins before its peers time out.

The property is probabilistic, not absolute. Splits still happen; what matters
is that each round *re-randomizes*, so the probability of k consecutive splits
decays geometrically. Measured, from a deliberately synchronized start:

```
20/20 trials split the vote in round 1 (five self-votes, no majority)
20/20 resolved in round 2.  min 2, median 2, mean 2.00, max 2 rounds
```

The heartbeat interval must sit well below the minimum election timeout — 50ms
against 150ms here — so a healthy leader always refreshes followers before they
time out. `raft.NewNode` **refuses to build a node** that violates this, because
the failure mode (a healthy leader constantly voted out) is baffling to debug.

---

## Election walkthrough

```
on election timeout (Follower or Candidate):
    currentTerm++
    role     = Candidate
    votedFor = self
    persist()                       // durable before soliciting a single vote
    votes = {self}
    reset election timer (freshly randomized)
    send RequestVote(currentTerm, self) to every peer, concurrently

on RequestVote(args):               // the voter's side
    apply the universal term rule
    if args.Term < currentTerm:            refuse
    if votedFor not in {null, args.Candidate}: refuse   // one vote per term
    votedFor = args.CandidateId
    persist()                       // durable BEFORE replying
    reset election timer            // we heard from a live candidate
    grant

on RequestVote reply:
    apply the universal term rule   // replies count too
    if role == Candidate and reply.Term == currentTerm and reply.VoteGranted:
        votes++
        if votes >= majority(clusterSize):
            become Leader
            send heartbeats immediately
```

`majority(n)` is `n/2 + 1`. For 5 nodes that is 3. This is why odd cluster sizes
are conventional: 5 and 6 nodes both tolerate 2 failures, so the sixth machine
buys no extra fault tolerance while adding one more thing that can break.

Each `RequestVote` goes out on **its own goroutine**. A candidate must never
block on the very node that just died. The cardinal concurrency rule in
`raft/node.go`: *never hold the node mutex while calling the transport* — that
is what makes it impossible for two nodes' RPC handlers to deadlock against
each other.

### Where log replication would plug in

In `HandleRequestVote`, immediately before granting, full Raft adds an
up-to-date check on the candidate's log:

```go
if !candidateLogUpToDate(args.LastLogTerm, args.LastLogIndex) {
    return RequestVoteReply{Term: currentTerm, VoteGranted: false}
}
```

That check is what guarantees a new leader already holds every committed entry
(Leader Completeness). We have no log, so it is **omitted, not forgotten** — the
exact spot is marked in the source.

---

## Persistence

Two fields must survive a restart or safety breaks:

- **`currentTerm`** — so a rebooted node never reuses an old term.
- **`votedFor`** — so a rebooted node never votes twice in the same term.

Both are written and **fsync'd before the RPC handler replies**, never lazily
afterwards. `FileStorage` does write-temp → fsync → rename → fsync-directory, so
a crash at any point leaves either the old record or the new one, never a torn
one.

### The double-vote bug

Without `votedFor` persistence: a node votes for candidate A, crashes, restarts
with an empty vote record, and votes for candidate B **in the same term**. Both
candidates collect a majority. Two leaders, one term, invariant broken.

This is not a hypothetical — it is the bug this project hit before `votedFor`
was persisted, and it is now pinned by a regression test. `raft.AmnesiacStorage`
is a storage backend that deliberately drops `votedFor` on load, so
`TestDoubleVoteOnRestart` can assert that the bug **still reproduces** on the
broken backend and **does not** on the real one:

```
--- PASS: TestDoubleVoteOnRestart/amnesiac_storage_loses_the_vote_(the_bug)
    reproduced: node voted for candidate 1 AND candidate 2 in term 7
    because votedFor did not survive the restart
--- PASS: TestDoubleVoteOnRestart/durable_storage_prevents_it_(the_fix)
```

A regression test that only asserts the fix would silently stop testing anything
the day the reproduction breaks. This one fails loudly if the bug becomes
unreproducible.

---

## The fault harness

`sim.SimNetwork` implements the same `raft.Transport` interface the TCP
transport does, so the tests exercise the **real node logic**, not a mock of it.
Only the wire underneath changes. It holds a partition map, a drop rate, a delay
range, and a seeded RNG — so every failure replays exactly.

`sim.Cluster` runs N nodes over that network and audits the invariant **every
millisecond in the background**, not just after mutations. A violation lasting
three milliseconds mid-election still gets caught. Every test in the suite
inherits that audit through the shared `newCluster` helper.

| # | Scenario | Test | What it proves |
|---|---|---|---|
| 1 | Basic election | `TestBasicElection`, `TestLeaderIsStableWithoutFaults` | Exactly one leader emerges; all nodes agree on term and identity; a healthy leader is never churned out |
| 2 | Leader failure | `TestLeaderCrashTriggersFailover`, `TestIsolatedLeaderNeverWinsANewTerm` | Survivors elect a new leader in a higher term; an isolated old leader never wins the new term and steps down on reconnect |
| 3 | **Split-brain prevention** | `TestSplitBrainPrevention`, `TestPartitionedLeaderCoexistsOnlyInAnOlderTerm` | The minority side elects **nobody** (2 < majority of 3) while the majority elects exactly one |
| 4 | Heal and converge | `TestHealAndConverge` | After the partition lifts, the cluster settles on one leader with unanimous agreement on the term |
| 5 | Repeated split votes | `TestSplitVoteProducesNoLeader`, `TestRepeatedSplitVotesStillConverge` | A forced split elects nobody; randomized backoff resolves repeated splits rather than livelocking |
| — | Seeded chaos | `TestSeededChaosNoSplitBrain` | 24 seeds × 12 random faults each, invariant audited throughout |

Scenario 3 is the money test. Sample output:

```
partitioned: minority [0 1] | majority [2 3 4] (leader 2)
minority node 0 started 4 elections, won 0 (term reached 9)
minority node 1 started 4 elections, won 0 (term reached 9)
```

The minority is not idle — it campaigns hard and burns through nine terms. It
simply cannot win, because 2 < 3. The test **also asserts that the minority
tried at all**; a scenario where nothing happened would otherwise "pass" while
proving nothing.

### An honest observation from scenario 4

Convergence after healing runs the opposite direction from what you would guess.
The minority spent the partition incrementing its term on every failed election,
so when the link returns it holds the **highest** term — and its next
`RequestVote` deposes the perfectly healthy majority leader:

```
before heal: minority term 6, majority term 1
converged on leader 2 in term 7
```

Safety is never violated. But a rejoining minority node disrupting a working
leader is a real availability problem, and it is exactly what Raft's **PreVote**
extension exists to fix. Not implemented here; see Limitations.

---

## Build and run

```bash
make build          # -> bin/raftd
make test           # full suite (~45s)
make race           # full suite under -race
make bench          # failover latency + convergence + microbenchmarks
make safety         # just the seeded chaos runs
make smoke          # real 3-node TCP cluster: elect, kill leader, fail over, restart
```

A real three-node cluster on one machine:

```bash
raftd -id 0 -peers 0=127.0.0.1:9000,1=127.0.0.1:9001,2=127.0.0.1:9002 \
      -data /tmp/raft0 -status 127.0.0.1:8080 -v
# ...and the same for ids 1 and 2, with their own -data and -status
```

`make cluster` starts all three. Kill the leader's process and watch the
survivors elect a replacement. Each node exposes `/status`:

```json
{"id":2,"role":"Leader","term":2,"leader_id":2,"elections_started":1,
 "leaderships_won":1,"votes_granted":1,"heartbeats_sent":184}
```

`make smoke` automates the whole thing and asserts on it:

```
PASS: node 0 is leader in term 1
PASS: node 2 took over in term 2
PASS: term advanced 1 -> 2
PASS: restarted node rejoined as Follower in term 2
```

Always run `make race`. Data races in RPC handlers are the most common bug in
this kind of code, and the detector catches them for free.

---

## Limitations

Every one of these is a deliberate omission, not an oversight.

- **No log replication.** The biggest one. It would add `AppendEntries` with real
  entries, `nextIndex`/`matchIndex` per follower, a `commitIndex`, and the
  up-to-date-log check in `HandleRequestVote` (the spot is marked in the source).
  Election is a prerequisite for replication, not the other way around.
- **No snapshots or log compaction.** Meaningless without a log.
- **No client request handling or state machine application.** There is nothing
  to apply. A real system would add a client-facing API on the leader plus
  redirect-to-leader on followers.
- **Single-server membership change only, applied locally.** `Config` supports
  add/remove one node at a time, leader-only, but the change is not replicated —
  there is no log to replicate it through. Real Raft uses joint consensus so
  that the old and new configurations can never form disjoint majorities.
  Adding it properly requires log replication first.
- **No PreVote.** A node returning from a partition with an inflated term
  deposes a healthy leader (demonstrated in scenario 4). PreVote fixes this by
  having a candidate check it *could* win before incrementing its term.
- **No CheckQuorum or leader leases.** A leader isolated from the majority keeps
  believing it leads until it can talk to someone again. Safe — its term is
  stale and it can commit nothing — but a real deployment adds CheckQuorum so
  the leader steps down on its own when it stops hearing from a majority.
- **No pipelining, batching, or connection pooling** in the TCP transport. One
  cached `net/rpc` client per peer, one in-flight call at a time. Fine for
  heartbeats; nowhere near enough for replication throughput.
- **Cloud deployment not done.** The status endpoint is shaped for it — role and
  term are the two series worth graphing — but no GKE manifests or Cloud
  Monitoring exporters are included, and claiming otherwise would be dishonest.

---

## Reproducibility

Every random decision is seeded. `sim.ClusterOptions.Seed` drives both the
network's drop/delay stream and each node's election-timeout stream, and the
chaos test prints the seed with any violation. A failure report is therefore a
single integer you can re-run: `seed 1013 elected two leaders` is a bug you can
actually chase, not a ghost.
