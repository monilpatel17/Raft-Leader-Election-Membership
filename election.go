package raft

import "time"

// ---------------------------------------------------------------------------
// Randomized election timeouts — the split-vote fix
// ---------------------------------------------------------------------------

// electionTimeoutLocked draws this node's next election timeout, by default
// uniformly from [MinElectionTimeout, MaxElectionTimeout).
//
// WHY RANDOMIZE. If every node used the same timeout they would all expire at
// the same instant, all become candidates, all vote for themselves, and split
// the vote so that nobody reaches a majority — then repeat, forever. That is a
// livelock, not a crash: the cluster stays up and never elects anyone.
// Randomizing means one node almost always wakes first, campaigns, and wins
// before its peers time out. The property is probabilistic, not absolute:
// splits still happen, but each round re-randomizes, so the chance of k
// consecutive splits decays geometrically.
func (n *Node) electionTimeoutLocked() time.Duration {
	if n.timeoutFn != nil {
		return n.timeoutFn()
	}
	spread := n.maxTimeout - n.minTimeout
	if spread <= 0 {
		return n.minTimeout
	}
	return n.minTimeout + time.Duration(n.rng.Int63n(int64(spread)))
}

func (n *Node) resetElectionTimerLocked() {
	n.electionDeadline = time.Now().Add(n.electionTimeoutLocked())
}

// ---------------------------------------------------------------------------
// Follower/Candidate -> Candidate
// ---------------------------------------------------------------------------

// startElection runs when the election timeout elapses without hearing from a
// valid leader. It increments the term, votes for itself, and canvasses peers.
func (n *Node) startElection() {
	n.mu.Lock()
	if n.stopped || n.role == Leader {
		n.mu.Unlock()
		return
	}
	// A node that has been removed from the configuration must not disrupt the
	// cluster by campaigning; it just keeps its timer armed harmlessly.
	if !n.cfg.Contains(n.id) {
		n.resetElectionTimerLocked()
		n.mu.Unlock()
		return
	}

	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderID = NoVote
	n.votes = map[int]bool{n.id: true}
	// Durable before we solicit a single vote: having voted for ourselves in
	// this term must survive a crash.
	n.persistLocked()
	n.resetElectionTimerLocked()
	n.metrics.ElectionsStarted++

	term := n.currentTerm
	args := RequestVoteArgs{Term: term, CandidateID: n.id}
	peers := n.cfg.Others(n.id)
	majority := n.cfg.Majority()
	n.logf("starting election, need %d of %d votes", majority, n.cfg.Size())

	// Degenerate but legal: a single-node cluster elects itself instantly.
	won := len(n.votes) >= majority
	var beatPeers []int
	var beatArgs AppendEntriesArgs
	if won {
		n.becomeLeaderLocked()
		beatPeers, beatArgs = n.heartbeatPlanLocked()
	}
	n.mu.Unlock()

	if won {
		n.broadcastHeartbeat(beatPeers, beatArgs)
		return
	}
	for _, peer := range peers {
		n.rpcWG.Add(1)
		go n.solicitVote(peer, args)
	}
}

// solicitVote sends one RequestVote and folds the reply back in. It runs on its
// own goroutine so a slow or partitioned peer cannot delay the others — a
// candidate must not block on the very node that just died.
func (n *Node) solicitVote(peer int, args RequestVoteArgs) {
	defer n.rpcWG.Done()

	reply, err := n.transport.SendRequestVote(peer, args)
	if err != nil {
		n.mu.Lock()
		n.metrics.RPCsFailed++
		n.mu.Unlock()
		return // a lost vote is simply a vote not received
	}

	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	// Universal term rule applies to replies too, not just requests.
	if n.observeTermLocked(reply.Term) {
		n.mu.Unlock()
		return
	}
	// Discard replies from an election we have already left: we may have
	// stepped down, or this may be a straggler from an earlier term.
	if n.role != Candidate || n.currentTerm != args.Term || !reply.VoteGranted {
		n.mu.Unlock()
		return
	}

	n.votes[peer] = true
	granted := len(n.votes)
	if granted < n.cfg.Majority() {
		n.logf("vote from %d (%d/%d)", peer, granted, n.cfg.Majority())
		n.mu.Unlock()
		return
	}

	n.becomeLeaderLocked()
	peers, beat := n.heartbeatPlanLocked()
	n.mu.Unlock()

	// Assert leadership immediately, before any peer's timer can expire.
	n.broadcastHeartbeat(peers, beat)
}

// becomeLeaderLocked promotes a candidate that has won a majority.
func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.id
	n.leaderSince = time.Now()
	n.nextHeartbeat = time.Now().Add(n.heartbeatInterval)
	n.metrics.LeadershipsWon++
	n.logf("WON election with %d/%d votes", len(n.votes), n.cfg.Size())
}

// ---------------------------------------------------------------------------
// RequestVote receiver — the vote-granting rules
// ---------------------------------------------------------------------------

// HandleRequestVote answers a candidate's solicitation.
//
// A node grants at most one vote per term. That single rule, combined with
// "a candidate needs a majority", is the entire proof of the safety property:
// two majorities of the same cluster must overlap in at least one node, and
// that node cannot have voted for both candidates in the same term. Therefore
// at most one leader per term.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	// Rule 1: universal term rule, before anything else.
	n.observeTermLocked(args.Term)

	// Rule 2: reject anything stale; the reply carries our term so the stale
	// candidate learns it must step down.
	if args.Term < n.currentTerm {
		n.metrics.VotesRefused++
		n.logf("refused vote to %d: stale term %d", args.CandidateID, args.Term)
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	// Rule 3: one vote per term. votedFor may already equal the candidate if
	// this is a retransmission — granting again is idempotent and safe.
	if n.votedFor != NoVote && n.votedFor != args.CandidateID {
		n.metrics.VotesRefused++
		n.logf("refused vote to %d: already voted for %d in term %d",
			args.CandidateID, n.votedFor, n.currentTerm)
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	// ---------------------------------------------------------------------
	// FULL RAFT WOULD CHECK LOG FRESHNESS HERE.
	//
	//   if !candidateLogUpToDate(args.LastLogTerm, args.LastLogIndex) {
	//       return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	//   }
	//
	// That check is what guarantees a new leader already holds every committed
	// entry (the Leader Completeness property). We have no log, so there is
	// nothing to compare and the check is omitted — not forgotten. This is the
	// single place log replication would plug into the election path.
	// ---------------------------------------------------------------------

	n.votedFor = args.CandidateID
	// Durable BEFORE we reply. If we reply first and crash, we could restart
	// with no record of this vote and grant a second one in the same term.
	n.persistLocked()
	// Having heard from a live candidate counts as contact: don't immediately
	// start a competing election of our own.
	n.resetElectionTimerLocked()
	n.metrics.VotesGranted++
	n.logf("granted vote to %d in term %d", args.CandidateID, n.currentTerm)

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}
