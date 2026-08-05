package raft

// heartbeatPlanLocked snapshots what the next heartbeat round should send.
// Split out so callers can release the lock before touching the transport.
func (n *Node) heartbeatPlanLocked() ([]int, AppendEntriesArgs) {
	return n.cfg.Others(n.id), AppendEntriesArgs{Term: n.currentTerm, LeaderID: n.id}
}

// broadcastHeartbeat fans out one empty AppendEntries per peer, each on its own
// goroutine. Called with no locks held.
func (n *Node) broadcastHeartbeat(peers []int, args AppendEntriesArgs) {
	for _, peer := range peers {
		n.rpcWG.Add(1)
		go n.sendHeartbeat(peer, args)
	}
}

func (n *Node) sendHeartbeat(peer int, args AppendEntriesArgs) {
	defer n.rpcWG.Done()

	n.mu.Lock()
	n.metrics.HeartbeatsSent++
	n.mu.Unlock()

	reply, err := n.transport.SendAppendEntries(peer, args)
	if err != nil {
		n.mu.Lock()
		n.metrics.RPCsFailed++
		n.mu.Unlock()
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	// A leader that learns of a higher term from a *reply* steps down just as
	// it would from a request. This is how a leader isolated in a minority
	// partition gives up the moment it can talk to the majority again.
	n.observeTermLocked(reply.Term)
}

// HandleAppendEntries receives a heartbeat.
//
// With no log to append, this RPC does exactly two useful things: it proves a
// leader for this term exists, and it resets the follower's election timer so
// the follower does not start a pointless election.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	// Universal term rule first.
	n.observeTermLocked(args.Term)

	// A heartbeat from an older term is from a deposed leader. Reject it and
	// return our term so it steps down. Crucially we do NOT reset our election
	// timer for a stale leader.
	if args.Term < n.currentTerm {
		n.logf("rejected heartbeat from stale leader %d (term %d < %d)",
			args.LeaderID, args.Term, n.currentTerm)
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	// args.Term == currentTerm: a legitimate leader for this term exists.
	// If we were a candidate in this term, we lost — revert to follower.
	// Two leaders in one term is impossible, so this can never depose a
	// legitimate leader: a leader never receives a same-term AppendEntries.
	if n.role != Follower {
		n.becomeFollowerLocked(n.currentTerm)
	}
	n.leaderID = args.LeaderID
	n.resetElectionTimerLocked()

	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}
