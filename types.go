// Package raft implements the leader-election half of the Raft consensus
// algorithm: terms, randomized election timeouts, RequestVote, heartbeats and
// step-down.
//
// It deliberately does NOT implement log replication, snapshots, or a client
// state machine. See the repository README for the full scope statement.
//
// The one safety property this package exists to guarantee is:
//
//	At most one leader per term.
package raft

import "fmt"

// NoVote is the sentinel stored in votedFor when a node has not voted in the
// current term. It is also used for "no known leader".
const NoVote = -1

// Role is one of the three states a Raft node can be in.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

// RequestVoteArgs is sent by a candidate soliciting votes.
//
// Full Raft also carries LastLogIndex/LastLogTerm so voters can refuse
// candidates whose logs are behind. We have no log, so those fields are absent;
// raft.Node.HandleRequestVote marks the exact spot where the up-to-date check
// would go.
type RequestVoteArgs struct {
	Term        uint64
	CandidateID int
}

// RequestVoteReply is the voter's answer.
type RequestVoteReply struct {
	// Term is the voter's currentTerm, so a stale candidate learns it is stale
	// and steps down.
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs is the heartbeat. In full Raft this carries log entries;
// here it is always empty and serves only to assert leadership and reset
// follower election timers.
type AppendEntriesArgs struct {
	Term     uint64
	LeaderID int
}

// AppendEntriesReply is the follower's answer to a heartbeat.
type AppendEntriesReply struct {
	Term uint64
	// Success is false when the sender's term is stale.
	Success bool
}

// RPCHandler is the receiving half of the RPC surface. Both the simulated
// network and the real TCP server dispatch into a value satisfying this
// interface; *Node implements it.
type RPCHandler interface {
	HandleRequestVote(args RequestVoteArgs) RequestVoteReply
	HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply
}

// Status is an immutable snapshot of a node's externally visible state.
type Status struct {
	ID       int
	Role     Role
	Term     uint64
	VotedFor int
	LeaderID int
	// Stopped reports whether the node's main loop has been shut down (a
	// "crashed" node). A stopped node neither sends nor answers RPCs.
	Stopped bool
	// ConfigVersion is the membership-config version this node is using.
	ConfigVersion uint64
}

func (s Status) String() string {
	return fmt.Sprintf("node=%d role=%s term=%d votedFor=%d leader=%d",
		s.ID, s.Role, s.Term, s.VotedFor, s.LeaderID)
}
