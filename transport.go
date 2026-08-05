package raft

import "errors"

// ErrUnreachable is returned by a Transport when the peer cannot be contacted:
// partitioned away, crashed, or the message was dropped. It is an ordinary,
// expected condition — Raft treats a lost RPC and a refused RPC identically.
var ErrUnreachable = errors.New("raft: peer unreachable")

// Transport is the sending half of the RPC surface.
//
// This one interface is the structural decision that makes the fault harness
// possible. The real TCP transport (cmd/raftd) and the simulated network
// (sim/network.go) both implement it, so the tests exercise the actual Node
// logic rather than a mock of it — only the wire underneath changes.
//
// Implementations must be safe for concurrent use and must eventually return;
// a call that hangs forever will stall an election. Returning an error is
// always acceptable: an unanswered RequestVote is simply a vote not received.
type Transport interface {
	SendRequestVote(to int, args RequestVoteArgs) (RequestVoteReply, error)
	SendAppendEntries(to int, args AppendEntriesArgs) (AppendEntriesReply, error)
}
