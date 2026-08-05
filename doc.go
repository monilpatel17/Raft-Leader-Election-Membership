// Package raftelection is the test root for the raft-election project.
//
// The implementation lives in ./raft (the algorithm) and ./sim (the simulated
// network and fault harness). This package holds only the end-to-end test
// suite:
//
//	raft_test.go       basic election, term agreement, persistence, membership
//	partition_test.go  the fault harness: partitions, split brain, healing
//	bench_test.go      failover latency and split-vote convergence measurements
//
// The property everything here exists to check:
//
//	At no point do two nodes both believe they are leader in the same term.
package raftelection
