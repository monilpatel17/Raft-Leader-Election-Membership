// Command raftd runs a single Raft election node over real TCP.
//
// Its whole purpose is to prove that the algorithm in ./raft is not coupled to
// the test harness: the identical Node code that the partition tests exercise
// in-process runs here over net/rpc, with only the raft.Transport
// implementation swapped underneath it.
//
// Example — a three node cluster on one machine:
//
//	raftd -id 0 -peers 0=127.0.0.1:9000,1=127.0.0.1:9001,2=127.0.0.1:9002 -data /tmp/raft0 -status 127.0.0.1:8080
//	raftd -id 1 -peers 0=127.0.0.1:9000,1=127.0.0.1:9001,2=127.0.0.1:9002 -data /tmp/raft1 -status 127.0.0.1:8081
//	raftd -id 2 -peers 0=127.0.0.1:9000,1=127.0.0.1:9001,2=127.0.0.1:9002 -data /tmp/raft2 -status 127.0.0.1:8082
//
// Kill the leader with Ctrl-C and watch the survivors elect a new one.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/example/raft-election/raft"
)

func main() {
	var (
		id          = flag.Int("id", 0, "this node's peer id")
		peersFlag   = flag.String("peers", "", "comma-separated id=host:port list, including this node")
		dataDir     = flag.String("data", "", "directory for durable term/vote state (required)")
		statusAddr  = flag.String("status", "", "optional host:port for the HTTP status endpoint")
		heartbeat   = flag.Duration("heartbeat", raft.DefaultHeartbeatInterval, "heartbeat interval")
		minTimeout  = flag.Duration("min-timeout", raft.DefaultMinElectionTimeout, "minimum election timeout")
		maxTimeout  = flag.Duration("max-timeout", raft.DefaultMaxElectionTimeout, "maximum election timeout")
		callTimeout = flag.Duration("rpc-timeout", 200*time.Millisecond, "per-RPC deadline")
		verbose     = flag.Bool("v", false, "log every state transition")
	)
	flag.Parse()

	if *peersFlag == "" || *dataDir == "" {
		flag.Usage()
		log.Fatal("both -peers and -data are required")
	}

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		log.Fatalf("parse -peers: %v", err)
	}
	selfAddr, ok := peers[*id]
	if !ok {
		log.Fatalf("-peers does not contain an entry for this node's id %d", *id)
	}

	ids := make([]int, 0, len(peers))
	for pid := range peers {
		ids = append(ids, pid)
	}
	sort.Ints(ids)

	storage, err := raft.NewFileStorage(*dataDir)
	if err != nil {
		log.Fatalf("open state dir: %v", err)
	}

	logger := log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)
	var nodeLogger *log.Logger
	if *verbose {
		nodeLogger = logger
	}

	transport := NewTCPTransport(peers, *callTimeout)

	node, err := raft.NewNode(raft.Options{
		ID:                 *id,
		Config:             raft.NewConfig(ids...),
		Transport:          transport,
		Storage:            storage,
		HeartbeatInterval:  *heartbeat,
		MinElectionTimeout: *minTimeout,
		MaxElectionTimeout: *maxTimeout,
		Logger:             nodeLogger,
	})
	if err != nil {
		log.Fatalf("build node: %v", err)
	}

	// Serve RPCs before starting the node, so a peer that campaigns instantly
	// is not met with a connection refused.
	listener, err := serveRPC(selfAddr, node)
	if err != nil {
		log.Fatalf("listen on %s: %v", selfAddr, err)
	}
	defer listener.Close()

	if *statusAddr != "" {
		go serveStatus(*statusAddr, node, logger)
	}

	logger.Printf("raftd node %d listening on %s, cluster %v, state in %s",
		*id, selfAddr, ids, storage.Path())
	node.Start()

	go watchRole(node, logger)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	<-sigs

	logger.Printf("shutting down node %d", *id)
	node.Stop()
	transport.Close()
}

// ---------------------------------------------------------------------------
// RPC server
// ---------------------------------------------------------------------------

// rpcServer adapts the node to net/rpc's method signature requirements.
type rpcServer struct{ node *raft.Node }

func (s *rpcServer) RequestVote(args *raft.RequestVoteArgs, reply *raft.RequestVoteReply) error {
	*reply = s.node.HandleRequestVote(*args)
	return nil
}

func (s *rpcServer) AppendEntries(args *raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) error {
	*reply = s.node.HandleAppendEntries(*args)
	return nil
}

func serveRPC(addr string, node *raft.Node) (net.Listener, error) {
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", &rpcServer{node: node}); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return // listener closed
			}
			go server.ServeConn(conn)
		}
	}()
	return ln, nil
}

// ---------------------------------------------------------------------------
// TCP transport
// ---------------------------------------------------------------------------

// TCPTransport is the production implementation of raft.Transport: one lazily
// dialled, cached net/rpc client per peer.
//
// Every failure mode collapses to raft.ErrUnreachable, because Raft genuinely
// does not care why it could not reach a peer. A refused connection, a dropped
// packet and a slow peer are the same event: a vote that did not arrive.
type TCPTransport struct {
	mu      sync.Mutex
	addrs   map[int]string
	clients map[int]*rpc.Client
	closed  bool

	dialTimeout time.Duration
	callTimeout time.Duration
}

// NewTCPTransport builds a transport over the given id -> host:port map.
func NewTCPTransport(addrs map[int]string, callTimeout time.Duration) *TCPTransport {
	return &TCPTransport{
		addrs:       addrs,
		clients:     make(map[int]*rpc.Client),
		dialTimeout: callTimeout,
		callTimeout: callTimeout,
	}
}

func (t *TCPTransport) SendRequestVote(to int, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	var reply raft.RequestVoteReply
	err := t.call(to, "Raft.RequestVote", &args, &reply)
	return reply, err
}

func (t *TCPTransport) SendAppendEntries(to int, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	var reply raft.AppendEntriesReply
	err := t.call(to, "Raft.AppendEntries", &args, &reply)
	return reply, err
}

func (t *TCPTransport) call(to int, method string, args, reply any) error {
	client, err := t.client(to)
	if err != nil {
		return raft.ErrUnreachable
	}

	done := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(t.callTimeout)
	defer timer.Stop()

	select {
	case call := <-done.Done:
		if call.Error != nil {
			// A broken connection must be discarded, or every subsequent call
			// to a peer that restarted would fail forever.
			t.drop(to, client)
			return raft.ErrUnreachable
		}
		return nil
	case <-timer.C:
		// A peer slower than the RPC deadline is, for election purposes,
		// simply a peer that did not answer. Drop the connection so the next
		// attempt starts clean.
		t.drop(to, client)
		return raft.ErrUnreachable
	}
}

func (t *TCPTransport) client(to int) (*rpc.Client, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, raft.ErrUnreachable
	}
	if c, ok := t.clients[to]; ok {
		t.mu.Unlock()
		return c, nil
	}
	addr, ok := t.addrs[to]
	t.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("unknown peer %d", to)
	}

	// Dial outside the lock: a slow DNS lookup or a black-holed host must not
	// block RPCs to healthy peers.
	conn, err := net.DialTimeout("tcp", addr, t.dialTimeout)
	if err != nil {
		return nil, err
	}
	client := rpc.NewClient(conn)

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		client.Close()
		return nil, raft.ErrUnreachable
	}
	// Another goroutine may have dialled the same peer concurrently; keep one.
	if existing, ok := t.clients[to]; ok {
		client.Close()
		return existing, nil
	}
	t.clients[to] = client
	return client, nil
}

// drop discards a dead client, but only if it is still the cached one — a
// concurrent caller may already have replaced it.
func (t *TCPTransport) drop(to int, stale *rpc.Client) {
	t.mu.Lock()
	current, ok := t.clients[to]
	if ok && current == stale {
		delete(t.clients, to)
	} else {
		stale = nil
	}
	t.mu.Unlock()
	if stale != nil {
		stale.Close()
	}
}

// Close tears down every cached connection.
func (t *TCPTransport) Close() {
	t.mu.Lock()
	clients := make([]*rpc.Client, 0, len(t.clients))
	for _, c := range t.clients {
		clients = append(clients, c)
	}
	t.clients = make(map[int]*rpc.Client)
	t.closed = true
	t.mu.Unlock()

	for _, c := range clients {
		c.Close()
	}
}

// ---------------------------------------------------------------------------
// Observability
// ---------------------------------------------------------------------------

// serveStatus exposes the node's role and term. These are exactly the two
// series worth graphing: a leadership change is visible as a role flip on one
// node and a simultaneous term bump on all of them.
func serveStatus(addr string, node *raft.Node, logger *log.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		s := node.Status()
		m := node.Metrics()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":                s.ID,
			"role":              s.Role.String(),
			"term":              s.Term,
			"voted_for":         s.VotedFor,
			"leader_id":         s.LeaderID,
			"config_version":    s.ConfigVersion,
			"elections_started": m.ElectionsStarted,
			"leaderships_won":   m.LeadershipsWon,
			"step_downs":        m.StepDowns,
			"votes_granted":     m.VotesGranted,
			"votes_refused":     m.VotesRefused,
			"heartbeats_sent":   m.HeartbeatsSent,
			"rpcs_failed":       m.RPCsFailed,
		})
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Printf("status server: %v", err)
	}
}

// watchRole logs every role or term change, so a terminal running raftd shows
// the election happening.
func watchRole(node *raft.Node, logger *log.Logger) {
	last := node.Status()
	logger.Printf("state: %s", last)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		s := node.Status()
		if s.Stopped {
			return
		}
		if s.Role != last.Role || s.Term != last.Term || s.LeaderID != last.LeaderID {
			logger.Printf("state: %s", s)
			last = s
		}
	}
}

// ---------------------------------------------------------------------------
// flags
// ---------------------------------------------------------------------------

// parsePeers reads "0=127.0.0.1:9000,1=127.0.0.1:9001".
func parsePeers(s string) (map[int]string, error) {
	out := make(map[int]string)
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("entry %q is not id=host:port", part)
		}
		id, err := strconv.Atoi(strings.TrimSpace(k))
		if err != nil {
			return nil, fmt.Errorf("entry %q: bad id: %w", part, err)
		}
		addr := strings.TrimSpace(v)
		if addr == "" {
			return nil, fmt.Errorf("entry %q: empty address", part)
		}
		if _, exists := out[id]; exists {
			return nil, fmt.Errorf("duplicate id %d", id)
		}
		out[id] = addr
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no peers given")
	}
	return out, nil
}
