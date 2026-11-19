package transport

// gRPC transport: Raft RPCs as Protocol Buffers messages (proto/raft.proto)
// over one HTTP/2 connection per peer. This is the default node-to-node
// transport; the net/rpc one in tcp.go stays behind kvnode's -transport flag.

import (
	"context"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/wguo7/raft-kv/proto/raftpb"
	"github.com/wguo7/raft-kv/raft"
)

// maxMsg bounds one message. An AppendEntries batch or a snapshot (sent in one
// message) of a large store exceeds gRPC's 4 MB default.
const maxMsg = 256 << 20

var backoffConfig = backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second}

// NewGRPCServer returns a gRPC server answering Raft RPCs with h. The caller
// runs it with Serve(listener) and stops it with Stop.
func NewGRPCServer(h raft.Handler) *grpc.Server {
	s := grpc.NewServer(grpc.MaxRecvMsgSize(maxMsg), grpc.MaxSendMsgSize(maxMsg),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}))
	raftpb.RegisterRaftServer(s, &grpcService{h: h})
	return s
}

// ServeGRPC answers Raft RPCs on l until l is closed.
func ServeGRPC(l net.Listener, h raft.Handler) error {
	return NewGRPCServer(h).Serve(l)
}

type grpcService struct {
	raftpb.UnimplementedRaftServer
	h raft.Handler
}

func (s *grpcService) RequestVote(_ context.Context, in *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	r, err := s.h.HandleRequestVote(voteArgsFromPB(in))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &raftpb.RequestVoteResponse{Term: r.Term, VoteGranted: r.VoteGranted}, nil
}

func (s *grpcService) AppendEntries(_ context.Context, in *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	r, err := s.h.HandleAppendEntries(appendArgsFromPB(in))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &raftpb.AppendEntriesResponse{Term: r.Term, Success: r.Success,
		ConflictIndex: r.ConflictIndex, ConflictTerm: r.ConflictTerm}, nil
}

func (s *grpcService) InstallSnapshot(_ context.Context, in *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	r, err := s.h.HandleInstallSnapshot(&raft.InstallSnapshotArgs{Term: in.Term, LeaderID: int(in.LeaderId),
		LastIncludedIndex: in.LastIncludedIndex, LastIncludedTerm: in.LastIncludedTerm, Data: in.Data})
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &raftpb.InstallSnapshotResponse{Term: r.Term}, nil
}

// GRPC is a raft.Transport over gRPC. Connections are created lazily, one per
// peer; gRPC reconnects on its own after a peer restarts, so a broken
// connection is never dropped by hand as in the TCP transport.
type GRPC struct {
	addrs map[int]string
	mu    sync.Mutex
	conns map[int]*grpc.ClientConn
}

func NewGRPC(addrs map[int]string) *GRPC {
	return &GRPC{addrs: addrs, conns: map[int]*grpc.ClientConn{}}
}

func (t *GRPC) client(to int) (raftpb.RaftClient, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.conns[to]; c != nil {
		return raftpb.NewRaftClient(c), nil
	}
	c, err := grpc.NewClient(t.addrs[to],
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsg), grpc.MaxCallSendMsgSize(maxMsg)),
		// Every call is bounded by the caller's deadline, so a peer that dies
		// without closing its socket (docker kill, a dropped link) costs one
		// timed-out RPC. Keepalive then finds the dead connection and closes it,
		// so later calls redial instead of writing into it.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 2 * time.Second, PermitWithoutStream: true}),
		// Redial a restarted peer quickly: Raft heartbeats every 50 ms, and the
		// default backoff (1 s base, up to 120 s) would leave a recovered
		// follower unreachable for far longer than an election timeout.
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoffConfig, MinConnectTimeout: time.Second}))
	if err != nil {
		return nil, err
	}
	t.conns[to] = c
	return raftpb.NewRaftClient(c), nil
}

// Close closes every peer connection.
func (t *GRPC) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, c := range t.conns {
		c.Close()
		delete(t.conns, id)
	}
}

func (t *GRPC) RequestVote(ctx context.Context, to int, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	c, err := t.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.RequestVote(ctx, &raftpb.RequestVoteRequest{Term: args.Term, CandidateId: int64(args.CandidateID),
		LastLogIndex: args.LastLogIndex, LastLogTerm: args.LastLogTerm, PreVote: args.PreVote})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: r.Term, VoteGranted: r.VoteGranted}, nil
}

func (t *GRPC) AppendEntries(ctx context.Context, to int, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	c, err := t.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.AppendEntries(ctx, appendArgsToPB(args))
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{Term: r.Term, Success: r.Success, ConflictIndex: r.ConflictIndex,
		ConflictTerm: r.ConflictTerm}, nil
}

func (t *GRPC) InstallSnapshot(ctx context.Context, to int, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	c, err := t.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.InstallSnapshot(ctx, &raftpb.InstallSnapshotRequest{Term: args.Term, LeaderId: int64(args.LeaderID),
		LastIncludedIndex: args.LastIncludedIndex, LastIncludedTerm: args.LastIncludedTerm, Data: args.Data})
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: r.Term}, nil
}

func voteArgsFromPB(in *raftpb.RequestVoteRequest) *raft.RequestVoteArgs {
	return &raft.RequestVoteArgs{Term: in.Term, CandidateID: int(in.CandidateId), LastLogIndex: in.LastLogIndex,
		LastLogTerm: in.LastLogTerm, PreVote: in.PreVote}
}

func appendArgsToPB(a *raft.AppendEntriesArgs) *raftpb.AppendEntriesRequest {
	es := make([]*raftpb.Entry, len(a.Entries))
	for i, e := range a.Entries {
		es[i] = &raftpb.Entry{Index: e.Index, Term: e.Term, Data: e.Data, Noop: e.Data == nil}
	}
	return &raftpb.AppendEntriesRequest{Term: a.Term, LeaderId: int64(a.LeaderID), PrevLogIndex: a.PrevLogIndex,
		PrevLogTerm: a.PrevLogTerm, Entries: es, LeaderCommit: a.LeaderCommit}
}

func appendArgsFromPB(in *raftpb.AppendEntriesRequest) *raft.AppendEntriesArgs {
	var es []raft.Entry
	if len(in.Entries) > 0 {
		es = make([]raft.Entry, len(in.Entries))
	}
	for i, e := range in.Entries {
		d := e.Data
		if e.Noop {
			d = nil
		} else if d == nil {
			d = []byte{} // an empty command stays a command
		}
		es[i] = raft.Entry{Index: e.Index, Term: e.Term, Data: d}
	}
	return &raft.AppendEntriesArgs{Term: in.Term, LeaderID: int(in.LeaderId), PrevLogIndex: in.PrevLogIndex,
		PrevLogTerm: in.PrevLogTerm, Entries: es, LeaderCommit: in.LeaderCommit}
}
