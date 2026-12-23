package harness

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/wguo7/raft-kv/raft"
	"github.com/wguo7/raft-kv/transport"
)

// Wire selects how the simulated network delivers a message once it has
// decided to deliver it (after drops, delays and partitions):
//
//	RAFTKV_WIRE=direct (default)  call the receiving node's handler in-process
//	RAFTKV_WIRE=grpc              send it through the real gRPC transport: the
//	                              message is encoded as Protocol Buffers and
//	                              crosses a loopback HTTP/2 connection to a gRPC
//	                              server in front of the receiving node
//
// Faults stay in the simulated network either way, so every test schedule runs
// unchanged on both wires.
//
// It is read inside each test, not in a package variable: go test only tracks
// environment variables read while tests run, and would otherwise answer a
// RAFTKV_WIRE=grpc run with the cached result of an in-process one.
func Wire() string { return os.Getenv("RAFTKV_WIRE") }

// GRPCCalls counts messages delivered over gRPC, so a run can show it used the wire.
var GRPCCalls atomic.Int64

// grpcLink stands in for a node in the simulated network and forwards each
// delivered message to that node's gRPC server.
type grpcLink struct {
	id     int
	client *transport.GRPC
	server *grpc.Server
}

func startGRPC(id int, node raft.Handler) (*grpcLink, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	srv := transport.NewGRPCServer(node)
	go srv.Serve(l)
	return &grpcLink{id: id, client: transport.NewGRPC(map[int]string{id: l.Addr().String()}), server: srv}, nil
}

func (g *grpcLink) stop() {
	g.client.Close()
	g.server.Stop()
}

const linkTimeout = 2 * time.Second

func (g *grpcLink) HandleRequestVote(a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), linkTimeout)
	defer cancel()
	GRPCCalls.Add(1)
	return g.client.RequestVote(ctx, g.id, a)
}

func (g *grpcLink) HandleAppendEntries(a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), linkTimeout)
	defer cancel()
	GRPCCalls.Add(1)
	return g.client.AppendEntries(ctx, g.id, a)
}

func (g *grpcLink) HandleInstallSnapshot(a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), linkTimeout)
	defer cancel()
	GRPCCalls.Add(1)
	return g.client.InstallSnapshot(ctx, g.id, a)
}
