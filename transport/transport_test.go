package transport

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/wguo7/raft-kv/raft"
)

// echo records what it receives and answers with fixed replies, so a test can
// check that every field crosses the wire unchanged in both directions.
type echo struct {
	vote *raft.RequestVoteArgs
	app  *raft.AppendEntriesArgs
	snap *raft.InstallSnapshotArgs
	fail bool
}

func (e *echo) HandleRequestVote(a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	e.vote = a
	return &raft.RequestVoteReply{Term: 9, VoteGranted: true}, nil
}

func (e *echo) HandleAppendEntries(a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	e.app = a
	if e.fail {
		return nil, errors.New("node stopped")
	}
	return &raft.AppendEntriesReply{Term: 7, Success: false, ConflictIndex: 41, ConflictTerm: 3}, nil
}

func (e *echo) HandleInstallSnapshot(a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	e.snap = a
	return &raft.InstallSnapshotReply{Term: 12}, nil
}

type wire struct {
	name  string
	start func(t *testing.T, h raft.Handler) raft.Transport
}

var wires = []wire{
	{"grpc", func(t *testing.T, h raft.Handler) raft.Transport {
		l := listen(t)
		s := NewGRPCServer(h)
		go s.Serve(l)
		tr := NewGRPC(map[int]string{2: l.Addr().String()})
		t.Cleanup(func() { tr.Close(); s.Stop() })
		return tr
	}},
	{"tcp", func(t *testing.T, h raft.Handler) raft.Transport {
		l := listen(t)
		go Serve(l, h)
		t.Cleanup(func() { l.Close() })
		return NewTCP(map[int]string{2: l.Addr().String()})
	}},
}

func listen(t *testing.T) net.Listener {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestRoundTrip(t *testing.T) {
	for _, w := range wires {
		t.Run(w.name, func(t *testing.T) {
			h := &echo{}
			tr := w.start(t, h)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			va := &raft.RequestVoteArgs{Term: 8, CandidateID: 3, LastLogIndex: 100, LastLogTerm: 7, PreVote: true}
			vr, err := tr.RequestVote(ctx, 2, va)
			if err != nil || !reflect.DeepEqual(h.vote, va) || vr.Term != 9 || !vr.VoteGranted {
				t.Fatalf("RequestVote: err %v, received %+v, reply %+v", err, h.vote, vr)
			}

			aa := &raft.AppendEntriesArgs{Term: 7, LeaderID: 1, PrevLogIndex: 40, PrevLogTerm: 6, LeaderCommit: 39,
				Entries: []raft.Entry{{Index: 41, Term: 7, Data: nil}, {Index: 42, Term: 7, Data: []byte("set k v")}}}
			ar, err := tr.AppendEntries(ctx, 2, aa)
			if err != nil || !reflect.DeepEqual(h.app, aa) {
				t.Fatalf("AppendEntries: err %v, received %+v", err, h.app)
			}
			if ar.Term != 7 || ar.Success || ar.ConflictIndex != 41 || ar.ConflictTerm != 3 {
				t.Fatalf("AppendEntries reply %+v", ar)
			}

			// A heartbeat carries no entries.
			hb := &raft.AppendEntriesArgs{Term: 7, LeaderID: 1, PrevLogIndex: 42, PrevLogTerm: 7, LeaderCommit: 42}
			if _, err := tr.AppendEntries(ctx, 2, hb); err != nil || len(h.app.Entries) != 0 {
				t.Fatalf("heartbeat: err %v, entries %v", err, h.app.Entries)
			}

			sa := &raft.InstallSnapshotArgs{Term: 12, LeaderID: 1, LastIncludedIndex: 500, LastIncludedTerm: 11,
				Data: make([]byte, 8<<20)} // above gRPC's 4 MB default message limit
			sa.Data[len(sa.Data)-1] = 1
			sr, err := tr.InstallSnapshot(ctx, 2, sa)
			if err != nil || !reflect.DeepEqual(h.snap, sa) || sr.Term != 12 {
				t.Fatalf("InstallSnapshot: err %v, reply %+v", err, sr)
			}

			h.fail = true
			if _, err := tr.AppendEntries(ctx, 2, aa); err == nil {
				t.Fatal("a handler error must reach the caller")
			}
		})
	}
}

// The no-op entry (Data == nil) and an empty command (Data == []byte{}) mean
// different things to the log; gRPC must keep them apart.
func TestNoopVersusEmptyCommand(t *testing.T) {
	h := &echo{}
	tr := wires[0].start(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	aa := &raft.AppendEntriesArgs{Term: 1, Entries: []raft.Entry{{Index: 1, Term: 1, Data: nil}, {Index: 2, Term: 1, Data: []byte{}}}}
	if _, err := tr.AppendEntries(ctx, 2, aa); err != nil {
		t.Fatal(err)
	}
	if h.app.Entries[0].Data != nil || h.app.Entries[1].Data == nil {
		t.Fatalf("no-op/empty mixed up: %#v", h.app.Entries)
	}
}

// A peer that is down returns an error within the caller's deadline, and the
// same transport reaches it again once it is back on the same address.
func TestPeerRestart(t *testing.T) {
	l := listen(t)
	addr := l.Addr().String()
	s := NewGRPCServer(&echo{})
	go s.Serve(l)
	tr := NewGRPC(map[int]string{2: addr})
	defer tr.Close()
	ctx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), time.Second)
	}
	c1, x1 := ctx()
	defer x1()
	if _, err := tr.RequestVote(c1, 2, &raft.RequestVoteArgs{Term: 1}); err != nil {
		t.Fatal(err)
	}
	s.Stop()
	c2, x2 := ctx()
	defer x2()
	start := time.Now()
	if _, err := tr.RequestVote(c2, 2, &raft.RequestVoteArgs{Term: 1}); err == nil {
		t.Fatal("call to a stopped peer succeeded")
	}
	if d := time.Since(start); d > 1100*time.Millisecond {
		t.Fatalf("call to a stopped peer took %v", d)
	}
	l2, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skip("port taken by another process:", err)
	}
	s2 := NewGRPCServer(&echo{})
	go s2.Serve(l2)
	defer s2.Stop()
	deadline := time.Now().Add(3 * time.Second)
	for {
		c3, x3 := ctx()
		_, err := tr.RequestVote(c3, 2, &raft.RequestVoteArgs{Term: 1})
		x3()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("not reconnected 3 s after restart: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
