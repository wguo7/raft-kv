package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

// Checks that what FileStorage reloads after a crash is a log Raft allows.

var errCrashed = errors.New("simulated crash")

// crashStorage lets the first `left` writes through to a FileStorage, then
// fails every later one, as if the process had died at that point.
type crashStorage struct {
	*FileStorage
	left int
}

func (c *crashStorage) step() error {
	if c.left == 0 {
		return errCrashed
	}
	c.left--
	return nil
}

func (c *crashStorage) SetState(term uint64, votedFor int) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.FileStorage.SetState(term, votedFor)
}

func (c *crashStorage) SaveSnapshot(index, term uint64, data []byte) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.FileStorage.SaveSnapshot(index, term, data)
}

func (c *crashStorage) Append(entries []Entry) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.FileStorage.Append(entries)
}

func (c *crashStorage) TruncateFrom(index uint64) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.FileStorage.TruncateFrom(index)
}

func (c *crashStorage) Sync() error {
	if err := c.step(); err != nil {
		return err
	}
	return c.FileStorage.Sync()
}

func terms(from, to, term uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Index: i, Term: term, Data: []byte(fmt.Sprintf("%d@%d", i, term))})
	}
	return out
}

func reload(t *testing.T, dir string) (*FileStorage, PersistentState) {
	t.Helper()
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	return s, st
}

// A follower holding a stale suffix (term 1, indexes 1-20) installs a snapshot
// through index 10 of term 2. Wherever the crash lands, the reloaded log must
// not hold the snapshot together with entries that conflict with it.
func TestInstallSnapshotCrashNeverRevivesConflictingEntries(t *testing.T) {
	for crashAfter := 0; ; crashAfter++ {
		dir := t.TempDir()
		fs, err := OpenFileStorage(dir)
		if err != nil {
			t.Fatal(err)
		}
		fs.Load()
		fs.SetState(2, noVote)
		fs.Append(terms(1, 20, 1))
		fs.Sync()
		fs.seg.Close()

		fs, _ = OpenFileStorage(dir) // the node loads it below
		n := quietNode(t, &crashStorage{FileStorage: fs, left: crashAfter})
		_, err = n.HandleInstallSnapshot(&InstallSnapshotArgs{
			Term: 2, LeaderID: 2, LastIncludedIndex: 10, LastIncludedTerm: 2, Data: []byte("snap"),
		})
		if err != nil && !errors.Is(err, errCrashed) {
			t.Fatal(err)
		}
		n.Stop()
		fs.seg.Close() // buffered records are lost, as in a crash

		s, st := reload(t, dir)
		s.Close()
		if st.SnapIndex == 10 && len(st.Entries) != 0 {
			t.Errorf("crash after %d writes: snapshot 10 (term 2) reloaded with %d stale entries, first %d (term %d)",
				crashAfter, len(st.Entries), st.Entries[0].Index, st.Entries[0].Term)
		}
		if err == nil {
			if st.SnapIndex != 10 {
				t.Fatalf("install succeeded but snapshot index is %d", st.SnapIndex)
			}
			return
		}
	}
}

// A truncation recorded in a later segment must survive as long as the
// segment holding the entries it removed.
func TestFileStorageSnapshotKeepsTruncation(t *testing.T) {
	dir := t.TempDir()
	s, _ := reload(t, dir)
	s.Append(terms(1, 20, 1))
	s.Sync()
	s.SaveSnapshot(5, 1, []byte("s5")) // starts segment 2; segment 1 still holds 6-20
	s.TruncateFrom(11)                 // a new leader overwrites the suffix
	s.Append(terms(11, 12, 2))
	s.Sync()
	s.SaveSnapshot(12, 2, []byte("s12")) // covers all of segment 2, not segment 1
	s.Close()

	s, st := reload(t, dir)
	defer s.Close()
	if st.SnapIndex != 12 {
		t.Fatalf("snapshot index %d, want 12", st.SnapIndex)
	}
	checkEntries(t, st.Entries, nil)
}

// Random appends, truncations, local and installed snapshots and restarts,
// compared with a plain in-memory log after every restart.
func TestFileStorageMatchesModel(t *testing.T) {
	for seed := int64(0); seed < 25; seed++ {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		s, _ := reload(t, dir)
		var snap uint64
		var log []Entry // entries snap+1 .. last
		term := uint64(1)
		for op := 0; op < 60; op++ {
			last := snap + uint64(len(log))
			switch r := rng.Intn(10); {
			case r < 4:
				e := terms(last+1, last+1+uint64(rng.Intn(8)), term)
				s.Append(e)
				log = append(log, e...)
			case r < 6 && len(log) > 0:
				k := rng.Intn(len(log))
				s.TruncateFrom(log[k].Index)
				log = log[:k:k]
				term++
			case r < 8 && len(log) > 0:
				k := rng.Intn(len(log))
				s.SaveSnapshot(log[k].Index, log[k].Term, []byte("local"))
				snap, log = log[k].Index, log[k+1:]
			case r == 8: // an installed snapshot that conflicts with or passes our log
				term++
				idx := snap + 1 + uint64(rng.Intn(len(log)+5))
				if last > idx {
					s.TruncateFrom(idx + 1)
					s.Sync()
				}
				s.SaveSnapshot(idx, term, []byte("installed"))
				snap, log = idx, nil
			case r == 9:
				s.Sync()
				s.Close()
				var st PersistentState
				s, st = reload(t, dir)
				if st.SnapIndex != snap {
					t.Fatalf("seed %d op %d: snapshot index %d, want %d", seed, op, st.SnapIndex, snap)
				}
				if len(st.Entries) != len(log) {
					t.Fatalf("seed %d op %d: %d entries after reload, want %d", seed, op, len(st.Entries), len(log))
				}
				checkEntries(t, st.Entries, log)
			}
		}
		s.Close()
	}
}
