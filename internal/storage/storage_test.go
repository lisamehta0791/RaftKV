package storage

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"raftkv/internal/types"
)

func sample() []types.LogEntry {
	return []types.LogEntry{
		{Index: 1, Term: 1, Command: types.Command{Op: types.OpNoOp}},
		{Index: 2, Term: 1, Command: types.Command{Op: types.OpPut, Key: "name", Value: []byte("Lisa")}},
		{Index: 3, Term: 2, Command: types.Command{Op: types.OpDelete, Key: "name"}},
	}
}

func open(t *testing.T, dir string) *FileStorage {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestEntriesSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	s.AppendRecords(sample()[:2])
	s.Close()

	s = open(t, dir)
	s.AppendRecords(sample()[2:])
	got, err := s.ReadAll()
	if err != nil || !reflect.DeepEqual(got, sample()) {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestMetadataSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	if _, present, err := s.LoadMetadata(); present || err != nil {
		t.Fatal("first boot should have no metadata")
	}
	want := types.Metadata{CurrentTerm: 5, HasVotedFor: true, VotedFor: 2}
	s.PersistMetadata(want)
	s.Close()

	got, present, err := open(t, dir).LoadMetadata()
	if err != nil || !present || got != want {
		t.Fatalf("got %+v present=%v err=%v", got, present, err)
	}
}

func TestDamagedWALIsRejected(t *testing.T) {
	for name, damage := range map[string]func([]byte) []byte{
		"flipped byte": func(b []byte) []byte { b[len(b)-6] ^= 0xFF; return b },
		"cut off tail": func(b []byte) []byte { return b[:len(b)-3] },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := open(t, dir)
			s.AppendRecords(sample())
			s.Close()
			path := filepath.Join(dir, "wal")
			b, _ := os.ReadFile(path)
			os.WriteFile(path, damage(b), 0o600)
			if _, err := Open(dir); err == nil {
				t.Fatal("damaged WAL was accepted")
			}
		})
	}
}

func TestOversizedRecordIsRefused(t *testing.T) {
	_, err := encodeRecord(types.LogEntry{Index: 1, Term: 1,
		Command: types.Command{Op: types.OpPut, Key: "k", Value: make([]byte, maxRecordSize)}})
	if err == nil {
		t.Fatal("oversized record was accepted")
	}
}
