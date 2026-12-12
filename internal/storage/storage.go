// Package storage saves the Raft log, term and vote to disk (role R3).
//
// Storage is not safe for concurrent use: the caller holds the Raft lock.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"

	"raftkv/internal/types"
)

// Storage is the interface from V5 section 4.4.
type Storage interface {
	LoadMetadata() (m types.Metadata, present bool, err error)
	PersistMetadata(m types.Metadata) error
	AppendRecords(entries []types.LogEntry) error
	ReadAll() ([]types.LogEntry, error)
	TruncateFrom(index types.LogIndex) error
	Close() error
}

// FileStorage keeps everything in two files inside one directory.
type FileStorage struct {
	dir       string
	wal       *os.File
	lastIndex types.LogIndex
	offsetOf  map[types.LogIndex]int64 // where each record starts in the WAL
}

var _ Storage = (*FileStorage)(nil)

// Open opens (or creates) the data directory and checks the existing WAL.
func Open(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	wal, err := os.OpenFile(filepath.Join(dir, "wal"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	// Make sure the new file's name is on disk too.
	if err := syncDir(dir); err != nil {
		wal.Close()
		return nil, err
	}
	s := &FileStorage{dir: dir, wal: wal}
	if _, err := s.ReadAll(); err != nil {
		wal.Close()
		return nil, err
	}
	return s, nil
}

// AppendRecords adds entries to the end of the WAL and fsyncs before returning.
func (s *FileStorage) AppendRecords(entries []types.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	var buf []byte
	offsets := make([]int64, len(entries))
	end, err := s.wal.Seek(0, io.SeekEnd)
	if err != nil {
		fatal("find end of WAL", err)
	}
	for i, e := range entries {
		if want := s.lastIndex + 1 + types.LogIndex(i); e.Index != want {
			panic(fmt.Sprintf("storage: got index %d, want %d", e.Index, want))
		}
		rec, err := encodeRecord(e)
		if err != nil {
			fatal("encode record", err)
		}
		offsets[i] = end + int64(len(buf))
		buf = append(buf, rec...)
	}
	// Write returns an error on a short write, so this covers both cases.
	if _, err := s.wal.Write(buf); err != nil {
		fatal("write WAL", err)
	}
	if err := s.wal.Sync(); err != nil {
		fatal("fsync WAL", err)
	}
	for i, e := range entries {
		s.offsetOf[e.Index] = offsets[i]
	}
	s.lastIndex = entries[len(entries)-1].Index
	return nil
}

// ReadAll reads the WAL from the start and checks every record.
// Week 1: any bad record, including a half-written one, is an error.
// Repairing a half-written last record is task R3-W3-01.
func (s *FileStorage) ReadAll() ([]types.LogEntry, error) {
	data, err := os.ReadFile(filepath.Join(s.dir, "wal"))
	if err != nil {
		return nil, err
	}
	var entries []types.LogEntry
	offsets := map[types.LogIndex]int64{}
	var prevIndex types.LogIndex
	var prevTerm types.Term
	for pos := 0; pos < len(data); {
		e, n, err := decodeRecord(data[pos:])
		if err != nil {
			return nil, fmt.Errorf("WAL byte %d: %w", pos, err)
		}
		if e.Index != prevIndex+1 || e.Term < prevTerm {
			return nil, fmt.Errorf("WAL byte %d: entry out of order", pos)
		}
		offsets[e.Index] = int64(pos)
		entries = append(entries, e)
		prevIndex, prevTerm = e.Index, e.Term
		pos += n
	}
	s.offsetOf, s.lastIndex = offsets, prevIndex
	return entries, nil
}

// TruncateFrom is task R3-W2-01 (Week 2).
func (s *FileStorage) TruncateFrom(types.LogIndex) error {
	panic("storage: TruncateFrom not yet implemented")
}

// Metadata file: [term 8][hasVoted 1][votedFor 8][crc32 4]
const metadataSize = 21

// PersistMetadata saves term and vote: temp file, fsync, rename, fsync directory.
func (s *FileStorage) PersistMetadata(m types.Metadata) error {
	buf := binary.BigEndian.AppendUint64(nil, uint64(m.CurrentTerm))
	var voted byte
	if m.HasVotedFor {
		voted = 1
	}
	buf = append(buf, voted)
	buf = binary.BigEndian.AppendUint64(buf, uint64(m.VotedFor))
	buf = binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf))

	tmp := filepath.Join(s.dir, "metadata.tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		fatal("create metadata.tmp", err)
	}
	if _, err := f.Write(buf); err != nil {
		fatal("write metadata", err)
	}
	if err := f.Sync(); err != nil {
		fatal("fsync metadata", err)
	}
	if err := f.Close(); err != nil {
		fatal("close metadata", err)
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, "metadata")); err != nil {
		fatal("rename metadata", err)
	}
	if err := syncDir(s.dir); err != nil {
		fatal("fsync data directory", err)
	}
	return nil
}

// LoadMetadata returns present=false on a first boot.
func (s *FileStorage) LoadMetadata() (types.Metadata, bool, error) {
	var m types.Metadata
	buf, err := os.ReadFile(filepath.Join(s.dir, "metadata"))
	if errors.Is(err, os.ErrNotExist) {
		return m, false, nil
	}
	if err != nil {
		return m, false, err
	}
	if len(buf) != metadataSize || crc32.ChecksumIEEE(buf[:17]) != binary.BigEndian.Uint32(buf[17:]) {
		return m, false, errors.New("metadata file is damaged")
	}
	m.CurrentTerm = types.Term(binary.BigEndian.Uint64(buf))
	m.HasVotedFor = buf[8] == 1
	m.VotedFor = types.NodeID(binary.BigEndian.Uint64(buf[9:]))
	return m, true, nil
}

// Close closes the WAL file.
func (s *FileStorage) Close() error { return s.wal.Close() }

// A failed save must stop the node (V5 section 4.4).
func fatal(what string, err error) {
	slog.Error("storage failure", "during", what, "err", err)
	os.Exit(1)
}

// Windows cannot fsync a folder, so this step is skipped there.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
