package storage

import (
	"time"

	"raftkv/internal/types"
)

// Mock is an in-memory Storage for other people's tests (task R3-W1-02).
// Set Err to make saves fail, or Delay to make them slow.
type Mock struct {
	Meta    types.Metadata
	HasMeta bool
	Entries []types.LogEntry
	Err     error
	Delay   time.Duration
}

var _ Storage = (*Mock)(nil)

func (m *Mock) wait() error { time.Sleep(m.Delay); return m.Err }

func (m *Mock) LoadMetadata() (types.Metadata, bool, error) { return m.Meta, m.HasMeta, m.Err }

func (m *Mock) PersistMetadata(md types.Metadata) error {
	if err := m.wait(); err != nil {
		return err
	}
	m.Meta, m.HasMeta = md, true
	return nil
}

func (m *Mock) AppendRecords(entries []types.LogEntry) error {
	if err := m.wait(); err != nil {
		return err
	}
	m.Entries = append(m.Entries, entries...)
	return nil
}

func (m *Mock) ReadAll() ([]types.LogEntry, error) {
	return append([]types.LogEntry(nil), m.Entries...), m.Err
}

func (m *Mock) TruncateFrom(index types.LogIndex) error {
	if err := m.wait(); err != nil {
		return err
	}
	for i, e := range m.Entries {
		if e.Index >= index {
			m.Entries = m.Entries[:i]
			break
		}
	}
	return nil
}

func (m *Mock) Close() error { return nil }
