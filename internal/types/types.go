// Package types: TEMPORARY copy of V5 section 4.1.
// This file belongs to R1 (task R1-W1-01). Replace it with R1's version.
package types

type NodeID uint64
type Term uint64
type LogIndex uint64
type CommandOp uint8

const (
	OpPut    CommandOp = 0
	OpDelete CommandOp = 1
	OpNoOp   CommandOp = 2
)

type Command struct {
	Op    CommandOp
	Key   string
	Value []byte
}

type LogEntry struct {
	Index   LogIndex
	Term    Term
	Command Command
}

type Metadata struct {
	CurrentTerm Term
	HasVotedFor bool
	VotedFor    NodeID // meaningful only if HasVotedFor is true
}
