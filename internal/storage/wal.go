package storage

// WAL record layout (V5 sections 8.1 and 8.2), all numbers big-endian:
//
//	[recordLen 4][index 8][term 8][type 1][commandLen 4][command][crc32 4]
//	command = [op 1][keyLen 4][key][valueLen 4][value]

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"raftkv/internal/types"
)

const (
	recordEntry   = 1
	maxRecordSize = 8 << 20 // 8 MiB
	headerSize    = 8 + 8 + 1 + 4
)

func checkCommand(c types.Command) error {
	switch {
	case c.Op == types.OpPut && c.Key != "":
		return nil
	case c.Op == types.OpDelete && c.Key != "" && len(c.Value) == 0:
		return nil
	case c.Op == types.OpNoOp && c.Key == "" && len(c.Value) == 0:
		return nil
	}
	return fmt.Errorf("invalid command (op %d)", c.Op)
}

func encodeCommand(c types.Command) []byte {
	b := []byte{byte(c.Op)}
	b = binary.BigEndian.AppendUint32(b, uint32(len(c.Key)))
	b = append(b, c.Key...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(c.Value)))
	return append(b, c.Value...)
}

func decodeCommand(b []byte) (types.Command, error) {
	var c types.Command
	bad := errors.New("command lengths do not match")
	if len(b) < 9 {
		return c, bad
	}
	c.Op = types.CommandOp(b[0])
	keyLen := uint64(binary.BigEndian.Uint32(b[1:]))
	rest := b[5:]
	if keyLen+4 > uint64(len(rest)) {
		return c, bad
	}
	c.Key = string(rest[:keyLen])
	rest = rest[keyLen:]
	valueLen := uint64(binary.BigEndian.Uint32(rest))
	rest = rest[4:]
	if valueLen != uint64(len(rest)) {
		return c, bad
	}
	if valueLen > 0 {
		c.Value = append([]byte(nil), rest...)
	}
	return c, checkCommand(c)
}

func encodeRecord(e types.LogEntry) ([]byte, error) {
	if err := checkCommand(e.Command); err != nil {
		return nil, err
	}
	cmd := encodeCommand(e.Command)
	recordLen := headerSize + len(cmd) + 4
	if recordLen > maxRecordSize {
		return nil, fmt.Errorf("record of %d bytes is over the 8 MiB limit", recordLen)
	}
	b := binary.BigEndian.AppendUint32(nil, uint32(recordLen))
	b = binary.BigEndian.AppendUint64(b, uint64(e.Index))
	b = binary.BigEndian.AppendUint64(b, uint64(e.Term))
	b = append(b, recordEntry)
	b = binary.BigEndian.AppendUint32(b, uint32(len(cmd)))
	b = append(b, cmd...)
	return binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b[4:])), nil
}

// decodeRecord reads one record and returns how many bytes it used.
func decodeRecord(b []byte) (types.LogEntry, int, error) {
	var e types.LogEntry
	if len(b) < 4 {
		return e, 0, errors.New("incomplete record")
	}
	recordLen := int(binary.BigEndian.Uint32(b))
	if recordLen > maxRecordSize || recordLen < headerSize+4 {
		return e, 0, errors.New("bad record length")
	}
	if len(b) < 4+recordLen {
		return e, 0, errors.New("incomplete record")
	}
	body := b[4 : 4+recordLen]
	data, sum := body[:recordLen-4], binary.BigEndian.Uint32(body[recordLen-4:])
	if crc32.ChecksumIEEE(data) != sum {
		return e, 0, errors.New("checksum mismatch")
	}
	if data[16] != recordEntry {
		return e, 0, errors.New("unknown record type")
	}
	if int(binary.BigEndian.Uint32(data[17:])) != len(data)-headerSize {
		return e, 0, errors.New("bad command length")
	}
	cmd, err := decodeCommand(data[headerSize:])
	if err != nil {
		return e, 0, err
	}
	e.Index = types.LogIndex(binary.BigEndian.Uint64(data))
	e.Term = types.Term(binary.BigEndian.Uint64(data[8:]))
	e.Command = cmd
	return e, 4 + recordLen, nil
}
