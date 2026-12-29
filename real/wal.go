package real

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"os"
	"path/filepath"

	"raftsim/raft"
)

const (
	walMagic     = "RFW1"
	walHeader    = 12
	maxWALRecord = 64 << 20
)

type walRecord struct {
	Term     uint64
	VotedFor int
	Prefix   int
	Tail     []raft.Entry
	Snapshot *raft.Snapshot
}

// FileWAL stores Raft's persistent state as checksummed, fsynced log deltas.
// It is owned by one runtime and accessed only by that runtime's event loop.
type FileWAL struct {
	path  string
	file  *os.File
	state raft.Persistent
	bad   error
}

var _ raft.Disk = (*FileWAL)(nil)

func OpenWAL(path string) (*FileWAL, error) {
	if path == "" {
		return nil, errors.New("WAL path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	wal := &FileWAL{path: path, file: file}
	if err := wal.recover(); err != nil {
		file.Close()
		return nil, fmt.Errorf("recover WAL %s: %w", path, err)
	}
	return wal, nil
}

func (wal *FileWAL) recover() error {
	var offset int64
	var header [walHeader]byte
	for {
		_, err := io.ReadFull(wal.file, header[:])
		if errors.Is(err, io.EOF) {
			return nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return wal.trim(offset)
		}
		if err != nil {
			return err
		}
		size := binary.BigEndian.Uint32(header[4:8])
		if string(header[:4]) != walMagic || size == 0 || size > maxWALRecord {
			return fmt.Errorf("invalid record header at offset %d", offset)
		}
		data := make([]byte, size)
		if _, err := io.ReadFull(wal.file, data); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
				return wal.trim(offset)
			}
			return err
		}
		if crc32.ChecksumIEEE(data) != binary.BigEndian.Uint32(header[8:12]) {
			return fmt.Errorf("checksum mismatch at offset %d", offset)
		}
		var record walRecord
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&record); err != nil {
			return fmt.Errorf("decode record at offset %d: %w", offset, err)
		}
		if record.Prefix < 0 || record.Prefix > len(wal.state.Log) || record.Term < wal.state.Term ||
			(record.Snapshot != nil && (record.Prefix != 0 || record.Snapshot.Index <= wal.state.Snapshot.Index)) {
			return fmt.Errorf("invalid log delta at offset %d", offset)
		}
		wal.state.Term = record.Term
		wal.state.VotedFor = record.VotedFor
		wal.state.Log = append(wal.state.Log[:record.Prefix], record.Tail...)
		if record.Snapshot != nil {
			wal.state.Snapshot = *record.Snapshot
		}
		offset += int64(walHeader) + int64(size)
	}
}

func (wal *FileWAL) trim(offset int64) error {
	if err := wal.file.Truncate(offset); err != nil {
		return err
	}
	if _, err := wal.file.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	return wal.file.Sync()
}

func (wal *FileWAL) Load() (raft.Persistent, error) {
	return cloneState(wal.state), wal.bad
}

func cloneState(state raft.Persistent) raft.Persistent {
	state.Log = append([]raft.Entry(nil), state.Log...)
	state.Snapshot.KV = maps.Clone(state.Snapshot.KV)
	state.Snapshot.Results = maps.Clone(state.Snapshot.Results)
	state.Snapshot.ResultHashes = maps.Clone(state.Snapshot.ResultHashes)
	return state
}

func encodeFrame(record walRecord) ([]byte, error) {
	var data bytes.Buffer
	if err := gob.NewEncoder(&data).Encode(record); err != nil {
		return nil, err
	}
	if data.Len() > maxWALRecord {
		return nil, fmt.Errorf("WAL record exceeds %d bytes", maxWALRecord)
	}
	frame := make([]byte, walHeader+data.Len())
	copy(frame[:4], walMagic)
	binary.BigEndian.PutUint32(frame[4:8], uint32(data.Len()))
	binary.BigEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(data.Bytes()))
	copy(frame[walHeader:], data.Bytes())
	return frame, nil
}

// compactFile atomically replaces the WAL with a single self-contained snapshot + tail frame
// so disk usage shrinks after logical compaction instead of growing unboundedly.
func (wal *FileWAL) compactFile(frame []byte) error {
	tmpPath := wal.path + ".compact"
	tmp, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := tmp.Write(frame); err != nil {
		tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := wal.file.Close(); err != nil {
		wal.bad = err
		return err
	}
	if err := os.Rename(tmpPath, wal.path); err != nil {
		// Attempt to reopen the intact previous WAL before returning the error.
		if prev, reopenErr := os.OpenFile(wal.path, os.O_RDWR, 0o600); reopenErr == nil {
			_, _ = prev.Seek(0, io.SeekEnd)
			wal.file = prev
		} else {
			wal.bad = errors.Join(err, reopenErr)
		}
		_ = os.Remove(tmpPath)
		return err
	}
	reopened, err := os.OpenFile(wal.path, os.O_RDWR, 0o600)
	if err != nil {
		wal.bad = err
		return err
	}
	if _, err := reopened.Seek(0, io.SeekEnd); err != nil {
		reopened.Close()
		wal.bad = err
		return err
	}
	wal.file = reopened
	if dir, err := os.Open(filepath.Dir(wal.path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

func (wal *FileWAL) Save(state raft.Persistent) error {
	if wal.bad != nil {
		return wal.bad
	}
	if state.Term < wal.state.Term || state.Snapshot.Index < wal.state.Snapshot.Index {
		return errors.New("WAL cannot move its term or snapshot backwards")
	}
	record := walRecord{Term: state.Term, VotedFor: state.VotedFor}
	if state.Snapshot.Index > wal.state.Snapshot.Index {
		record.Snapshot = &state.Snapshot
	} else {
		// The contents of an installed snapshot are immutable at a given index.
		limit := min(len(wal.state.Log), len(state.Log))
		for record.Prefix < limit && wal.state.Log[record.Prefix] == state.Log[record.Prefix] {
			record.Prefix++
		}
	}
	record.Tail = state.Log[record.Prefix:]
	frame, err := encodeFrame(record)
	if err != nil {
		return err
	}
	if record.Snapshot != nil {
		if err := wal.compactFile(frame); err != nil {
			return err
		}
	} else {
		if _, err := wal.file.Write(frame); err != nil {
			wal.bad = err
			return err
		}
		if err := wal.file.Sync(); err != nil {
			wal.bad = err
			return err
		}
	}
	wal.state.Term = state.Term
	wal.state.VotedFor = state.VotedFor
	wal.state.Log = append(wal.state.Log[:record.Prefix], record.Tail...)
	if record.Snapshot != nil {
		wal.state.Snapshot = state.Snapshot
		wal.state.Snapshot.KV = maps.Clone(state.Snapshot.KV)
		wal.state.Snapshot.Results = maps.Clone(state.Snapshot.Results)
		wal.state.Snapshot.ResultHashes = maps.Clone(state.Snapshot.ResultHashes)
	}
	return nil
}

func (wal *FileWAL) Close() error {
	return wal.file.Close()
}
