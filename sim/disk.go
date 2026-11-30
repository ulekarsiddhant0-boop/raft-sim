package sim

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"raftsim/raft"
)

const frameHeader = 8

var (
	errTornWrite = errors.New("power loss interrupted the write")
	errLostSync  = errors.New("power loss discarded unflushed writes")
)

// simulatedDisk retains a recoverable synced frame and an optional partial
// tail. A frame is a complete hard-state image, so its successful replacement
// makes preceding frames redundant. Volatile bytes disappear on power loss.
type simulatedDisk struct {
	durable []byte
	cache   []byte
	stable  raft.Persistent
	fault   ActionKind
}

var _ raft.Disk = (*simulatedDisk)(nil)

func (disk *simulatedDisk) Save(state raft.Persistent) error {
	data, err := raft.EncodeState(state)
	if err != nil {
		return err
	}
	if uint64(len(data)) > uint64(^uint32(0)) {
		return errors.New("disk frame exceeds 4 GiB")
	}
	frame := make([]byte, frameHeader+len(data))
	binary.LittleEndian.PutUint32(frame, uint32(len(data)))
	binary.LittleEndian.PutUint32(frame[4:], crc32.ChecksumIEEE(data))
	copy(frame[frameHeader:], data)

	fault := disk.fault
	disk.fault = ""
	switch fault {
	case TornWrite:
		cut := len(frame) / 2
		disk.durable = append(disk.durable, frame[:cut]...)
		return errTornWrite
	case LoseSync:
		disk.cache = frame
		return errLostSync
	case LoseAckedSync:
		disk.cache = frame
		return nil
	default:
		disk.durable = frame
		disk.cache = nil
		disk.stable = state
		return nil
	}
}

func (disk *simulatedDisk) powerOff() {
	disk.cache = nil
	disk.fault = ""
}

func (disk *simulatedDisk) Load() (raft.Persistent, error) {
	var state raft.Persistent
	var offset int
	for len(disk.durable)-offset >= frameHeader {
		frame := disk.durable[offset:]
		size := uint64(binary.LittleEndian.Uint32(frame))
		if size > uint64(len(frame)-frameHeader) {
			break
		}
		data := frame[frameHeader : frameHeader+int(size)]
		if binary.LittleEndian.Uint32(frame[4:]) != crc32.ChecksumIEEE(data) {
			return raft.Persistent{}, fmt.Errorf("invalid disk frame checksum at byte %d", offset)
		}
		recovered, err := raft.DecodeState(data)
		if err != nil {
			return raft.Persistent{}, fmt.Errorf("decode disk frame at byte %d: %w", offset, err)
		}
		state = recovered
		offset += frameHeader + len(data)
	}
	disk.durable = disk.durable[:offset]
	disk.stable = state
	return state, nil
}
