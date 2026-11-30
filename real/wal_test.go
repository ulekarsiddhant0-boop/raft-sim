package real

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"raftsim/linear"
	"raftsim/raft"
)

func TestWALRecoversCompactionAndATornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	first := raft.Entry{Term: 1, Command: benchmarkPut(1, "x", "a")}
	conflicting := raft.Entry{Term: 1, Command: benchmarkPut(2, "x", "a")}
	second := raft.Entry{Term: 2, Command: benchmarkPut(3, "x", "b")}
	checkpoint := raft.Persistent{Term: 2, VotedFor: 2, Log: []raft.Entry{second}, Snapshot: raft.Snapshot{
		Index: 1, Term: 1, KV: map[string]string{"x": "a"}, Results: map[uint64]linear.Output{1: {}},
	}}
	for _, state := range []raft.Persistent{
		{Term: 1, VotedFor: 1, Log: []raft.Entry{first, conflicting}},
		{Term: 2, VotedFor: 2, Log: []raft.Entry{first, second}},
		checkpoint,
	} {
		if err := wal.Save(state); err != nil {
			t.Fatal(err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	torn := make([]byte, walHeader+3)
	copy(torn, walMagic)
	binary.BigEndian.PutUint32(torn[4:8], 20)
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(torn); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	wal, err = OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	got, err := wal.Load()
	if err != nil || !reflect.DeepEqual(got, checkpoint) {
		t.Fatalf("recovered %+v, %v, want %+v", got, err, checkpoint)
	}
	if after, err := os.Stat(path); err != nil || after.Size() != before.Size() {
		t.Fatalf("torn tail was not removed: %+v %v", after, err)
	}
	checkpoint.Term++
	if err := wal.Save(checkpoint); err != nil {
		t.Fatal(err)
	}
}

func TestWALRejectsChecksumCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Save(raft.Persistent{Term: 1, VotedFor: 1}); err != nil {
		wal.Close()
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0x80
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if reopened, err := OpenWAL(path); err == nil {
		reopened.Close()
		t.Fatal("corrupt record was accepted")
	}
}
