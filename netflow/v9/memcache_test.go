package netflow9

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestGetCacheMissingFileReturnsEmptyShards(t *testing.T) {
	m := GetCache(filepath.Join(t.TempDir(), "absent.json"))
	if len(m) != shardNo {
		t.Fatalf("got %d shards, want %d", len(m), shardNo)
	}
	for i, s := range m {
		if s == nil || s.Templates == nil || len(s.Templates) != 0 {
			t.Fatalf("shard %d not an empty initialized shard", i)
		}
	}
}

func TestGetCacheCorruptFileReturnsEmptyShards(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	m := GetCache(path)
	if len(m) != shardNo {
		t.Fatalf("got %d shards, want %d", len(m), shardNo)
	}
}

func TestGetCacheShardCountMismatchReturnsEmptyShards(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wrongshards.json")
	// Valid JSON, but written with a different shard count: must be discarded.
	if err := os.WriteFile(path, []byte(`{"Cache":[],"ShardNo":7}`), 0o644); err != nil {
		t.Fatal(err)
	}
	m := GetCache(path)
	if len(m) != shardNo {
		t.Fatalf("got %d shards, want %d", len(m), shardNo)
	}
}

func TestDumpThenGetCacheRestoresTemplates(t *testing.T) {
	raddr := net.ParseIP("10.0.0.1")
	mem := GetCache("")

	var pkt []byte
	pkt = append(pkt, pktHeader(9, 1)...)
	pkt = append(pkt, flowSet(0, templateBody(256, tpl256...))...)
	if _, err := decodeWith(t, raddr, pkt, mem); err != nil {
		t.Fatal("seed template:", err)
	}

	path := filepath.Join(t.TempDir(), "cache.json")
	if err := mem.Dump(path); err != nil {
		t.Fatal("Dump:", err)
	}

	restored := GetCache(path)
	tr, ok := restored.retrieve(256, raddr, 0)
	if !ok {
		t.Fatal("template 256 missing after reload from disk")
	}
	if tr.TemplateID != 256 || len(tr.FieldSpecifiers) != len(tpl256)/2 {
		t.Errorf("restored template = %+v", tr)
	}

	// The restored cache must be usable for decoding data sets.
	var data []byte
	data = append(data, pktHeader(9, 1)...)
	data = append(data, flowSet(256, tpl256Record(net.ParseIP("192.0.2.9"), net.ParseIP("198.51.100.9"), 99, 100))...)
	msg, err := decodeWith(t, raddr, data, restored)
	if err != nil {
		t.Fatal("decode with restored cache:", err)
	}
	if len(msg.DataSets) != 1 {
		t.Fatalf("got %d data sets, want 1", len(msg.DataSets))
	}
	if got := fieldValue(t, msg.DataSets[0], 7).(uint16); got != 99 {
		t.Errorf("srcPort = %d, want 99", got)
	}
}

func TestDumpWritesJSONWithShardCount(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")
	if err := GetCache("").Dump(path); err != nil {
		t.Fatal("Dump:", err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var disk struct {
		ShardNo int
		Cache   []json.RawMessage
	}
	if err := json.Unmarshal(b, &disk); err != nil {
		t.Fatalf("dump is not valid JSON: %v", err)
	}
	if disk.ShardNo != shardNo || len(disk.Cache) != shardNo {
		t.Errorf("dump has ShardNo=%d and %d shards, want %d", disk.ShardNo, len(disk.Cache), shardNo)
	}
}

func TestDumpToMissingDirectoryFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "no-such-dir", "cache.json")
	if err := GetCache("").Dump(path); err == nil {
		t.Error("expected error writing into a missing directory")
	}
}

func TestGetShardIsStableForSameKey(t *testing.T) {
	m := GetCache("")
	raddr := net.ParseIP("10.0.0.1")
	s1, k1 := m.getShard(256, raddr, 0)
	s2, k2 := m.getShard(256, raddr, 0)
	if s1 != s2 || k1 != k2 {
		t.Error("same (id, addr) must map to the same shard and key")
	}
	_, k3 := m.getShard(257, raddr, 0)
	if k1 == k3 {
		t.Error("different template ids should produce different keys")
	}
}
