package ipfix

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestDumpAndGetCacheRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")

	m := GetCache("")
	tr := TemplateRecord{
		TemplateID: 310,
		FieldCount: 2,
		FieldSpecifiers: []TemplateFieldSpecifier{
			{ElementID: 8, Length: 4},
			{ElementID: 7, Length: 2},
		},
	}
	m.insert(310, testIP, tr, 0)

	if err := m.Dump(path); err != nil {
		t.Fatal("Dump failed:", err)
	}

	loaded := GetCache(path)
	if len(loaded) != shardNo {
		t.Fatalf("loaded %d shards, want %d", len(loaded), shardNo)
	}
	got, ok := loaded.retrieve(310, testIP, 0)
	if !ok {
		t.Fatal("template 310 missing after reload")
	}
	if got.TemplateID != 310 || got.FieldCount != 2 {
		t.Errorf("reloaded template = %+v", got)
	}
	if !reflect.DeepEqual(got.FieldSpecifiers, tr.FieldSpecifiers) {
		t.Errorf("reloaded field specifiers = %+v, want %+v", got.FieldSpecifiers, tr.FieldSpecifiers)
	}
	if _, ok := loaded.retrieve(311, testIP, 0); ok {
		t.Error("unexpected template 311 after reload")
	}
}

func TestGetCacheShardMismatchStartsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")
	stale := memCacheDisk{
		Cache:   MemCache{&TemplatesShard{Templates: map[uint32]Data{1: {Timestamp: 1}}}},
		ShardNo: shardNo + 1,
	}
	b, err := json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0644); err != nil {
		t.Fatal(err)
	}

	m := GetCache(path)
	if len(m) != shardNo {
		t.Errorf("got %d shards, want %d", len(m), shardNo)
	}
	if ids := m.allSetIds(); len(ids) != 0 {
		t.Errorf("expected empty cache after shard mismatch, got %v", ids)
	}
}

func TestGetCacheCorruptFileStartsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")
	if err := os.WriteFile(path, []byte("{not json"), 0644); err != nil {
		t.Fatal(err)
	}

	m := GetCache(path)
	if len(m) != shardNo {
		t.Errorf("got %d shards, want %d", len(m), shardNo)
	}
	if ids := m.allSetIds(); len(ids) != 0 {
		t.Errorf("expected empty cache for corrupt file, got %v", ids)
	}
}

func TestGetCacheMissingFileStartsEmpty(t *testing.T) {
	m := GetCache(filepath.Join(t.TempDir(), "absent.json"))
	if len(m) != shardNo {
		t.Errorf("got %d shards, want %d", len(m), shardNo)
	}
}

func TestDumpUnwritablePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "no-such-dir", "cache.json")
	if err := GetCache("").Dump(path); err == nil {
		t.Error("expected error dumping to a missing directory")
	}
}
