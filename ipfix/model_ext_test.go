package ipfix

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadExtElementsMissingFileKeepsModel(t *testing.T) {
	saved := copyModel(InfoModel)
	defer func() { InfoModel = saved }()

	if err := LoadExtElements(t.TempDir()); err != nil {
		t.Fatal("unexpected error for missing file:", err)
	}
	if got := InfoModel[ElementKey{0, 8}].Name; got != "sourceIPv4Address" {
		t.Errorf("built-in model changed, element 8 name = %q", got)
	}
}

// copyModel returns a copy so tests can restore InfoModel without aliasing it.
func copyModel(m map[ElementKey]InfoElementEntry) map[ElementKey]InfoElementEntry {
	c := make(map[ElementKey]InfoElementEntry, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func TestLoadExtElements(t *testing.T) {
	saved := copyModel(InfoModel)
	defer func() { InfoModel = saved }()
	builtin := len(InfoModel)

	dir := t.TempDir()
	content := `29305:
  1: [vendorField, unsigned32]
  2: [vendorString, string]
  3: [incompleteEntry]
0:
  8: [sourceIPv4Address, ipv4Address]
`
	if err := os.WriteFile(filepath.Join(dir, "ipfix.elements"), []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	if err := LoadExtElements(dir); err != nil {
		t.Fatal("unexpected error:", err)
	}

	tests := []struct {
		key  ElementKey
		want InfoElementEntry
	}{
		{ElementKey{29305, 1}, InfoElementEntry{FieldID: 1, Name: "vendorField", Type: Uint32}},
		{ElementKey{29305, 2}, InfoElementEntry{FieldID: 2, Name: "vendorString", Type: String}},
		{ElementKey{0, 8}, InfoElementEntry{FieldID: 8, Name: "sourceIPv4Address", Type: Ipv4Address}},
	}
	for _, tc := range tests {
		if got, ok := InfoModel[tc.key]; !ok || got != tc.want {
			t.Errorf("InfoModel[%v] = %+v (present %v), want %+v", tc.key, got, ok, tc.want)
		}
	}
	if _, ok := InfoModel[ElementKey{29305, 3}]; ok {
		t.Error("entry with no type should be ignored")
	}
	// Two vendor entries are added; element 8 already existed and is overridden.
	if got := len(InfoModel); got != builtin+2 {
		t.Errorf("InfoModel has %d entries, want %d (built-in %d plus 2 vendor)", got, builtin+2, builtin)
	}
}

func TestLoadExtElementsInvalidYAML(t *testing.T) {
	saved := InfoModel
	defer func() { InfoModel = saved }()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ipfix.elements"), []byte("29305: [unclosed"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := LoadExtElements(dir); err == nil {
		t.Error("expected error for invalid YAML")
	}
}
