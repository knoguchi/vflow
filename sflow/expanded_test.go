package sflow

import (
	"bytes"
	"testing"
)

// Expanded flow sample (format 3): the source ID is a 32-bit type and a 32-bit index,
// and the input and output interfaces carry a format field.
func TestDecodeFlowSampleExpanded(t *testing.T) {
	body := new(xdrWriter).
		u32(77).   // sequence number
		u32(2).    // source ID type
		u32(9).    // source ID index
		u32(512).  // sampling rate
		u32(1000). // sample pool
		u32(3).    // drops
		u32(0).    // input format
		u32(11).   // input ifIndex
		u32(0).    // output format
		u32(22).   // output ifIndex
		u32(0).    // records
		buf

	fs, err := decodeFlowSample(bytes.NewReader(body), true)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if fs.SourceIDType != 2 || fs.SourceIDIdx != 9 {
		t.Errorf("source ID = %d/%d, want 2/9", fs.SourceIDType, fs.SourceIDIdx)
	}
	if fs.SamplingRate != 512 || fs.SamplePool != 1000 || fs.Drops != 3 {
		t.Errorf("rate/pool/drops = %d/%d/%d, want 512/1000/3", fs.SamplingRate, fs.SamplePool, fs.Drops)
	}
	if fs.Input != 11 || fs.Output != 22 {
		t.Errorf("input/output = %d/%d, want 11/22", fs.Input, fs.Output)
	}
}

// Expanded counter sample (format 4): source ID type and index are separate 32-bit fields.
func TestDecodeFlowCounterExpanded(t *testing.T) {
	body := new(xdrWriter).
		u32(5). // sequence number
		u32(1). // source ID type
		u32(7). // source ID index
		u32(0). // records
		buf

	cs, err := decodeFlowCounter(bytes.NewReader(body), true)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if cs.SourceIDType != 1 || cs.SourceIDIdx != 7 {
		t.Errorf("source ID = %d/%d, want 1/7", cs.SourceIDType, cs.SourceIDIdx)
	}
}
