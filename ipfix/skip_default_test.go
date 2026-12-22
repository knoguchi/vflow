package ipfix

import "testing"

// A record whose fields are all unknown must not stop the rest of the message
// when skipping is enabled, which is the default.
func TestAllUnknownRecordDoesNotAbortMessage(t *testing.T) {
	msg := ipfixMsg(
		ipfixSet(2, template(310, fieldSpec(9999, 2)), template(311, fieldSpec(8, 4))),
		ipfixSet(310, []byte{0, 1}),
		ipfixSet(311, []byte{10, 0, 0, 1}),
	)

	m, err := NewDecoder(testIP, msg, true).Decode(GetCache(""))
	if m == nil {
		t.Fatalf("message is nil, want decoded data; err=%v", err)
	}
	if len(m.DataSets) != 1 {
		t.Fatalf("data sets = %d, want the known record only", len(m.DataSets))
	}
	if err != nil {
		t.Errorf("err = %v, want nil: nonfatal record errors are not returned", err)
	}
}
