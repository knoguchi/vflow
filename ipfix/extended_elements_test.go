package ipfix

import "testing"

// TestExtendedElements checks the IDs, names, and types of the elements added from
// RFC 9487, RFC 9951, and the GTP-U draft against the IANA IPFIX registry.
func TestExtendedElements(t *testing.T) {
	tests := []struct {
		id   uint16
		name string
		typ  string
	}{
		{492, "srhFlagsIPv6", "unsigned8"},
		{493, "srhTagIPv6", "unsigned16"},
		{494, "srhSegmentIPv6", "ipv6Address"},
		{495, "srhActiveSegmentIPv6", "ipv6Address"},
		{496, "srhSegmentIPv6BasicList", "basicList"},
		{497, "srhSegmentIPv6ListSection", "octetArray"},
		{498, "srhSegmentsIPv6Left", "unsigned8"},
		{499, "srhIPv6Section", "octetArray"},
		{500, "srhIPv6ActiveSegmentType", "unsigned8"},
		{501, "srhSegmentIPv6LocatorLength", "unsigned8"},
		{502, "srhSegmentIPv6EndpointBehavior", "unsigned16"},
		{505, "gtpuFlags", "unsigned8"},
		{506, "gtpuMsgType", "unsigned8"},
		{507, "gtpuTEid", "unsigned32"},
		{508, "gtpuSequenceNum", "unsigned16"},
		{509, "gtpuQFI", "unsigned8"},
		{510, "gtpuPduType", "unsigned8"},
		{530, "pathDelayMeanDeltaMicroseconds", "unsigned32"},
		{531, "pathDelayMinDeltaMicroseconds", "unsigned32"},
		{532, "pathDelayMaxDeltaMicroseconds", "unsigned32"},
		{533, "pathDelaySumDeltaMicroseconds", "unsigned64"},
	}
	for _, tt := range tests {
		e, ok := InfoModel[ElementKey{0, tt.id}]
		if !ok {
			t.Errorf("element %d missing", tt.id)
			continue
		}
		if e.Name != tt.name || e.FieldID != uint16(tt.id) {
			t.Errorf("element %d = %q (field %d), want %q", tt.id, e.Name, e.FieldID, tt.name)
		}
		if e.Type != FieldTypes[tt.typ] {
			t.Errorf("element %d type = %v, want %s", tt.id, e.Type, tt.typ)
		}
	}
}
