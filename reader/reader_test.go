//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    reader_test.go
//: details: unit testing for reader.go
//: author:  Mehrdad Arshad Rad
//: date:    03/22/2017
//:
//: Licensed under the Apache License, Version 2.0 (the "License");
//: you may not use this file except in compliance with the License.
//: You may obtain a copy of the License at
//:
//:     http://www.apache.org/licenses/LICENSE-2.0
//:
//: Unless required by applicable law or agreed to in writing, software
//: distributed under the License is distributed on an "AS IS" BASIS,
//: WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//: See the License for the specific language governing permissions and
//: limitations under the License.
//: ----------------------------------------------------------------------------

package reader

import (
	"reflect"
	"testing"
)

func TestUint8(t *testing.T) {
	b := []byte{0x05, 0x11}

	r := NewReader(b)
	i, err := r.Uint8()
	if err != nil {
		t.Error("unexpected error happened, got", err)
	}

	if i != 5 {
		t.Error("expect read 5, got", i)
	}
}

func TestUint16(t *testing.T) {
	b := []byte{0x05, 0x11}

	r := NewReader(b)
	i, err := r.Uint16()
	if err != nil {
		t.Error("unexpected error happened, got", err)
	}

	if i != 1297 {
		t.Error("expect read 1297, got", i)
	}
}

func TestUint32(t *testing.T) {
	b := []byte{0x05, 0x11, 0x01, 0x16}

	r := NewReader(b)
	i, err := r.Uint32()
	if err != nil {
		t.Error("unexpected error happened, got", err)
	}

	if i != 85000470 {
		t.Error("expect read 85000470, got", i)
	}
}

func TestUint64(t *testing.T) {
	b := []byte{0x05, 0x11, 0x01, 0x16, 0x05, 0x01, 0x21, 0x26}

	r := NewReader(b)
	i, err := r.Uint64()
	if err != nil {
		t.Error("unexpected error happened, got", err)
	}

	if i != 365074238878589222 {
		t.Error("expect read 365074238878589222, got", i)
	}
}

func TestReadN(t *testing.T) {
	b := []byte{0x05, 0x11, 0x01, 0x16}

	r := NewReader(b)
	i, err := r.Read(2)
	if err != nil {
		t.Error("unexpected error happened, got", err)
	}

	if !reflect.DeepEqual(i, []byte{0x05, 0x11}) {
		t.Error("expect read [5 17], got", i)
	}
}

func TestReadCount(t *testing.T) {
	b := make([]byte, 18)
	for i := range b {
		b[i] = byte(i)
	}
	r := NewReader(b)
	check := func(expected int) {
		count := r.ReadCount()
		if count != expected {
			t.Error("Unexpected ReadCount(). Expected", expected, "got", count)
		}
	}

	check(0)
	r.Uint8()
	check(1)
	r.Uint16()
	check(3)
	r.Uint32()
	check(7)
	r.Uint64()
	check(15)
	r.Read(3)
	check(18)
}

func TestShortBufferErrors(t *testing.T) {
	tests := []struct {
		name string
		size int
		read func(r *Reader) error
	}{
		{"Uint8", 0, func(r *Reader) error { _, err := r.Uint8(); return err }},
		{"Uint16", 1, func(r *Reader) error { _, err := r.Uint16(); return err }},
		{"Uint32", 3, func(r *Reader) error { _, err := r.Uint32(); return err }},
		{"Uint64", 7, func(r *Reader) error { _, err := r.Uint64(); return err }},
		{"Read", 2, func(r *Reader) error { _, err := r.Read(3); return err }},
		{"Peek", 2, func(r *Reader) error { _, err := r.Peek(3); return err }},
		{"PeekUint16", 1, func(r *Reader) error { _, err := r.PeekUint16(); return err }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReader(make([]byte, tc.size))
			if err := tc.read(r); err == nil {
				t.Errorf("expected error on short buffer, got nil")
			}
			if r.ReadCount() != 0 || r.Len() != tc.size {
				t.Errorf("failed read must not advance: ReadCount=%d Len=%d", r.ReadCount(), r.Len())
			}
		})
	}
}

func TestPeekDoesNotAdvance(t *testing.T) {
	r := NewReader([]byte{0x05, 0x11, 0x01})

	p, err := r.Peek(2)
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if !reflect.DeepEqual(p, []byte{0x05, 0x11}) {
		t.Errorf("Peek(2) = %v, want [5 17]", p)
	}
	if r.Len() != 3 || r.ReadCount() != 0 {
		t.Errorf("Peek advanced reader: Len=%d ReadCount=%d", r.Len(), r.ReadCount())
	}

	v, err := r.PeekUint16()
	if err != nil {
		t.Fatal("unexpected error", err)
	}
	if v != 1297 {
		t.Errorf("PeekUint16() = %d, want 1297", v)
	}
	if r.Len() != 3 {
		t.Errorf("PeekUint16 advanced reader: Len=%d", r.Len())
	}
}

func TestLenAndCountAfterReads(t *testing.T) {
	r := NewReader([]byte{1, 2, 3, 4, 5, 6})
	if r.Len() != 6 {
		t.Errorf("Len() = %d, want 6", r.Len())
	}
	if _, err := r.Uint16(); err != nil {
		t.Fatal(err)
	}
	if r.Len() != 4 || r.ReadCount() != 2 {
		t.Errorf("after Uint16: Len=%d ReadCount=%d, want 4 and 2", r.Len(), r.ReadCount())
	}
	if _, err := r.Read(4); err != nil {
		t.Fatal(err)
	}
	if r.Len() != 0 || r.ReadCount() != 6 {
		t.Errorf("after Read(4): Len=%d ReadCount=%d, want 0 and 6", r.Len(), r.ReadCount())
	}
}

func TestUint8EmptyAfterDrain(t *testing.T) {
	r := NewReader([]byte{0xff})
	if v, err := r.Uint8(); err != nil || v != 0xff {
		t.Fatalf("Uint8() = %d, %v", v, err)
	}
	if _, err := r.Uint8(); err == nil {
		t.Error("expected error reading drained reader")
	}
}
