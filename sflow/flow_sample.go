//: ----------------------------------------------------------------------------
//: Copyright (C) 2017 Verizon.  All Rights Reserved.
//: All Rights Reserved
//:
//: file:    flow_sample.go
//: author:  Mehrdad Arshad Rad
//: date:    02/01/2017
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

package sflow

import (
	"errors"
	"io"
	"net"

	"github.com/knoguchi/vflow/packet"
)

const (
	// SFDataRawHeader is sFlow Raw Packet Header number
	SFDataRawHeader = 1

	// SFDataExtSwitch is sFlow Extended Switch Data number
	SFDataExtSwitch = 1001

	// SFDataExtRouter is sFlow Extended Router Data number
	SFDataExtRouter = 1002
)

// FlowSample is a sampled packet: its sampling parameters and records.
type FlowSample struct {
	SequenceNo   uint32 // Incremented with each flow sample
	SourceID     byte   // SourceID for flow backward compatibility
	SourceIDType uint32 // SourceIDType (expanded)
	SourceIDIdx  uint32 // SourceIDIdx (expanded)
	SamplingRate uint32 // sfPacketSamplingRate
	SamplePool   uint32 // Total number of packets that could have been sampled
	Drops        uint32 // Number of times a packet was dropped due to lack of resources
	InputFormat  uint32 // InputFormat (expanded)
	Input        uint32 // SNMP ifIndex of input interface
	OutputFormat uint32 // OutputFormat (expanded)
	Output       uint32 // SNMP ifIndex of input interface
	RecordsNo    uint32 // Number of records to follow
	FrameLength  uint32 // Original length of the sampled packet, from its raw header record (0 if none)
	Records      map[string]Record
}

// SampledHeader is the raw header of a sampled packet.
type SampledHeader struct {
	Protocol     uint32 // (enum SFLHeader_protocol)
	FrameLength  uint32 // Original length of packet before sampling
	Stripped     uint32 // Header/trailer bytes stripped by sender
	HeaderLength uint32 // Length of sampled header bytes to follow
	Header       []byte // Header bytes
}

// ExtSwitchData is the extended switch record: VLAN information for a sampled
// packet.
type ExtSwitchData struct {
	SrcVlan     uint32 // The 802.1Q VLAN id of incoming frame
	SrcPriority uint32 // The 802.1p priority of incoming frame
	DstVlan     uint32 // The 802.1Q VLAN id of outgoing frame
	DstPriority uint32 // The 802.1p priority of outgoing frame
}

// ExtRouterData is the extended router record: the next hop for a sampled
// packet.
type ExtRouterData struct {
	NextHop net.IP
	SrcMask uint32
	DstMask uint32
}

var (
	errMaxOutEthernetLength = errors.New("the ethernet length is greater than 1500")
)

func (fs *FlowSample) unmarshal(r io.ReadSeeker, expanded bool) error {
	var err error

	if err = read(r, &fs.SequenceNo); err != nil {
		return err
	}

	if expanded {
		if err = read(r, &fs.SourceIDType); err != nil {
			return err
		}
		if err = read(r, &fs.SourceIDIdx); err != nil {
			return err
		}
	} else {
		var id uint32
		if err = read(r, &id); err != nil {
			return err
		}
		fs.SourceID = byte(id >> 24) // for backward compatibility
		fs.SourceIDType = id >> 24
		fs.SourceIDIdx = id & 0x00ffffff
	}

	if err = read(r, &fs.SamplingRate); err != nil {
		return err
	}

	if err = read(r, &fs.SamplePool); err != nil {
		return err
	}

	if err = read(r, &fs.Drops); err != nil {
		return err
	}

	if expanded {
		if err = read(r, &fs.InputFormat); err != nil {
			return err
		}
		if err = read(r, &fs.Input); err != nil {
			return err
		}
		if err = read(r, &fs.OutputFormat); err != nil {
			return err
		}
		if err = read(r, &fs.Output); err != nil {
			return err
		}
	} else {
		if err = read(r, &fs.Input); err != nil {
			return err
		}

		if err = read(r, &fs.Output); err != nil {
			return err
		}
	}

	err = read(r, &fs.RecordsNo)

	return err
}

func (sh *SampledHeader) unmarshal(r io.Reader) error {
	var err error

	if err = read(r, &sh.Protocol); err != nil {
		return err
	}

	if err = read(r, &sh.FrameLength); err != nil {
		return err
	}

	if err = read(r, &sh.Stripped); err != nil {
		return err
	}

	if err = read(r, &sh.HeaderLength); err != nil {
		return err
	}

	if sh.HeaderLength > 1500 {
		return errMaxOutEthernetLength
	}

	// cut off a header length mod 4 == 0 number of bytes
	tmp := (4 - sh.HeaderLength%4) % 4

	sh.Header = make([]byte, sh.HeaderLength+tmp)
	if _, err = r.Read(sh.Header); err != nil {
		return err
	}

	sh.Header = sh.Header[:sh.HeaderLength]

	return nil
}

func (es *ExtSwitchData) unmarshal(r io.Reader) error {
	var err error

	if err = read(r, &es.SrcVlan); err != nil {
		return err
	}

	if err = read(r, &es.SrcPriority); err != nil {
		return err
	}

	if err = read(r, &es.DstVlan); err != nil {
		return err
	}

	err = read(r, &es.DstPriority)

	return err
}

func (er *ExtRouterData) unmarshal(r io.Reader, l uint32) error {
	var err error

	// The record holds a next-hop address type and address plus two 4-byte masks.
	if l < 8 {
		return errors.New("extended router record too short")
	}

	buff := make([]byte, l-8)
	if err = read(r, &buff); err != nil {
		return err
	}
	er.NextHop = buff[4:]

	if err = read(r, &er.SrcMask); err != nil {
		return err
	}

	err = read(r, &er.DstMask)

	return err
}

func decodeFlowSample(r io.ReadSeeker, expanded bool) (*FlowSample, error) {
	var (
		fs          = new(FlowSample)
		rTypeFormat uint32
		rTypeLength uint32
		err         error
	)

	if err = fs.unmarshal(r, expanded); err != nil {
		return nil, err
	}

	fs.Records = make(map[string]Record)

	for i := uint32(0); i < fs.RecordsNo; i++ {
		if err = read(r, &rTypeFormat); err != nil {
			return nil, err
		}
		if err = read(r, &rTypeLength); err != nil {
			return nil, err
		}

		switch rTypeFormat {
		case SFDataRawHeader:
			d, frameLength, err := decodeSampledHeader(r)
			var unparsed unparsedHeaderError
			if errors.As(err, &unparsed) {
				// The record is consumed. Keep the sample without its header, so one
				// packet type we cannot parse does not discard the whole datagram.
				fs.FrameLength = frameLength
				break
			}
			if err != nil {
				return fs, err
			}
			fs.Records["RawHeader"] = d
			fs.FrameLength = frameLength
		case SFDataExtSwitch:
			d, err := decodeExtSwitchData(r)
			if err != nil {
				return fs, err
			}

			fs.Records["ExtSwitch"] = d
		case SFDataExtRouter:
			d, err := decodeExtRouterData(r, rTypeLength)
			if err != nil {
				return fs, err
			}

			fs.Records["ExtRouter"] = d
		default:
			r.Seek(int64(rTypeLength), 1)
		}
	}

	return fs, nil
}

// unparsedHeaderError reports a sampled packet header that was read correctly
// but whose contents the packet package cannot decode, for example an
// EtherType it does not handle.
type unparsedHeaderError struct{ err error }

func (e unparsedHeaderError) Error() string { return e.err.Error() }
func (e unparsedHeaderError) Unwrap() error { return e.err }

// decodeSampledHeader decodes a raw header record and returns the parsed packet
// together with the original frame length. When the record is read but its
// packet cannot be decoded, the error is an unparsedHeaderError and the frame
// length is still returned.
func decodeSampledHeader(r io.Reader) (*packet.Packet, uint32, error) {
	var (
		h   = new(SampledHeader)
		err error
	)

	if err = h.unmarshal(r); err != nil {
		return nil, 0, err
	}

	p := packet.NewPacket()
	d, err := p.Decoder(h.Header, h.Protocol)
	if err != nil {
		return nil, h.FrameLength, unparsedHeaderError{err}
	}

	return d, h.FrameLength, nil
}

func decodeExtSwitchData(r io.Reader) (*ExtSwitchData, error) {
	var es = new(ExtSwitchData)

	if err := es.unmarshal(r); err != nil {
		return nil, err
	}

	return es, nil
}

func decodeExtRouterData(r io.Reader, l uint32) (*ExtRouterData, error) {
	var er = new(ExtRouterData)

	if err := er.unmarshal(r, l); err != nil {
		return nil, err
	}

	return er, nil
}
