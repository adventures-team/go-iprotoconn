// Package wire implements the iproto packet model and framing codec:
// the fixed 12-byte little-endian header (message type, payload length,
// sequence number), the control message types with their reserved
// range, the process-wide sequence counter, and the payload byte pool.
//
// Framing is deliberately minimal — no version negotiation, checksums
// or compression; a packet is the header (three little-endian uint32s:
// message type, payload length, sequence number) followed by an opaque
// payload, and recovery from a desynchronized stream is closing the
// connection.
package wire

import "encoding/binary"

// HeaderSize is the fixed packet header length in bytes.
const HeaderSize = 12

// Control message types and the reserved range.
const (
	TypePing        uint32 = 0xFF00
	TypeShutdown    uint32 = 0xFF01
	TypeCancel      uint32 = 0xFF02
	ReservedTypeMin uint32 = 0xFF00 // ≥ this and not a known control type ⇒ reserved
)

// IsControl reports whether typ is one of the defined control types.
func IsControl(typ uint32) bool {
	return typ == TypePing || typ == TypeShutdown || typ == TypeCancel
}

// IsReserved reports whether typ falls into the reserved range without
// being a defined control type.
func IsReserved(typ uint32) bool {
	return typ >= ReservedTypeMin && !IsControl(typ)
}

// Header is the fixed 12-byte packet header.
type Header struct {
	Type uint32 // message type
	Len  uint32 // payload length, excluding the header
	Seq  uint32 // sequence number; 0 = notification / control
}

// PutHeader encodes h into b[:HeaderSize] in little-endian order.
func PutHeader(b []byte, h Header) {
	binary.LittleEndian.PutUint32(b[0:4], h.Type)
	binary.LittleEndian.PutUint32(b[4:8], h.Len)
	binary.LittleEndian.PutUint32(b[8:12], h.Seq)
}

// ParseHeader decodes a header from b[:HeaderSize].
func ParseHeader(b []byte) Header {
	return Header{
		Type: binary.LittleEndian.Uint32(b[0:4]),
		Len:  binary.LittleEndian.Uint32(b[4:8]),
		Seq:  binary.LittleEndian.Uint32(b[8:12]),
	}
}

// Packet is a decoded packet: header plus payload. Inbound payload
// buffers come from a Pool and are recycled by their consumer; outbound
// payloads remain caller-owned.
type Packet struct {
	Header
	Payload []byte
}
