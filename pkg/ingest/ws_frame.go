package ingest

import (
	"bufio"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
)

// ReadWSFrame reads a single RFC 6455 WebSocket frame from r and unmasks it if needed.
func ReadWSFrame(r *bufio.Reader) (byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	opcode := hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	if length > 4<<20 {
		return 0, nil, fmt.Errorf("websocket frame too large: %d", length)
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, nil, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= mask[i%4]
			}
		}
	}
	return opcode, payload, nil
}

// WriteWSFrame encodes and writes a single RFC 6455 WebSocket frame to w.
func WriteWSFrame(w io.Writer, opcode byte, payload []byte, mask bool) error {
	header := make([]byte, 0, 14)
	header = append(header, 0x80|opcode)
	n := len(payload)
	maskBit := byte(0)
	if mask {
		maskBit = 0x80
	}
	switch {
	case n <= 125:
		header = append(header, maskBit|byte(n))
	case n <= 65535:
		header = append(header, maskBit|126, byte(n>>8), byte(n))
	default:
		header = append(header, maskBit|127)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(n))
		header = append(header, b[:]...)
	}

	out := make([]byte, len(payload))
	copy(out, payload)
	if mask {
		var maskKey [4]byte
		_, _ = rand.Read(maskKey[:])
		header = append(header, maskKey[:]...)
		for i := range out {
			out[i] ^= maskKey[i%4]
		}
	}
	if _, err := w.Write(header); err != nil {
		return err
	}
	if n > 0 {
		_, err := w.Write(out)
		return err
	}
	return nil
}
