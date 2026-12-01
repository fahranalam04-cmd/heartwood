package core

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// ErrUnsupported is returned by ParseRequest for an API key or version the broker
// does not serve. Like Kafka, the host closes the connection: a response cannot be
// encoded for a version the broker does not know.
var ErrUnsupported = errors.New("core: unsupported API key or version")

// ParseRequest decodes one request frame (without its 4-byte length prefix). It is
// a pure function of the bytes, so hosts may call it on any goroutine. The
// request's byte fields alias frame.
func ParseRequest(conn ConnID, frame []byte) (*Request, error) {
	if len(frame) < 8 {
		return nil, fmt.Errorf("core: request frame of %d bytes is too short for a header", len(frame))
	}
	key := int16(binary.BigEndian.Uint16(frame[0:]))
	version := int16(binary.BigEndian.Uint16(frame[2:]))
	req := &Request{Conn: conn, Key: key, Version: version, CorrelationID: int32(binary.BigEndian.Uint32(frame[4:]))}
	if !Serves(key, version) {
		if key == kmsg.KeyApiVersions {
			// Answer in version 0, which every client can read (KIP-511).
			req.Version, req.Unsupported, req.Body = 0, true, &kmsg.ApiVersionsRequest{}
			return req, nil
		}
		return nil, fmt.Errorf("%w: key %d version %d", ErrUnsupported, key, version)
	}
	r := kmsg.NewReader(frame)
	var hdr kmsg.RequestHeader
	hdr.Decode(r, kmsg.RequestHeaderVersion(key, version))
	if hdr.ClientId != nil {
		req.ClientID = *hdr.ClientId
	}
	req.Body = kmsg.NewRequest(key)
	req.Body.Decode(r, version)
	if r.Err() != nil {
		return nil, fmt.Errorf("core: malformed %s v%d request: %w", apiName(key), version, r.Err())
	}
	if r.Remaining() != 0 {
		return nil, fmt.Errorf("core: %s v%d request has %d trailing bytes", apiName(key), version, r.Remaining())
	}
	return req, nil
}

// EncodeResponse encodes a Respond output as a complete frame, length prefix
// included. It is a pure function, so hosts may call it on any goroutine.
func EncodeResponse(o Output) []byte {
	w := kmsg.Writer{B: make([]byte, 4, 256)}
	hdr := kmsg.ResponseHeader{CorrelationId: o.CorrelationID}
	hdr.Encode(&w, kmsg.ResponseHeaderVersion(o.Key, o.Version))
	o.Body.Encode(&w, o.Version)
	binary.BigEndian.PutUint32(w.B, uint32(len(w.B)-4))
	return w.B
}

func apiName(key int16) string {
	if a, ok := kmsg.LookupAPI(key); ok {
		return a.Name
	}
	return fmt.Sprintf("api key %d", key)
}
