// Package record reads and writes Kafka record batches (message format v2), the
// unit Heartwood stores and replicates. A batch is kept exactly as the producer
// sent it; the broker rewrites only the base offset and the partition leader epoch,
// which the format deliberately leaves outside the checksum.
//
// Layout (big-endian), from Kafka's message-format documentation:
//
//	 0  BaseOffset           int64
//	 8  Length               int32   bytes after this field
//	12  PartitionLeaderEpoch int32
//	16  Magic                int8    2
//	17  CRC                  uint32  CRC-32C of everything from Attributes to the end
//	21  Attributes           int16
//	23  LastOffsetDelta      int32
//	27  BaseTimestamp        int64
//	35  MaxTimestamp         int64
//	43  ProducerId           int64
//	51  ProducerEpoch        int16
//	53  BaseSequence         int32
//	57  RecordCount          int32
//	61  records (one compressed block if the codec bits are set)
//
// The package is pure: no I/O, no clock.
package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// HeaderSize is the size of the fixed batch header.
	HeaderSize = 61
	// lengthOverhead is the part of a batch not counted by its Length field.
	lengthOverhead = 12
	crcOffset      = 17
	crcDataOffset  = 21

	attrCodecMask     = 0x07
	attrTimestampType = 0x08
	attrTransactional = 0x10
	attrControl       = 0x20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Errors returned by Parse and Validate. The broker maps them to protocol error codes.
var (
	ErrShort       = errors.New("record: batch shorter than its header or its length field")
	ErrMagic       = errors.New("record: unsupported magic (only format v2 is accepted)")
	ErrCRC         = errors.New("record: CRC-32C mismatch")
	ErrInvalid     = errors.New("record: malformed batch")
	ErrTrailing    = errors.New("record: bytes after the batch")
	ErrBatchLength = errors.New("record: implausible batch length")
)

// Header is the decoded fixed part of a batch.
type Header struct {
	BaseOffset      int64
	Length          int32
	LeaderEpoch     int32
	Magic           int8
	CRC             uint32
	Attributes      int16
	LastOffsetDelta int32
	BaseTimestamp   int64
	MaxTimestamp    int64
	ProducerID      int64
	ProducerEpoch   int16
	BaseSequence    int32
	RecordCount     int32
}

// Size is the batch's total size in bytes, header included.
func (h Header) Size() int { return lengthOverhead + int(h.Length) }

// LastOffset is the offset of the batch's last record.
func (h Header) LastOffset() int64 { return h.BaseOffset + int64(h.LastOffsetDelta) }

// NextOffset is the offset following the batch.
func (h Header) NextOffset() int64 { return h.LastOffset() + 1 }

// Codec returns the compression bits: 0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd.
func (h Header) Codec() int { return int(h.Attributes & attrCodecMask) }

func (h Header) IsControl() bool       { return h.Attributes&attrControl != 0 }
func (h Header) IsTransactional() bool { return h.Attributes&attrTransactional != 0 }
func (h Header) LogAppendTime() bool   { return h.Attributes&attrTimestampType != 0 }

// ParseHeader decodes the fixed header. It checks only that enough bytes are
// present and that the length field is plausible; use Validate for the rest.
func ParseHeader(b []byte) (Header, error) {
	if len(b) < HeaderSize {
		return Header{}, ErrShort
	}
	h := Header{
		BaseOffset:      int64(binary.BigEndian.Uint64(b[0:])),
		Length:          int32(binary.BigEndian.Uint32(b[8:])),
		LeaderEpoch:     int32(binary.BigEndian.Uint32(b[12:])),
		Magic:           int8(b[16]),
		CRC:             binary.BigEndian.Uint32(b[17:]),
		Attributes:      int16(binary.BigEndian.Uint16(b[21:])),
		LastOffsetDelta: int32(binary.BigEndian.Uint32(b[23:])),
		BaseTimestamp:   int64(binary.BigEndian.Uint64(b[27:])),
		MaxTimestamp:    int64(binary.BigEndian.Uint64(b[35:])),
		ProducerID:      int64(binary.BigEndian.Uint64(b[43:])),
		ProducerEpoch:   int16(binary.BigEndian.Uint16(b[51:])),
		BaseSequence:    int32(binary.BigEndian.Uint32(b[53:])),
		RecordCount:     int32(binary.BigEndian.Uint32(b[57:])),
	}
	if h.Length < HeaderSize-lengthOverhead {
		return h, ErrBatchLength
	}
	return h, nil
}

// VerifyCRC reports whether the stored checksum matches the batch contents. b must
// hold exactly one batch.
func VerifyCRC(b []byte) bool {
	return len(b) >= HeaderSize &&
		crc32.Checksum(b[crcDataOffset:], castagnoli) == binary.BigEndian.Uint32(b[crcOffset:])
}

// SetBaseOffset rewrites the base offset in place. It is outside the CRC.
func SetBaseOffset(b []byte, offset int64) { binary.BigEndian.PutUint64(b[0:], uint64(offset)) }

// SetLeaderEpoch rewrites the partition leader epoch in place. It is outside the CRC.
func SetLeaderEpoch(b []byte, epoch int32) { binary.BigEndian.PutUint32(b[12:], uint32(epoch)) }

// Validate checks that b is exactly one well-formed v2 batch: sizes agree, magic is
// 2, the checksum matches, and the counts in the header are consistent. For an
// uncompressed batch it also walks every record and checks that they fill the batch
// exactly and carry offset deltas 0..n-1, as a producer's batch must. The inside of
// a compressed batch is not inspected (see DESIGN.md 4.5).
func Validate(b []byte) (Header, error) {
	h, err := ParseHeader(b)
	if err != nil {
		return h, err
	}
	if h.Size() > len(b) {
		return h, ErrShort
	}
	if h.Size() < len(b) {
		return h, ErrTrailing
	}
	if h.Magic != 2 {
		return h, ErrMagic
	}
	if !VerifyCRC(b) {
		return h, ErrCRC
	}
	if h.RecordCount <= 0 || h.LastOffsetDelta != h.RecordCount-1 {
		return h, fmt.Errorf("%w: %d records but last offset delta %d", ErrInvalid, h.RecordCount, h.LastOffsetDelta)
	}
	if h.Codec() > 4 {
		return h, fmt.Errorf("%w: unknown compression codec %d", ErrInvalid, h.Codec())
	}
	if h.Codec() == 0 {
		n := int32(0)
		var bad error
		err := EachRecord(b, func(r Record) bool {
			if r.OffsetDelta != n {
				bad = fmt.Errorf("%w: record %d has offset delta %d", ErrInvalid, n, r.OffsetDelta)
				return false
			}
			n++
			return true
		})
		if err == nil {
			err = bad
		}
		if err != nil {
			return h, err
		}
	}
	return h, nil
}

// Record is one record of an uncompressed batch. Key and Value alias the batch.
type Record struct {
	OffsetDelta    int32
	TimestampDelta int64
	Key            []byte // nil when the key is null
	Value          []byte // nil when the value is null
	// Raw is the record exactly as encoded, length prefix included. Filter copies
	// it, so that a kept record is carried over bit for bit.
	Raw []byte
}

// EachRecord calls fn for every record of an uncompressed batch, stopping early if
// fn returns false. It returns an error if the records are malformed or do not
// fill the batch exactly. b must hold exactly one batch.
func EachRecord(b []byte, fn func(Record) bool) error {
	h, err := ParseHeader(b)
	if err != nil {
		return err
	}
	if h.Codec() != 0 {
		return fmt.Errorf("%w: batch is compressed", ErrInvalid)
	}
	if h.Size() != len(b) {
		return ErrShort
	}
	p := b[HeaderSize:]
	for i := int32(0); i < h.RecordCount; i++ {
		size, n := varint(p)
		if n <= 0 || size < 0 || int(size) > len(p)-n {
			return fmt.Errorf("%w: record %d has a bad length", ErrInvalid, i)
		}
		body := p[n : n+int(size)]
		raw := p[: n+int(size) : n+int(size)]
		p = p[n+int(size):]
		r := Record{Raw: raw}
		ok := true
		next := func() int64 {
			v, m := varint(body)
			if m <= 0 {
				ok = false
				return 0
			}
			body = body[m:]
			return v
		}
		bytesField := func() []byte {
			l := next()
			if !ok || l < 0 {
				return nil
			}
			if int(l) > len(body) {
				ok = false
				return nil
			}
			out := body[:l:l]
			body = body[l:]
			return out
		}
		if len(body) < 1 {
			return fmt.Errorf("%w: record %d is empty", ErrInvalid, i)
		}
		body = body[1:] // record attributes, unused in v2
		r.TimestampDelta = next()
		r.OffsetDelta = int32(next())
		r.Key = bytesField()
		r.Value = bytesField()
		for nh := next(); ok && nh > 0; nh-- {
			if k := bytesField(); k == nil && ok {
				ok = false // header keys cannot be null
			}
			bytesField()
		}
		if !ok || len(body) != 0 {
			return fmt.Errorf("%w: record %d is malformed", ErrInvalid, i)
		}
		if !fn(r) {
			return nil
		}
	}
	if len(p) != 0 {
		return fmt.Errorf("%w: %d bytes after the last record", ErrInvalid, len(p))
	}
	return nil
}

// varint decodes a zigzag varint (the encoding of every length and delta inside a
// record). n <= 0 means the input was truncated or overlong.
func varint(b []byte) (v int64, n int) {
	u, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, n
	}
	return int64(u>>1) ^ -int64(u&1), n
}

func putVarint(b []byte, v int64) []byte {
	return binary.AppendUvarint(b, uint64(v<<1)^uint64(v>>63))
}

// SimpleRecord is an input to Build.
type SimpleRecord struct {
	Key, Value     []byte // nil means null
	TimestampDelta int64  // milliseconds after the batch's base timestamp
}

// Build encodes an uncompressed, non-transactional batch holding the given records,
// with base timestamp timestampMs. The broker uses it for the batches it writes itself
// (metadata commands; group and offset records in M2). Base offset and leader epoch
// are left zero for the log to assign. With control set the batch is marked as a
// control batch, which every Kafka client skips.
func Build(timestampMs int64, control bool, records []SimpleRecord) []byte {
	b := make([]byte, HeaderSize, HeaderSize+64*len(records))
	var scratch []byte
	maxDelta := int64(0)
	for i, r := range records {
		maxDelta = max(maxDelta, r.TimestampDelta)
		scratch = scratch[:0]
		scratch = append(scratch, 0) // attributes
		scratch = putVarint(scratch, r.TimestampDelta)
		scratch = putVarint(scratch, int64(i))
		for _, f := range [][]byte{r.Key, r.Value} {
			if f == nil {
				scratch = putVarint(scratch, -1)
			} else {
				scratch = putVarint(scratch, int64(len(f)))
				scratch = append(scratch, f...)
			}
		}
		scratch = putVarint(scratch, 0) // no headers
		b = putVarint(b, int64(len(scratch)))
		b = append(b, scratch...)
	}
	attrs := int16(0)
	if control {
		attrs |= attrControl
	}
	binary.BigEndian.PutUint32(b[8:], uint32(len(b)-lengthOverhead))
	b[16] = 2
	binary.BigEndian.PutUint16(b[21:], uint16(attrs))
	binary.BigEndian.PutUint32(b[23:], uint32(len(records)-1))
	binary.BigEndian.PutUint64(b[27:], uint64(timestampMs))
	binary.BigEndian.PutUint64(b[35:], uint64(timestampMs+maxDelta))
	binary.BigEndian.PutUint64(b[43:], ^uint64(0)) // producer id -1
	binary.BigEndian.PutUint16(b[51:], ^uint16(0)) // producer epoch -1
	binary.BigEndian.PutUint32(b[53:], ^uint32(0)) // base sequence -1
	binary.BigEndian.PutUint32(b[57:], uint32(len(records)))
	binary.BigEndian.PutUint32(b[crcOffset:], crc32.Checksum(b[crcDataOffset:], castagnoli))
	return b
}

// Seal recomputes a batch's checksum after its checked fields were edited. The
// broker never needs it (it only edits fields outside the checksum); tests use it
// to build batches a real producer could send but Build does not, such as ones
// carrying a producer id.
func Seal(b []byte) {
	binary.BigEndian.PutUint32(b[crcOffset:], crc32.Checksum(b[crcDataOffset:], castagnoli))
}

// Field offsets tests may edit before calling Seal.
const (
	OffsetAttributes    = 21
	OffsetProducerID    = 43
	OffsetProducerEpoch = 51
	OffsetBaseSequence  = 53
)

// SetProducer stamps a batch with a producer id, epoch and base sequence and
// reseals it, as an idempotent producer would have built it.
func SetProducer(b []byte, id int64, epoch int16, baseSequence int32) {
	binary.BigEndian.PutUint64(b[OffsetProducerID:], uint64(id))
	binary.BigEndian.PutUint16(b[OffsetProducerEpoch:], uint16(epoch))
	binary.BigEndian.PutUint32(b[OffsetBaseSequence:], uint32(baseSequence))
	Seal(b)
}

// Filter returns a copy of an uncompressed batch holding only the records keep
// accepts, for log compaction. As in Kafka, the batch keeps its base offset, last
// offset delta, timestamps and producer fields, so surviving records keep their
// offsets and the batch still covers the same offset range; only the record count,
// the length and the checksum change. It returns nil if no record is kept, and b
// itself if every record is.
func Filter(b []byte, keep func(Record) bool) ([]byte, error) {
	out := make([]byte, HeaderSize, len(b))
	copy(out, b[:HeaderSize])
	kept, total := int32(0), int32(0)
	err := EachRecord(b, func(r Record) bool {
		total++
		if keep(r) {
			kept++
			out = append(out, r.Raw...)
		}
		return true
	})
	switch {
	case err != nil:
		return nil, err
	case kept == total:
		return b, nil
	case kept == 0:
		return nil, nil
	}
	binary.BigEndian.PutUint32(out[8:], uint32(len(out)-lengthOverhead))
	binary.BigEndian.PutUint32(out[57:], uint32(kept))
	Seal(out)
	return out, nil
}
