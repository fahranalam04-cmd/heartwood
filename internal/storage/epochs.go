package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
)

// The epoch table is stored in the small file "epochs", replaced atomically on
// every change. Recovery leans on it (invariant I7: a batch's epoch is checked
// against it), so it must never be trusted when damaged: a table that silently
// lost its last lines would make recovery cut valid, synced batches. The file
// therefore ends with a checksum of everything before it, and a missing or
// damaged file is not an error but a signal to rebuild the table from the batches
// themselves.

const (
	epochsHeader  = "heartwood-epochs 1\n"
	epochsTrailer = "crc32c "
)

var epochsCRC = crc32.MakeTable(crc32.Castagnoli)

func (l *Log) writeEpochs() error {
	var b strings.Builder
	b.WriteString(epochsHeader)
	for _, e := range l.epochs {
		fmt.Fprintf(&b, "%d %d\n", e.Epoch, e.Start)
	}
	body := b.String()
	return WriteFileAtomic(l.fs, l.dir, epochsFile, []byte(fmt.Sprintf("%s%s%08x\n", body, epochsTrailer, crc32.Checksum([]byte(body), epochsCRC))))
}

// loadEpochs reads the stored table. intact is false if the file is missing,
// fails its checksum or does not parse; the table is then left empty and the
// caller rebuilds it.
func (l *Log) loadEpochs() (intact bool, err error) {
	l.epochs = nil
	raw, err := ReadFile(l.fs, l.path(epochsFile))
	if err != nil || raw == nil {
		return false, err
	}
	text := string(raw)
	at := strings.LastIndex(text, epochsTrailer)
	if at < 0 || !strings.HasPrefix(text, epochsHeader) {
		return false, nil
	}
	var sum uint32
	if _, err := fmt.Sscanf(text[at+len(epochsTrailer):], "%08x\n", &sum); err != nil || sum != crc32.Checksum([]byte(text[:at]), epochsCRC) {
		return false, nil
	}
	var table []EpochEntry
	for _, line := range strings.Split(strings.TrimSuffix(text[len(epochsHeader):at], "\n"), "\n") {
		if line == "" {
			continue
		}
		var e EpochEntry
		if _, err := fmt.Sscanf(line, "%d %d", &e.Epoch, &e.Start); err != nil {
			return false, nil
		}
		if n := len(table); n > 0 && (e.Epoch <= table[n-1].Epoch || e.Start < table[n-1].Start) {
			return false, nil
		}
		table = append(table, e)
	}
	l.epochs = table
	return true, nil
}

// trimEpochs enforces invariant I5 after recovery: no entry starts beyond the log end.
func (l *Log) trimEpochs() error {
	n := len(l.epochs)
	for n > 0 && l.epochs[n-1].Start > l.end {
		n--
	}
	if n == len(l.epochs) {
		return nil
	}
	l.epochs = l.epochs[:n]
	return l.writeEpochs()
}

// rebuildEpochs reconstructs the table from the batch headers of every segment:
// an entry wherever the leader epoch changes. Zero-width epochs (leaders that
// appended nothing) leave no batch behind and cannot be recovered this way; in
// Raft terms the node may then under-report its last term, which can cost it an
// election but cannot make it claim entries it does not have.
func (l *Log) rebuildEpochs() error {
	l.epochs = nil
	var hdr [record.HeaderSize]byte
	for _, s := range l.segs {
		for pos := int64(0); pos < s.size; {
			if _, err := s.file.ReadAt(hdr[:], pos); err != nil {
				return err
			}
			epoch := int32(binary.BigEndian.Uint32(hdr[12:]))
			size := int64(binary.BigEndian.Uint32(hdr[8:])) + 12
			if n := len(l.epochs); n == 0 || epoch > l.epochs[n-1].Epoch {
				l.epochs = append(l.epochs, EpochEntry{epoch, int64(binary.BigEndian.Uint64(hdr[0:]))})
			}
			pos += size
		}
	}
	// The table must describe retained offsets only (see Retain).
	if len(l.epochs) > 0 && l.epochs[0].Start < l.Start() {
		l.epochs[0].Start = l.Start()
	}
	return l.writeEpochs()
}
