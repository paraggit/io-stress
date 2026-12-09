package objstore

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"strings"

	"math/rand/v2"
)

// SizeWeight is a parsed size-mix entry. Bytes is the object size.
type SizeWeight struct {
	Bytes  int64
	Weight int
}

// ParseSeed decodes a 32-byte hex seed. A 0x prefix is accepted.
func ParseSeed(s string) ([32]byte, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		return [32]byte{}, fmt.Errorf("object seed must be 64 hex characters")
	}
	var out [32]byte
	copy(out[:], b)
	return out, nil
}

// PayloadReader is a deterministic incompressible byte stream.
// version is 0 for unversioned objects and 1..versions_per_key otherwise.
// bucketOrdinal, not the bucket name, is what the hash uses.
//
// The reader is an io.ReadSeeker. Over plain HTTP, SigV4 hashes the payload
// and then rewinds the body, so a non-seekable stream makes every PutObject
// fail. Seeking backwards regenerates the stream from its seed, so nothing is
// buffered.
func PayloadReader(runSeed [32]byte, bucketOrdinal int, key string, version, size int64) io.ReadSeeker {
	h := sha256.New()
	_, _ = h.Write(runSeed[:])
	_ = binary.Write(h, binary.BigEndian, int64(bucketOrdinal))
	_, _ = h.Write([]byte(key))
	_ = binary.Write(h, binary.BigEndian, version)
	var seed [32]byte
	copy(seed[:], h.Sum(nil))
	if size < 0 {
		size = 0
	}
	return &payloadReader{seed: seed, size: size, src: rand.NewChaCha8(seed)}
}

// payloadReader streams size bytes of a ChaCha8 stream and can seek anywhere.
type payloadReader struct {
	seed [32]byte
	size int64
	pos  int64
	src  *rand.ChaCha8
}

func (p *payloadReader) Read(b []byte) (int, error) {
	if p.pos >= p.size {
		return 0, io.EOF
	}
	if left := p.size - p.pos; int64(len(b)) > left {
		b = b[:left]
	}
	n, err := p.src.Read(b)
	p.pos += int64(n)
	return n, err
}

func (p *payloadReader) Seek(offset int64, whence int) (int64, error) {
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = p.pos + offset
	case io.SeekEnd:
		target = p.size + offset
	default:
		return 0, fmt.Errorf("payload reader: invalid whence %d", whence)
	}
	if target < 0 {
		return 0, fmt.Errorf("payload reader: negative position %d", target)
	}
	if target > p.size {
		target = p.size
	}
	if target < p.pos {
		p.src = rand.NewChaCha8(p.seed)
		p.pos = 0
	}
	if skip := target - p.pos; skip > 0 {
		n, err := io.CopyN(io.Discard, p.src, skip)
		p.pos += n
		if err != nil {
			return p.pos, err
		}
	}
	return p.pos, nil
}

// SizeFor picks a size from mix for object index i. The choice is a pure
// function of the seed and the index.
func SizeFor(runSeed [32]byte, i uint64, mix []SizeWeight) int64 {
	if len(mix) == 0 {
		return 0
	}
	var total uint64
	for _, m := range mix {
		if m.Weight > 0 {
			total += uint64(m.Weight)
		}
	}
	if total == 0 {
		return mix[0].Bytes
	}
	h := sha256.New()
	_, _ = h.Write(runSeed[:])
	_ = binary.Write(h, binary.BigEndian, i)
	sum := h.Sum(nil)
	pick := binary.BigEndian.Uint64(sum[:8]) % total
	var acc uint64
	for _, m := range mix {
		if m.Weight <= 0 {
			continue
		}
		acc += uint64(m.Weight)
		if pick < acc {
			return m.Bytes
		}
	}
	return mix[len(mix)-1].Bytes
}

// Hit is a deterministic sample. pct is a percentage in [0, 100].
// salt separates independent samples (read-after-write, range, copy, verify).
func Hit(runSeed [32]byte, bucketOrdinal int, key, salt string, pct float64) bool {
	if pct <= 0 {
		return false
	}
	if pct >= 100 {
		return true
	}
	h := sha256.New()
	_, _ = h.Write(runSeed[:])
	_ = binary.Write(h, binary.BigEndian, int64(bucketOrdinal))
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte(salt))
	sum := h.Sum(nil)
	v := binary.BigEndian.Uint32(sum[:4])
	// 0.001% resolution.
	return float64(v%100000)/1000.0 < pct
}
