package segments

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/OffchainLabs/prysm/v7/math"
)

// Format version for the descriptor encoding. Bump on any layout change.
const Version uint8 = 1

// Bounds on segmentation, enforced on both the producing and consuming side so a peer
// cannot make us allocate an unbounded number of segments or an oversized buffer.
const (
	// MaxSegments caps the segment count.
	MaxSegments = 16384
	// MaxSegmentSize caps a single segment's length in bytes. At 2 MiB, a 1 MiB payload and
	// its envelope fit one segment, which an unsegmented, uncoded comparison needs.
	MaxSegmentSize = 1 << 21
	// MaxTotalLength caps the reassembled message length in bytes.
	MaxTotalLength = 256 << 20
)

var (
	// ErrEmptyMessage is returned when segmenting zero bytes.
	ErrEmptyMessage = errors.New("cannot segment an empty message")
	// ErrSegmentSize is returned for a non-positive or oversized segment size.
	ErrSegmentSize = errors.New("invalid segment size")
	// ErrTooManySegments is returned when the segment count exceeds MaxSegments.
	ErrTooManySegments = errors.New("too many segments")
	// ErrTotalLength is returned for a message longer than MaxTotalLength.
	ErrTotalLength = errors.New("message too long")
	// ErrDescriptorMismatch is returned when a descriptor is internally inconsistent.
	ErrDescriptorMismatch = errors.New("descriptor is inconsistent")
	// ErrSegmentLength is returned when a segment's length disagrees with the descriptor.
	ErrSegmentLength = errors.New("segment length disagrees with descriptor")
	// ErrIncompleteSegments is returned when reassembly is missing a segment.
	ErrIncompleteSegments = errors.New("missing one or more segments")
)

// Descriptor is the authenticated header for a segmented message.
//
// Every field that affects reassembly lives here, so pinning the first descriptor seen for
// a group is enough to reject peers that later contradict it. Authenticating the descriptor
// is the caller's responsibility: a Merkle root alone proves only internal consistency.
type Descriptor struct {
	Version     uint8
	HashID      HashID
	Count       uint32
	SegmentSize uint32
	TotalLength uint64
	Root        []byte
}

// descriptorFixedLen is the encoded length before the variable-length root.
const descriptorFixedLen = 1 + 1 + 4 + 4 + 8

// Commit splits msg into segments of segmentSize and builds the commitment over them.
func Commit(msg []byte, segmentSize int, h Hasher) (*Descriptor, [][]byte, error) {
	segs, err := Split(msg, segmentSize)
	if err != nil {
		return nil, nil, err
	}
	tree, err := BuildTree(h, segs)
	if err != nil {
		return nil, nil, err
	}
	d := &Descriptor{
		Version:     Version,
		HashID:      h.ID(),
		Count:       uint32(len(segs)),
		SegmentSize: uint32(segmentSize),
		TotalLength: uint64(len(msg)),
		Root:        tree.Root(),
	}
	return d, segs, nil
}

// Split chops msg into segments of segmentSize; the final segment may be shorter.
func Split(msg []byte, segmentSize int) ([][]byte, error) {
	if len(msg) == 0 {
		return nil, ErrEmptyMessage
	}
	if len(msg) > MaxTotalLength {
		return nil, fmt.Errorf("%w: %d bytes", ErrTotalLength, len(msg))
	}
	if segmentSize <= 0 || segmentSize > MaxSegmentSize {
		return nil, fmt.Errorf("%w: %d", ErrSegmentSize, segmentSize)
	}
	count := (len(msg) + segmentSize - 1) / segmentSize
	if count > MaxSegments {
		return nil, fmt.Errorf("%w: %d", ErrTooManySegments, count)
	}
	segs := make([][]byte, count)
	for i := range segs {
		start := i * segmentSize
		end := min(start+segmentSize, len(msg))
		segs[i] = msg[start:end]
	}
	return segs, nil
}

// Required returns the number of segments needed to reassemble the payload: every one of
// them for Version 1, any Required of Count for a coded group.
func (d *Descriptor) Required() uint32 {
	if d.Coded() {
		return uint32((d.TotalLength + uint64(d.SegmentSize) - 1) / uint64(d.SegmentSize))
	}
	return d.Count
}

// Validate checks that a descriptor is self-consistent and within bounds.
func (d *Descriptor) Validate(h Hasher) error {
	if d.Version != Version && !d.Coded() {
		return fmt.Errorf("%w: version %d, want %d to %d", ErrDescriptorMismatch, d.Version, Version, VersionCodedLeopard8)
	}
	if d.HashID != h.ID() {
		return fmt.Errorf("%w: hash id %d, hasher %d", ErrDescriptorMismatch, d.HashID, h.ID())
	}
	if len(d.Root) != h.Size() {
		return fmt.Errorf("%w: root %d bytes, want %d", ErrDescriptorMismatch, len(d.Root), h.Size())
	}
	if d.Count == 0 || d.Count > MaxSegments {
		return fmt.Errorf("%w: count %d", ErrTooManySegments, d.Count)
	}
	if d.SegmentSize == 0 || d.SegmentSize > MaxSegmentSize {
		return fmt.Errorf("%w: %d", ErrSegmentSize, d.SegmentSize)
	}
	if d.TotalLength == 0 || d.TotalLength > MaxTotalLength {
		return fmt.Errorf("%w: %d", ErrTotalLength, d.TotalLength)
	}
	// The count must be exactly the count implied by the length and segment size, so a peer
	// cannot pad the tree with extra leaves or truncate it. A coded group's count exceeds the
	// implied count by its parity, bounded by its code instead (maxCodedSegments).
	want := (d.TotalLength + uint64(d.SegmentSize) - 1) / uint64(d.SegmentSize)
	if d.Coded() {
		if limit := maxCodedSegments(d.Version); uint64(d.Count) <= want || uint64(d.Count) > uint64(limit) {
			return fmt.Errorf("%w: coded count %d, implied %d, max %d", ErrDescriptorMismatch, d.Count, want, limit)
		}
		// A Leopard group has between one and MaxLeopardParityPerData parity segments a data
		// segment, and over GF(2^8) at most MaxLeopard8Parity of them (leopard.go). want is below
		// the count, which is at most MaxLeopardSegments here, so both conversions succeed.
		if isLeopard(d.Version) {
			k, errK := math.Int(want)
			parity, errP := math.Int(uint64(d.Count) - want)
			if errK != nil || errP != nil || !leopardShapeOK(d.Version, k, parity) {
				return fmt.Errorf("%w: Leopard coded count %d for %d data segments", ErrDescriptorMismatch, d.Count, want)
			}
		}
		if d.Version == VersionCodedLeopard {
			// want < Count <= MaxLeopardSegments here, so the difference fits an int.
			if work := leopardWorkBytes(int(uint64(d.Count)-want), d.SegmentSize); work > MaxLeopardWorkBytes { // lint:ignore uintcast -- at most MaxLeopardSegments.
				return fmt.Errorf("%w: Leopard group needs %d bytes of workspace, max %d", ErrDescriptorMismatch, work, MaxLeopardWorkBytes)
			}
		}
		return nil
	}
	if uint64(d.Count) != want {
		return fmt.Errorf("%w: count %d, implied %d", ErrDescriptorMismatch, d.Count, want)
	}
	return nil
}

// SegmentLength returns the expected byte length of the segment at index.
//
// Only the final systematic segment may be short; a coded group's parity segments are
// always full length, which under the GF(2^16) Leopard code is the segment size rounded up to
// the code's block (leopardShardSize).
func (d *Descriptor) SegmentLength(index int) (int, error) {
	if index < 0 || uint32(index) >= d.Count {
		return 0, fmt.Errorf("%w: %d not in [0,%d)", ErrIndexOutOfRange, index, d.Count)
	}
	if uint32(index) == d.Required()-1 {
		last := d.TotalLength - uint64(d.Required()-1)*uint64(d.SegmentSize)
		// Checked conversion: TotalLength is attacker-influenced and int is 32-bit on some
		// platforms, so a raw cast could wrap.
		n, err := math.Int(last)
		if err != nil {
			return 0, fmt.Errorf("%w: final segment length %d: %w", ErrDescriptorMismatch, last, err)
		}
		return n, nil
	}
	if d.Version == VersionCodedLeopard && uint32(index) >= d.Required() {
		return d.shardSize(), nil
	}
	return int(d.SegmentSize), nil
}

// MarshalCanonical encodes the descriptor in a fixed little-endian layout.
func (d *Descriptor) MarshalCanonical() []byte {
	out := make([]byte, descriptorFixedLen+len(d.Root))
	out[0] = d.Version
	out[1] = byte(d.HashID)
	binary.LittleEndian.PutUint32(out[2:6], d.Count)
	binary.LittleEndian.PutUint32(out[6:10], d.SegmentSize)
	binary.LittleEndian.PutUint64(out[10:18], d.TotalLength)
	copy(out[descriptorFixedLen:], d.Root)
	return out
}

// UnmarshalCanonical decodes a descriptor produced by MarshalCanonical.
func UnmarshalCanonical(b []byte, digestSize int) (*Descriptor, error) {
	if len(b) != descriptorFixedLen+digestSize {
		return nil, fmt.Errorf("%w: %d bytes, want %d", ErrDescriptorMismatch, len(b), descriptorFixedLen+digestSize)
	}
	d := &Descriptor{
		Version:     b[0],
		HashID:      HashID(b[1]),
		Count:       binary.LittleEndian.Uint32(b[2:6]),
		SegmentSize: binary.LittleEndian.Uint32(b[6:10]),
		TotalLength: binary.LittleEndian.Uint64(b[10:18]),
		Root:        make([]byte, digestSize),
	}
	copy(d.Root, b[descriptorFixedLen:])
	return d, nil
}

// GroupID derives a stable identifier for the segmented message from the descriptor.
//
// Domain-separated from leaf and node hashing so a descriptor digest can never collide
// with a tree digest.
func (d *Descriptor) GroupID(h Hasher) []byte {
	canonical := d.MarshalCanonical()
	buf := make([]byte, 0, len(canonical)+1)
	buf = append(buf, descriptorPrefix)
	buf = append(buf, canonical...)
	return h.Hash(buf)
}

// VerifySegment checks a segment's length against the descriptor and its proof against the
// committed root. Both checks are required: a proof alone does not constrain length.
func VerifySegment(d *Descriptor, h Hasher, index int, seg []byte, proof [][]byte) error {
	if err := d.Validate(h); err != nil {
		return err
	}
	wantLen, err := d.SegmentLength(index)
	if err != nil {
		return err
	}
	if len(seg) != wantLen {
		return fmt.Errorf("%w: %d bytes at index %d, want %d", ErrSegmentLength, len(seg), index, wantLen)
	}
	return VerifyProof(h, d.Root, seg, index, int(d.Count), proof)
}

// Join reassembles the original message from a complete, ordered set of segments.
func Join(d *Descriptor, h Hasher, segs [][]byte) ([]byte, error) {
	if err := d.Validate(h); err != nil {
		return nil, err
	}
	if uint32(len(segs)) != d.Count {
		return nil, fmt.Errorf("%w: have %d, want %d", ErrIncompleteSegments, len(segs), d.Count)
	}
	out := make([]byte, 0, d.TotalLength)
	for i, s := range segs {
		if s == nil {
			return nil, fmt.Errorf("%w: index %d", ErrIncompleteSegments, i)
		}
		wantLen, err := d.SegmentLength(i)
		if err != nil {
			return nil, err
		}
		if len(s) != wantLen {
			return nil, fmt.Errorf("%w: %d bytes at index %d, want %d", ErrSegmentLength, len(s), i, wantLen)
		}
		out = append(out, s...)
	}
	if uint64(len(out)) != d.TotalLength {
		return nil, fmt.Errorf("%w: reassembled %d bytes, want %d", ErrDescriptorMismatch, len(out), d.TotalLength)
	}
	return out, nil
}

// DefaultSegmentSize is the segment size used when a publisher has no reason to choose
// another.
//
// 32 KiB keeps total wire overhead near 1% of a 1 MiB payload: proof depth is 5 at that
// size, and proofs dominate the overhead, growing as K*ceil(log2 K) while the payload
// stays fixed. Smaller segments lower time-to-first-byte but cost disproportionately more
// -- 4 KiB segments push overhead above 10%.
const DefaultSegmentSize = 32 << 10
