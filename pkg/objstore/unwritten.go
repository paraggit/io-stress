// This file implements the design's §7.4 mechanism for telling "never
// written" apart from "lost" without a per-object manifest. A verify pass
// sees only the final state of a bucket; if an object is missing, that is
// ambiguous on its own — either a PUT for that index never landed (because
// a fault made it fail terminally during the run), or NooBaa dropped an
// object it once accepted (the bug this whole tool exists to catch).
//
// IntervalSet resolves the ambiguity by recording, per bucket, the indices
// a worker knows it never successfully wrote, as a sorted set of merged
// half-open [lo, hi) ranges rather than one entry per index. A multi-hour
// run with a handful of fault windows therefore produces a handful of
// ranges — O(number of fault windows), not O(objects) — which is the
// property TestIntervalSetStaysCompactUnderFaultPattern guards. The verify
// pass then treats this set as an exclusion list: a missing object inside
// it is expected and skipped; a missing object outside it is a Mismatch
// with Reason "missing" that was never explained by a known failed write.
package objstore

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// ivRange is a half-open index range [lo, hi).
type ivRange struct {
	lo, hi uint64
}

// IntervalSet is a compact, sorted set of non-overlapping, non-adjacent
// half-open index ranges. The zero value is an empty set ready to use.
//
// Concurrency: IntervalSet guards its own state with an internal mutex, so
// Add, AddRange, Remove, Contains, Len, Count, MarshalJSON and
// UnmarshalJSON may all be called concurrently on the same *IntervalSet.
// This is deliberate rather than incidental: Task 13's worker processes a
// shard with bounded concurrency, and every goroutine in that pool records
// its own terminally-failed writes into what is naturally a single
// per-worker (or per-bucket) IntervalSet. Pushing synchronization onto the
// caller would mean either serializing the worker pool around every failed
// write (defeating the point of bounded concurrency) or every caller
// re-inventing the same mutex. The cost -- one uncontended mutex per call,
// and calls are only as frequent as failed writes, not every write -- is
// negligible next to that risk.
type IntervalSet struct {
	mu     sync.Mutex
	ranges []ivRange
}

// Add records a single index as never written. Equivalent to
// AddRange(i, i+1).
func (s *IntervalSet) Add(i uint64) {
	s.AddRange(i, i+1)
}

// AddRange records every index in [lo, hi) as never written, merging with
// any existing ranges it overlaps or touches. If hi <= lo the range is
// empty and the call is a no-op: there is no index to record, and treating
// an inverted or empty range as an error would force every caller to
// special-case a condition that carries no information.
func (s *IntervalSet) AddRange(lo, hi uint64) {
	if hi <= lo {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	r := ivRange{lo: lo, hi: hi}

	// i is the first existing range that could merge with r from the
	// left (its Hi reaches at least r.Lo, including the exactly-adjacent
	// case where Hi == Lo).
	i := sort.Search(len(s.ranges), func(k int) bool { return s.ranges[k].hi >= r.lo })

	// j scans forward from i while existing ranges overlap or are
	// adjacent to r from the right (their Lo is at or before r.Hi).
	j := i
	for j < len(s.ranges) && s.ranges[j].lo <= r.hi {
		if s.ranges[j].lo < r.lo {
			r.lo = s.ranges[j].lo
		}
		if s.ranges[j].hi > r.hi {
			r.hi = s.ranges[j].hi
		}
		j++
	}

	merged := make([]ivRange, 0, len(s.ranges)-(j-i)+1)
	merged = append(merged, s.ranges[:i]...)
	merged = append(merged, r)
	merged = append(merged, s.ranges[j:]...)
	s.ranges = merged
}

// Remove un-marks a single index, splitting its range if the index falls
// strictly inside one. This is the only operation that can increase
// Len(). Removing an index not covered by any range is a no-op.
func (s *IntervalSet) Remove(i uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := sort.Search(len(s.ranges), func(k int) bool { return s.ranges[k].hi > i })
	if k >= len(s.ranges) || s.ranges[k].lo > i {
		return // not present
	}
	r := s.ranges[k]

	switch {
	case r.lo == i && r.hi == i+1:
		// The only index in this range: drop the range entirely.
		s.ranges = append(s.ranges[:k], s.ranges[k+1:]...)
	case r.lo == i:
		// First index of the range: shrink from the front.
		s.ranges[k].lo = i + 1
	case r.hi == i+1:
		// Last index of the range: shrink from the back.
		s.ranges[k].hi = i
	default:
		// Interior index: split into two ranges, increasing Len() by one.
		left := ivRange{lo: r.lo, hi: i}
		right := ivRange{lo: i + 1, hi: r.hi}
		s.ranges = append(s.ranges, ivRange{})
		copy(s.ranges[k+2:], s.ranges[k+1:])
		s.ranges[k] = left
		s.ranges[k+1] = right
	}
}

// Contains reports whether i falls inside any recorded range.
func (s *IntervalSet) Contains(i uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := sort.Search(len(s.ranges), func(k int) bool { return s.ranges[k].hi > i })
	return k < len(s.ranges) && s.ranges[k].lo <= i
}

// Len returns the number of ranges, not the number of indices. This is
// the quantity the compactness guarantee bounds: it must track the number
// of fault windows, never the number of objects.
func (s *IntervalSet) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ranges)
}

// Count returns the total number of indices covered by all ranges.
func (s *IntervalSet) Count() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total uint64
	for _, r := range s.ranges {
		total += r.hi - r.lo
	}
	return total
}

// Ranges returns a copy of the set as [lo, hi) pairs, in order. It is the
// Go-side counterpart of MarshalJSON, for callers that move the set through
// a struct field rather than through JSON.
func (s *IntervalSet) Ranges() [][2]uint64 {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.ranges) == 0 {
		return nil
	}
	out := make([][2]uint64, 0, len(s.ranges))
	for _, r := range s.ranges {
		out = append(out, [2]uint64{r.lo, r.hi})
	}
	return out
}

// NewIntervalSet builds a set from [lo, hi) pairs, merging them through the
// same path AddRange uses, so unsorted or overlapping input is still
// normalised into a compact set.
func NewIntervalSet(pairs [][2]uint64) *IntervalSet {
	s := &IntervalSet{}
	for _, p := range pairs {
		s.AddRange(p[0], p[1])
	}
	return s
}

// MarshalJSON encodes the set as a compact array of [lo, hi) pairs, e.g.
// [[0,10],[100,200]], so the file an engineer opens after a run shows
// exactly which fault windows were excluded, not a manifest of objects.
func (s *IntervalSet) MarshalJSON() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	pairs := make([][2]uint64, 0, len(s.ranges))
	for _, r := range s.ranges {
		pairs = append(pairs, [2]uint64{r.lo, r.hi})
	}
	return json.Marshal(pairs)
}

// UnmarshalJSON decodes the [[lo,hi],...] form produced by MarshalJSON.
// Ranges are re-inserted through the same merge path AddRange uses, so a
// hand-edited or concatenated file that is unsorted, overlapping, or
// contains degenerate pairs still decodes into a valid, compact set.
func (s *IntervalSet) UnmarshalJSON(b []byte) error {
	var pairs [][2]uint64
	if err := json.Unmarshal(b, &pairs); err != nil {
		return fmt.Errorf("objstore: decode IntervalSet: %w", err)
	}

	s.mu.Lock()
	s.ranges = nil
	s.mu.Unlock()

	for _, p := range pairs {
		s.AddRange(p[0], p[1])
	}
	return nil
}

// Unwritten is the per-run record of indices never successfully written,
// keyed by bucket name. Seed identifies the run it belongs to so a
// resumed verify pass can confirm it is consuming the exclusion list for
// the run it is actually verifying, not a stale one from a previous seed.
type Unwritten struct {
	Seed    string                  `json:"seed"`
	Buckets map[string]*IntervalSet `json:"buckets"`
}

// Merge folds other's per-bucket sets into u, unioning any bucket both
// sides already have rather than overwriting it. This is how Task 13
// combines each worker's independent record of its own shard's failed
// writes into the single file a verify pass loads.
//
// If u.Seed is unset it adopts other.Seed; Merge does not otherwise
// reconcile or validate Seed, since the caller (the end of a run) is the
// one position that already knows every merged Unwritten belongs to the
// same run.
func (u *Unwritten) Merge(other *Unwritten) {
	if other == nil {
		return
	}
	if u.Seed == "" {
		u.Seed = other.Seed
	}
	if u.Buckets == nil {
		u.Buckets = make(map[string]*IntervalSet, len(other.Buckets))
	}

	for bucket, set := range other.Buckets {
		if set == nil {
			continue
		}
		dst, ok := u.Buckets[bucket]
		if !ok {
			dst = &IntervalSet{}
			u.Buckets[bucket] = dst
		}

		set.mu.Lock()
		ranges := append([]ivRange(nil), set.ranges...)
		set.mu.Unlock()

		for _, r := range ranges {
			dst.AddRange(r.lo, r.hi)
		}
	}
}

// LoadUnwritten reads and decodes an Unwritten previously written by Save.
func LoadUnwritten(path string) (*Unwritten, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("objstore: load unwritten set from %s: %w", path, err)
	}

	var u Unwritten
	if err := json.Unmarshal(data, &u); err != nil {
		return nil, fmt.Errorf("objstore: parse unwritten set from %s: %w", path, err)
	}
	if u.Buckets == nil {
		u.Buckets = make(map[string]*IntervalSet)
	}
	return &u, nil
}

// Save writes u to path as JSON. It is called at the end of a run that may
// have just survived a cluster being broken, so a crash or kill mid-write
// must never leave a truncated, unparsable file at path: Save writes to a
// temp file in the same directory, fsyncs it, and only then renames it
// into place. The rename is atomic on the filesystems this tool targets,
// so a reader of path always sees either the previous complete file or
// the new complete file, never a partial one.
func (u *Unwritten) Save(path string) error {
	data, err := json.Marshal(u)
	if err != nil {
		return fmt.Errorf("objstore: marshal unwritten set: %w", err)
	}

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("objstore: create temp file for %s: %w", path, err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }() // no-op once renamed

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("objstore: write temp file for %s: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("objstore: sync temp file for %s: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("objstore: close temp file for %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("objstore: rename temp file to %s: %w", path, err)
	}
	return nil
}
