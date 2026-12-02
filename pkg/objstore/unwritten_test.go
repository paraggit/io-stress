package objstore

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
)

// TestIntervalSetMergesAdjacent is the core compactness guarantee: whether
// indices arrive one at a time or as two adjacent ranges, the set must
// collapse to a single range rather than growing one entry per index.
func TestIntervalSetMergesAdjacent(t *testing.T) {
	var s IntervalSet
	for i := uint64(0); i < 1000; i++ {
		s.Add(i)
	}
	if got := s.Len(); got != 1 {
		t.Fatalf("Len() after adding 0..999 one at a time = %d, want 1", got)
	}
	if got := s.Count(); got != 1000 {
		t.Fatalf("Count() after adding 0..999 one at a time = %d, want 1000", got)
	}

	var s2 IntervalSet
	s2.AddRange(0, 500)
	s2.AddRange(500, 1000)
	if got := s2.Len(); got != 1 {
		t.Fatalf("Len() after adding [0,500) and [500,1000) = %d, want 1", got)
	}
	if got := s2.Count(); got != 1000 {
		t.Fatalf("Count() after adding [0,500) and [500,1000) = %d, want 1000", got)
	}
	if !s2.Contains(0) || !s2.Contains(499) || !s2.Contains(500) || !s2.Contains(999) {
		t.Fatalf("expected merged range to contain its boundary indices")
	}
	if s2.Contains(1000) {
		t.Fatalf("merged range should be half-open; must not contain 1000")
	}
}

// TestIntervalSetSplitsOnRemove covers the one operation that can increase
// Len(): removing an interior index splits one range into two.
func TestIntervalSetSplitsOnRemove(t *testing.T) {
	var s IntervalSet
	s.AddRange(0, 1000)
	s.Remove(500)

	if got := s.Len(); got != 2 {
		t.Fatalf("Len() after removing interior index = %d, want 2", got)
	}
	if s.Contains(500) {
		t.Fatalf("Contains(500) = true after Remove(500), want false")
	}
	if !s.Contains(499) || !s.Contains(501) {
		t.Fatalf("expected neighbors of removed index to remain present")
	}
	if got := s.Count(); got != 999 {
		t.Fatalf("Count() after removing one index from 1000 = %d, want 999", got)
	}
}

// TestIntervalSetRemoveBoundaries exercises the first/last/only-index and
// not-present cases called out as the tricky part of Remove.
func TestIntervalSetRemoveBoundaries(t *testing.T) {
	t.Run("first index of a range shrinks from the front", func(t *testing.T) {
		var s IntervalSet
		s.AddRange(10, 20)
		s.Remove(10)
		if got := s.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1", got)
		}
		if s.Contains(10) {
			t.Fatalf("Contains(10) = true, want false")
		}
		if !s.Contains(11) || !s.Contains(19) {
			t.Fatalf("expected remaining range [11,20) to still be present")
		}
		if got := s.Count(); got != 9 {
			t.Fatalf("Count() = %d, want 9", got)
		}
	})

	t.Run("last index of a range shrinks from the back", func(t *testing.T) {
		var s IntervalSet
		s.AddRange(10, 20)
		s.Remove(19)
		if got := s.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1", got)
		}
		if s.Contains(19) {
			t.Fatalf("Contains(19) = true, want false")
		}
		if !s.Contains(10) || !s.Contains(18) {
			t.Fatalf("expected remaining range [10,19) to still be present")
		}
		if got := s.Count(); got != 9 {
			t.Fatalf("Count() = %d, want 9", got)
		}
	})

	t.Run("only index in a single-index range removes the range", func(t *testing.T) {
		var s IntervalSet
		s.Add(42)
		s.Remove(42)
		if got := s.Len(); got != 0 {
			t.Fatalf("Len() = %d, want 0", got)
		}
		if got := s.Count(); got != 0 {
			t.Fatalf("Count() = %d, want 0", got)
		}
		if s.Contains(42) {
			t.Fatalf("Contains(42) = true after removing the only index, want false")
		}
	})

	t.Run("removing an index not present is a no-op", func(t *testing.T) {
		var s IntervalSet
		s.AddRange(10, 20)
		s.Remove(5)
		s.Remove(25)
		if got := s.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1 (no-op removal must not change ranges)", got)
		}
		if got := s.Count(); got != 10 {
			t.Fatalf("Count() = %d, want 10", got)
		}

		var empty IntervalSet
		empty.Remove(0)
		if got := empty.Len(); got != 0 {
			t.Fatalf("Len() on empty set after Remove = %d, want 0", got)
		}
	})
}

// TestIntervalSetStaysCompactUnderFaultPattern is the anti-goal guard: the
// whole point of this data structure is O(fault windows), not O(objects).
func TestIntervalSetStaysCompactUnderFaultPattern(t *testing.T) {
	var s IntervalSet
	const total = 1_000_000

	// Three disjoint "outage window" ranges out of a million indices.
	s.AddRange(1_000, 5_000)
	s.AddRange(200_000, 200_050)
	s.AddRange(999_000, total)

	if got := s.Len(); got != 3 {
		t.Fatalf("Len() after three disjoint outage windows = %d, want 3", got)
	}

	wantCount := uint64((5_000 - 1_000) + (200_050 - 200_000) + (total - 999_000))
	if got := s.Count(); got != wantCount {
		t.Fatalf("Count() = %d, want %d", got, wantCount)
	}

	if s.Contains(0) || s.Contains(999) || s.Contains(5_000) || s.Contains(200_050) {
		t.Fatalf("Contains() reported true for an index outside every outage window")
	}
	if !s.Contains(1_000) || !s.Contains(4_999) || !s.Contains(200_049) || !s.Contains(total-1) {
		t.Fatalf("Contains() reported false for an index inside an outage window")
	}
}

// TestIntervalSetDegenerateAddRange decides what AddRange(lo, hi) does when
// hi <= lo: nothing. It must not panic and must not create a bogus range.
func TestIntervalSetDegenerateAddRange(t *testing.T) {
	var s IntervalSet
	s.AddRange(10, 10) // empty range
	s.AddRange(10, 5)  // inverted range
	if got := s.Len(); got != 0 {
		t.Fatalf("Len() after degenerate AddRange calls = %d, want 0", got)
	}
	if got := s.Count(); got != 0 {
		t.Fatalf("Count() after degenerate AddRange calls = %d, want 0", got)
	}
}

// TestIntervalSetOverlappingAddRange covers overlapping and exactly
// adjacent ranges added out of order.
func TestIntervalSetOverlappingAddRange(t *testing.T) {
	t.Run("overlapping ranges merge", func(t *testing.T) {
		var s IntervalSet
		s.AddRange(0, 10)
		s.AddRange(5, 20)
		if got := s.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1", got)
		}
		if got := s.Count(); got != 20 {
			t.Fatalf("Count() = %d, want 20", got)
		}
		if !s.Contains(0) || !s.Contains(19) {
			t.Fatalf("expected merged range [0,20) to cover its endpoints")
		}
	})

	t.Run("exactly adjacent ranges merge into one", func(t *testing.T) {
		var s IntervalSet
		s.AddRange(0, 10)
		s.AddRange(10, 20)
		if got := s.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1, adjacent half-open ranges must merge", got)
		}
		if got := s.Count(); got != 20 {
			t.Fatalf("Count() = %d, want 20", got)
		}
	})

	t.Run("ranges added out of order still merge", func(t *testing.T) {
		var s IntervalSet
		s.AddRange(100, 200)
		s.AddRange(0, 10)
		s.AddRange(10, 100)
		if got := s.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1", got)
		}
		if got := s.Count(); got != 200 {
			t.Fatalf("Count() = %d, want 200", got)
		}
	})
}

// TestIntervalSetJSONRoundTrip checks the on-the-wire shape
// ([[lo,hi],...]) and that it survives a round trip.
func TestIntervalSetJSONRoundTrip(t *testing.T) {
	var s IntervalSet
	s.AddRange(0, 10)
	s.AddRange(100, 200)
	s.AddRange(500, 501)

	data, err := json.Marshal(&s)
	if err != nil {
		t.Fatalf("Marshal() returned unexpected error: %v", err)
	}

	var raw [][2]uint64
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("marshaled form is not [][2]uint64: %v (data=%s)", err, data)
	}
	want := [][2]uint64{{0, 10}, {100, 200}, {500, 501}}
	if len(raw) != len(want) {
		t.Fatalf("marshaled pairs = %v, want %v", raw, want)
	}
	for i := range want {
		if raw[i] != want[i] {
			t.Fatalf("marshaled pairs = %v, want %v", raw, want)
		}
	}

	var s2 IntervalSet
	if err := json.Unmarshal(data, &s2); err != nil {
		t.Fatalf("Unmarshal() returned unexpected error: %v", err)
	}
	if got, want := s2.Len(), s.Len(); got != want {
		t.Fatalf("round-tripped Len() = %d, want %d", got, want)
	}
	if got, want := s2.Count(), s.Count(); got != want {
		t.Fatalf("round-tripped Count() = %d, want %d", got, want)
	}
	for _, idx := range []uint64{0, 9, 10, 100, 199, 500, 501, 999} {
		if s.Contains(idx) != s2.Contains(idx) {
			t.Fatalf("Contains(%d) diverged after round trip: original=%v roundtripped=%v", idx, s.Contains(idx), s2.Contains(idx))
		}
	}

	// Empty set round-trips to "[]", not "null".
	var empty IntervalSet
	data, err = json.Marshal(&empty)
	if err != nil {
		t.Fatalf("Marshal() of empty set returned unexpected error: %v", err)
	}
	if !bytes.Equal(data, []byte("[]")) {
		t.Fatalf("Marshal() of empty set = %s, want []", data)
	}
	var empty2 IntervalSet
	if err := json.Unmarshal(data, &empty2); err != nil {
		t.Fatalf("Unmarshal() of empty set returned unexpected error: %v", err)
	}
	if got := empty2.Len(); got != 0 {
		t.Fatalf("Len() of round-tripped empty set = %d, want 0", got)
	}
}

// TestIntervalSetConcurrentAccess exercises the documented contract that
// IntervalSet is safe for concurrent use: many goroutines recording failed
// writes into a shared per-worker set (mirroring Task 13's bounded-
// concurrency worker pool), with readers racing alongside them. Run with
// -race, this must not report a data race, and the set must still end up
// exactly as compact and correct as sequential adds would produce.
func TestIntervalSetConcurrentAccess(t *testing.T) {
	var s IntervalSet
	const n = 2000

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx uint64) {
			defer wg.Done()
			s.Add(idx)
		}(uint64(i))
	}
	// Concurrent readers racing with the writers above.
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.Contains(uint64(n / 2))
			_ = s.Len()
			_ = s.Count()
		}()
	}
	wg.Wait()

	if got := s.Len(); got != 1 {
		t.Fatalf("Len() after concurrent adds of 0..%d = %d, want 1", n-1, got)
	}
	if got := s.Count(); got != n {
		t.Fatalf("Count() after concurrent adds of 0..%d = %d, want %d", n-1, got, n)
	}
}

// TestUnwrittenMergeAcrossWorkers merges four per-worker sets over disjoint
// shards into a union whose Count() is the sum of the parts.
func TestUnwrittenMergeAcrossWorkers(t *testing.T) {
	seed := "seed-abc"
	merged := &Unwritten{Seed: seed, Buckets: map[string]*IntervalSet{}}

	for w := 0; w < 4; w++ {
		worker := &Unwritten{Seed: seed, Buckets: map[string]*IntervalSet{}}
		set := &IntervalSet{}
		lo := uint64(w * 1000)
		set.AddRange(lo, lo+250)
		worker.Buckets["bucket-0"] = set
		merged.Merge(worker)
	}

	got := merged.Buckets["bucket-0"]
	if got == nil {
		t.Fatalf("expected bucket-0 to be present after merge")
	}
	if wantCount := uint64(4 * 250); got.Count() != wantCount {
		t.Fatalf("merged Count() = %d, want %d", got.Count(), wantCount)
	}
	if got.Len() != 4 {
		t.Fatalf("merged disjoint shards Len() = %d, want 4 (shards do not touch)", got.Len())
	}

	// Overlapping sets for the same bucket must merge, not double count.
	a := &Unwritten{Seed: seed, Buckets: map[string]*IntervalSet{"bucket-1": {}}}
	a.Buckets["bucket-1"].AddRange(0, 100)
	b := &Unwritten{Seed: seed, Buckets: map[string]*IntervalSet{"bucket-1": {}}}
	b.Buckets["bucket-1"].AddRange(50, 150)

	a.Merge(b)
	if got := a.Buckets["bucket-1"].Count(); got != 150 {
		t.Fatalf("overlapping merge Count() = %d, want 150", got)
	}
	if got := a.Buckets["bucket-1"].Len(); got != 1 {
		t.Fatalf("overlapping merge Len() = %d, want 1", got)
	}
}

// TestUnwrittenSaveLoad round-trips an Unwritten through disk, including
// the empty-set and single-range cases, and checks Save writes atomically
// (no partial file left behind on the final path under normal operation).
func TestUnwrittenSaveLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "unwritten.json")

	u := &Unwritten{
		Seed: "deadbeef",
		Buckets: map[string]*IntervalSet{
			"bucket-empty": {},
			"bucket-one":   {},
		},
	}
	u.Buckets["bucket-one"].AddRange(42, 43)

	if err := u.Save(path); err != nil {
		t.Fatalf("Save() returned unexpected error: %v", err)
	}

	loaded, err := LoadUnwritten(path)
	if err != nil {
		t.Fatalf("LoadUnwritten() returned unexpected error: %v", err)
	}

	if loaded.Seed != u.Seed {
		t.Fatalf("loaded.Seed = %q, want %q", loaded.Seed, u.Seed)
	}
	if len(loaded.Buckets) != len(u.Buckets) {
		t.Fatalf("loaded.Buckets has %d entries, want %d", len(loaded.Buckets), len(u.Buckets))
	}
	for name, set := range u.Buckets {
		gotSet, ok := loaded.Buckets[name]
		if !ok {
			t.Fatalf("loaded set missing bucket %q", name)
		}
		if gotSet.Len() != set.Len() || gotSet.Count() != set.Count() {
			t.Fatalf("bucket %q: loaded Len/Count = %d/%d, want %d/%d", name, gotSet.Len(), gotSet.Count(), set.Len(), set.Count())
		}
	}
	if !loaded.Buckets["bucket-one"].Contains(42) {
		t.Fatalf("loaded bucket-one does not contain 42")
	}

	// No leftover temp files in the directory after a successful Save.
	entries, err := filepath.Glob(filepath.Join(dir, "*"))
	if err != nil {
		t.Fatalf("failed to list temp dir: %v", err)
	}
	if len(entries) != 1 || entries[0] != path {
		t.Fatalf("directory contents after Save = %v, want exactly [%s]", entries, path)
	}
}
