package fakes3

import (
	"bytes"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testBucket = "b"

func doRequest(t *testing.T, method, url string, body []byte, headers map[string]string) *http.Response {
	t.Helper()
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("building request: %v", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	return resp
}

func TestPutGetHeadDeleteRoundTrip(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	body := []byte("hello fake s3")

	putResp := doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", body, nil)
	defer putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200", putResp.StatusCode)
	}
	etag := putResp.Header.Get("ETag")
	if etag == "" {
		t.Fatal("PUT response has no ETag header")
	}

	getResp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", getResp.StatusCode)
	}
	got, err := io.ReadAll(getResp.Body)
	if err != nil {
		t.Fatalf("reading GET body: %v", err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("GET body = %q, want %q", got, body)
	}
	if getResp.Header.Get("ETag") != etag {
		t.Errorf("GET ETag = %q, want %q (from PUT)", getResp.Header.Get("ETag"), etag)
	}

	headResp := doRequest(t, http.MethodHead, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD status = %d, want 200", headResp.StatusCode)
	}
	if headResp.Header.Get("Content-Length") != "13" {
		t.Errorf("HEAD Content-Length = %q, want %q", headResp.Header.Get("Content-Length"), "13")
	}

	delResp := doRequest(t, http.MethodDelete, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE status = %d, want 204", delResp.StatusCode)
	}

	getAfterDel := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer getAfterDel.Body.Close()
	if getAfterDel.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after DELETE status = %d, want 404", getAfterDel.StatusCode)
	}

	// DeleteObject is idempotent: deleting an already-absent key is still
	// a 204, never a 404.
	delAgain := doRequest(t, http.MethodDelete, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer delAgain.Body.Close()
	if delAgain.StatusCode != http.StatusNoContent {
		t.Fatalf("second DELETE status = %d, want 204 (delete must be idempotent)", delAgain.StatusCode)
	}
}

func TestPutToUnknownBucketIsNoSuchBucket(t *testing.T) {
	s := New(t)
	resp := doRequest(t, http.MethodPut, s.URL+"/does-not-exist/k1", []byte("x"), nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("PUT to unknown bucket status = %d, want 404", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if !bytes.Contains(body, []byte("NoSuchBucket")) {
		t.Errorf("error body = %q, want it to contain NoSuchBucket", body)
	}
}

func TestHeadMissingKeyIs404WithNoBody(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	resp := doRequest(t, http.MethodHead, s.URL+"/"+testBucket+"/missing", nil, nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("HEAD missing key status = %d, want 404", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if len(body) != 0 {
		t.Errorf("HEAD error response body = %q, want empty (HEAD never carries a body)", body)
	}
}

func TestRangeRequest(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	body := []byte("0123456789")
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", body, nil).Body.Close()

	resp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, map[string]string{"Range": "bytes=2-4"})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("ranged GET status = %d, want 206", resp.StatusCode)
	}
	if want := "bytes 2-4/10"; resp.Header.Get("Content-Range") != want {
		t.Errorf("Content-Range = %q, want %q", resp.Header.Get("Content-Range"), want)
	}
	got, _ := io.ReadAll(resp.Body)
	if string(got) != "234" {
		t.Errorf("ranged GET body = %q, want %q", got, "234")
	}
}

func TestInjectFaultPerKeyStatusCodeIsConsumed(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", []byte("x"), nil).Body.Close()

	s.InjectFault(testBucket, "k1", Fault{StatusCode: 503, Code: "SlowDown", Remaining: 1})

	first := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer first.Body.Close()
	if first.StatusCode != 503 {
		t.Fatalf("first GET status = %d, want 503", first.StatusCode)
	}
	body, _ := io.ReadAll(first.Body)
	if !bytes.Contains(body, []byte("SlowDown")) {
		t.Errorf("error body = %q, want it to contain SlowDown", body)
	}
	if first.Header.Get("x-amz-request-id") == "" {
		t.Error("fault response has no x-amz-request-id header")
	}

	// Remaining: 1 means the fault applied exactly once; the next request
	// must see normal behavior again.
	second := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer second.Body.Close()
	if second.StatusCode != http.StatusOK {
		t.Fatalf("second GET status = %d, want 200 (fault should have been consumed)", second.StatusCode)
	}
}

func TestInjectGlobalFaultAppliesToAnyKey(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", []byte("x"), nil).Body.Close()
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k2", []byte("y"), nil).Body.Close()

	s.InjectGlobalFault(Fault{StatusCode: 500, Code: "InternalError"})

	for _, key := range []string{"k1", "k2"} {
		resp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/"+key, nil, nil)
		resp.Body.Close()
		if resp.StatusCode != 500 {
			t.Errorf("GET %s status = %d, want 500 under global fault", key, resp.StatusCode)
		}
	}

	s.ClearGlobalFault()
	resp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET after ClearGlobalFault status = %d, want 200", resp.StatusCode)
	}
}

func TestPerKeyFaultTakesPrecedenceOverGlobal(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", []byte("x"), nil).Body.Close()

	s.InjectGlobalFault(Fault{StatusCode: 500, Code: "InternalError"})
	s.InjectFault(testBucket, "k1", Fault{StatusCode: 503, Code: "SlowDown"})

	resp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("GET status = %d, want 503 (per-key fault must win over global)", resp.StatusCode)
	}
}

func TestTruncateBytesCutsOffBody(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	body := bytes.Repeat([]byte("a"), 1000)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", body, nil).Body.Close()

	s.InjectFault(testBucket, "k1", Fault{TruncateBytes: 100})

	resp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d, want 200 (truncation is a body fault, not a status fault)", resp.StatusCode)
	}
	if resp.Header.Get("Content-Length") != "1000" {
		t.Errorf("Content-Length = %q, want %q (advertised length must stay the full size)", resp.Header.Get("Content-Length"), "1000")
	}
	_, err := io.ReadAll(resp.Body)
	if err == nil {
		t.Fatal("reading a truncated body succeeded; want a short-read error")
	}
}

func TestInjectFaultDelay(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", []byte("x"), nil).Body.Close()

	const delay = 150 * time.Millisecond
	s.InjectFault(testBucket, "k1", Fault{Delay: delay})

	start := time.Now()
	resp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
	defer resp.Body.Close()
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d, want 200 (a bare delay fault must not change the outcome)", resp.StatusCode)
	}
	if elapsed < delay {
		t.Errorf("GET returned after %v, want at least the injected delay of %v", elapsed, delay)
	}
}

// TestInjectFaultRemainingIsExactUnderConcurrency pins down that a
// Remaining: 1 fault fires exactly once even when many requests race
// against it simultaneously: matching the fault and decrementing it must
// be a single atomic step, or two concurrent requests can both observe
// Remaining == 1 before either decrements it and both get the fault.
func TestInjectFaultRemainingIsExactUnderConcurrency(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", []byte("x"), nil).Body.Close()

	const n = 50
	s.InjectFault(testBucket, "k1", Fault{StatusCode: 503, Code: "SlowDown", Remaining: 1})

	var faulted atomic.Int32
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			resp := doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil)
			defer resp.Body.Close()
			if resp.StatusCode == 503 {
				faulted.Add(1)
			} else if resp.StatusCode != http.StatusOK {
				t.Errorf("GET status = %d, want 503 (faulted) or 200 (fault already consumed)", resp.StatusCode)
			}
		}()
	}
	wg.Wait()

	if got := faulted.Load(); got != 1 {
		t.Errorf("faulted request count = %d, want exactly 1 (Remaining: 1 must not over-fire under concurrency)", got)
	}
}

func TestCallsAndCallCount(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", []byte("x"), nil).Body.Close()
	doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil).Body.Close()
	doRequest(t, http.MethodGet, s.URL+"/"+testBucket+"/k1", nil, nil).Body.Close()
	doRequest(t, http.MethodHead, s.URL+"/"+testBucket+"/k1", nil, nil).Body.Close()
	doRequest(t, http.MethodDelete, s.URL+"/"+testBucket+"/k1", nil, nil).Body.Close()

	if n := s.CallCount(OpPutObject); n != 1 {
		t.Errorf("CallCount(PutObject) = %d, want 1", n)
	}
	if n := s.CallCount(OpGetObject); n != 2 {
		t.Errorf("CallCount(GetObject) = %d, want 2", n)
	}
	if n := s.CallCount(OpHeadObject); n != 1 {
		t.Errorf("CallCount(HeadObject) = %d, want 1", n)
	}
	if n := s.CallCount(OpDeleteObject); n != 1 {
		t.Errorf("CallCount(DeleteObject) = %d, want 1", n)
	}

	calls := s.Calls()
	if len(calls) != 5 {
		t.Fatalf("len(Calls()) = %d, want 5", len(calls))
	}
	if calls[0].Op != OpPutObject || calls[0].Bucket != testBucket || calls[0].Key != "k1" {
		t.Errorf("Calls()[0] = %+v, want a PutObject call on %s/k1", calls[0], testBucket)
	}

	s.ResetCalls()
	if n := len(s.Calls()); n != 0 {
		t.Errorf("len(Calls()) after ResetCalls() = %d, want 0", n)
	}
	// Objects must survive a call-log reset.
	if _, ok := s.Object(testBucket, "k1"); ok {
		t.Error("k1 still exists after DELETE; ResetCalls must not resurrect deleted objects")
	}
}

func TestObjectAccessor(t *testing.T) {
	s := New(t)
	s.CreateBucket(testBucket)
	doRequest(t, http.MethodPut, s.URL+"/"+testBucket+"/k1", []byte("hello"), nil).Body.Close()

	obj, ok := s.Object(testBucket, "k1")
	if !ok {
		t.Fatal("Object() reported k1 missing after a successful PUT")
	}
	if string(obj.Data) != "hello" {
		t.Errorf("Object().Data = %q, want %q", obj.Data, "hello")
	}
	if obj.ETag == "" {
		t.Error("Object().ETag is empty")
	}

	if _, ok := s.Object(testBucket, "nope"); ok {
		t.Error("Object() reported a never-put key as present")
	}
	if _, ok := s.Object("no-such-bucket", "k1"); ok {
		t.Error("Object() reported a key present in a nonexistent bucket")
	}
}
