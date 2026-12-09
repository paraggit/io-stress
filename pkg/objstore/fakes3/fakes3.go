// Package fakes3 is a small, in-memory S3-compatible HTTP server used by
// this repository's tests to exercise pkg/objstore (and, from Task 13,
// pkg/worker) without ever reaching a real network or a real NooBaa
// endpoint.
//
// It is deliberately a real, importable package rather than a _test.go
// file: a _test.go file is invisible to any package other than the one it
// lives in, and multiple packages across this module need the exact same
// fake (Task 8 adds listing and batched delete against it, Task 10 adds
// versioning and delete markers, Task 13 drives it from pkg/worker's
// tests). One shared implementation, extended in place as those tasks
// land, is what keeps all of those test suites exercising the same
// simulated server instead of three hand-rolled, silently-diverging
// copies of it.
//
// The server understands exactly the S3 operations pkg/objstore currently
// implements — PutObject, GetObject (including byte-range reads),
// HeadObject, DeleteObject, ListObjectsV2 (paginated, with prefix and
// delimiter support) and DeleteObjects (batched delete, including
// per-key failures inside an otherwise-200 response) — addressed
// path-style ("http://host/bucket/key"), which is what NewS3Client's
// UsePathStyle setting produces. classifyOp is the single place that maps
// an inbound request to an operation name; it is written as a small
// switch specifically so a later task can add a case (e.g.
// GET+"?versions" for ListObjectVersions in Task 10) rather than
// reimplementing request routing.
//
// Fault injection (InjectFault / InjectGlobalFault) and the call log
// (Calls / CallCount) are the two hooks every later task's tests lean on:
// the former to simulate NooBaa degrading (a specific status code, added
// latency, or a body that cuts off mid-transfer), the latter to assert on
// how many times, and with what, the fake was actually called.
package fakes3

import (
	"crypto/md5" //nolint:gosec // used only to synthesize a realistic S3 ETag for a fake server, never for anything security-sensitive
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Operation names recorded in Call.Op and returned by CallCount, one per
// S3 API this fake currently implements. A request this fake cannot
// classify (including every operation later tasks still need to add) is
// recorded as OpUnknown rather than guessed at.
const (
	OpPutObject               = "PutObject"
	OpGetObject               = "GetObject"
	OpHeadObject              = "HeadObject"
	OpDeleteObject            = "DeleteObject"
	OpListObjectsV2           = "ListObjectsV2"
	OpDeleteObjects           = "DeleteObjects"
	OpCreateMultipartUpload   = "CreateMultipartUpload"
	OpUploadPart              = "UploadPart"
	OpCompleteMultipartUpload = "CompleteMultipartUpload"
	OpAbortMultipartUpload    = "AbortMultipartUpload"
	OpListMultipartUploads    = "ListMultipartUploads"
	OpPutBucketVersioning     = "PutBucketVersioning"
	OpGetBucketVersioning     = "GetBucketVersioning"
	OpListObjectVersions      = "ListObjectVersions"
	OpUnknown                 = "Unknown"
)

// Object is one stored object's state, as returned by Server.Object: the
// current/latest version of a key, exactly as a plain (non-versioned)
// caller would see it. VersionID is empty unless the owning bucket has had
// versioning enabled (see bucket.versioningEnabled) at the time this
// version was written.
type Object struct {
	Data      []byte
	ETag      string
	VersionID string
}

// objectVersion is one entry in a key's version history: either a real
// stored version (isDeleteMarker false, data/etag populated) or a delete
// marker (isDeleteMarker true, data/etag empty) — real S3's mechanism for
// recording "this key was deleted" on a versioned bucket without actually
// erasing what came before it. versionID is empty for every version ever
// written while the owning bucket had versioning disabled; it is otherwise
// assigned by Server.nextVersionID, which guarantees monotonically
// increasing, lexicographically-sortable IDs (see nextVersionID's doc
// comment) so this fake's own pagination can order entries by comparing
// version ID strings directly.
type objectVersion struct {
	versionID      string
	data           []byte
	etag           string
	isDeleteMarker bool
}

// keyVersions is the complete version history for one key within a
// bucket, oldest first: the last element of versions is always the
// key's current/latest version (or delete marker). A non-versioned
// bucket never lets this grow past one entry — see putObject and
// handleDelete — which is what keeps this fake's non-versioned behavior
// identical to the single-Object-per-key model it used before versioning
// existed.
type keyVersions struct {
	versions []objectVersion
}

// latest returns the current (newest) entry in kv's history, or nil if kv
// is nil or has no versions at all (a key that was hard-deleted on a
// non-versioned bucket is removed from the bucket's objects map entirely,
// so in practice kv is never itself non-nil with zero versions, but latest
// treats that case the same as "absent" rather than panicking).
func (kv *keyVersions) latest() *objectVersion {
	if kv == nil || len(kv.versions) == 0 {
		return nil
	}
	return &kv.versions[len(kv.versions)-1]
}

// Fault describes server-side misbehavior to inject for matching
// requests. The zero value is a no-op: every field defaults to "do
// nothing extra", so a caller only sets the fields it cares about.
//
// Exactly one of StatusCode or TruncateBytes should be set for a given
// Fault (StatusCode short-circuits the request entirely, before any
// object lookup; TruncateBytes only has an effect on an otherwise
// successful GetObject). Delay composes with either.
type Fault struct {
	// StatusCode, when non-zero, makes the server respond with this HTTP
	// status and an S3-shaped XML error body instead of performing the
	// requested operation at all.
	StatusCode int
	// Code is the S3 error code placed in the XML error body's <Code>
	// element (e.g. "SlowDown", "InternalError"). Only meaningful when
	// StatusCode is set. Defaults to a value derived from StatusCode when
	// empty.
	Code string
	// Message is the S3 error message placed in the XML error body's
	// <Message> element. Only meaningful when StatusCode is set. Defaults
	// to the standard HTTP status text when empty.
	Message string
	// Delay, when positive, is slept before the server does anything else
	// for a matching request — including before deciding whether
	// StatusCode applies. Use it alone (StatusCode and TruncateBytes both
	// zero) to simulate a slow-but-otherwise-normal response.
	Delay time.Duration
	// TruncateBytes, when positive and less than the number of bytes an
	// otherwise-successful GetObject would return, makes the server
	// advertise the full Content-Length but close the connection after
	// writing only this many bytes — simulating a connection that dies
	// mid-transfer. Ignored for every other operation and ignored when
	// StatusCode is also set (StatusCode wins).
	TruncateBytes int64
	// Remaining caps how many matching requests this Fault still applies
	// to; it is decremented once per matching request and the Fault is
	// removed once it reaches zero. Zero (the Go zero value) means
	// "unlimited": the Fault applies to every matching request until
	// explicitly cleared. This is the common case in a test that wants
	// "the next call fails like this" to set Remaining: 1.
	Remaining int
	// Skip, when positive, lets this many otherwise-matching requests
	// through completely unaffected before the fault begins applying at
	// all — decremented once per matching request, independently of
	// Remaining, which only starts counting down once Skip reaches zero.
	// This is what lets a test target, say, "the 3rd request to this key"
	// (e.g. the first UploadPart after a multipart upload's
	// CreateMultipartUpload and one earlier successful UploadPart) rather
	// than only ever the very first.
	Skip int
	// BadETag, when non-empty, makes an otherwise-successful
	// CompleteMultipartUpload response report (and persist) this ETag
	// instead of the one this fake actually computed from the uploaded
	// parts — simulating a server that stores an object's bytes correctly
	// but corrupts or miscomputes the ETag it reports for them. Ignored by
	// every other operation. Meaningless combined with a non-zero
	// StatusCode, which short-circuits the request before any operation
	// (including CompleteMultipartUpload) runs at all.
	BadETag string
}

func (f Fault) code() string {
	if f.Code != "" {
		return f.Code
	}
	return strings.ReplaceAll(http.StatusText(f.StatusCode), " ", "")
}

func (f Fault) message() string {
	if f.Message != "" {
		return f.Message
	}
	return http.StatusText(f.StatusCode)
}

// Call is one HTTP request the fake received, recorded regardless of
// whether it matched a known operation or a fault. Query is the parsed
// query string, for later tasks to distinguish e.g. a DeleteObjects POST
// (query.Has("delete")) from a plain object POST.
type Call struct {
	Op         string
	Method     string
	Bucket     string
	Key        string
	Query      url.Values
	StatusCode int
	RequestID  string
	Time       time.Time
}

type bucket struct {
	objects map[string]*keyVersions
	// versioningEnabled is this fake's (deliberately simplified) model of
	// bucket versioning: true once PutBucketVersioning(enabled=true) has
	// been called, false otherwise — including after
	// PutBucketVersioning(enabled=false), which real S3 calls "Suspended"
	// and treats subtly differently (e.g. a suspended bucket's next PUT
	// gets the special "null" version ID, and pre-existing versions are
	// retained). This fake does not model that distinction: once
	// versioning is turned back off, it behaves exactly like a bucket that
	// was never versioned (new PUTs overwrite, DELETE hard-deletes) even
	// though real S3 would still retain versions written while it was
	// enabled. Task 10's required tests only exercise the Enabled <->
	// not-Enabled toggle itself (TestVersioningToggle), not Suspended's
	// null-version nuance, so this simplification is deliberate, not an
	// oversight.
	versioningEnabled bool
}

// multipartUpload is one in-progress CreateMultipartUpload's server-side
// state: the (bucket, key) it targets — kept so UploadPart/Complete/Abort
// can reject a request that names the right uploadId but the wrong bucket
// or key, exactly as real S3 does — and the parts received so far, keyed
// by part number so UploadPart calls can arrive out of order or be retried
// without duplicating a part.
type multipartUpload struct {
	bucket string
	key    string
	parts  map[int32][]byte
}

// Server is an in-memory, path-style S3-compatible HTTP server. Build one
// with New; it is torn down automatically via (testing.T).Cleanup.
type Server struct {
	// URL is the base endpoint, suitable for ClientOpts.Endpoint directly
	// (plain HTTP — there is no TLS layer here, since every test using
	// this fake cares about S3 semantics, not certificate trust, which
	// client_test.go already covers separately).
	URL string

	httpServer     *httptest.Server
	reqCounter     atomic.Uint64
	uploadCounter  atomic.Uint64
	versionCounter atomic.Uint64

	mu          sync.Mutex
	buckets     map[string]*bucket
	uploads     map[string]*multipartUpload
	keyFaults   map[string]*Fault
	globalFault *Fault
	calls       []Call
}

// New starts a fake S3 server and registers its shutdown with t.Cleanup.
// No buckets exist until CreateBucket is called; every operation against
// an unknown bucket behaves like real S3 and fails with NoSuchBucket (or,
// for the bucket-agnostic classifyOp fallback, is simply not handled).
func New(t *testing.T) *Server {
	t.Helper()
	s := newServer()
	s.httpServer = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.httpServer.Close)
	s.URL = s.httpServer.URL
	return s
}

// NewTLS is New over HTTPS, with a self-signed certificate the caller is
// expected to skip verifying (objstore.Options.InsecureTLS).
//
// It exists because SigV4 signs the payload when the endpoint is plain
// HTTP, and signing a payload requires rewinding the body to hash it. The
// deterministic payload reader this repository streams to PutObject is not
// seekable, so a test that drives a real upload has to go over HTTPS —
// where the SDK uses UNSIGNED-PAYLOAD — exactly as a production run against
// an https:// NooBaa or RGW endpoint does. Use New for tests that assert on
// S3 semantics and NewTLS for tests that stream a real object body.
func NewTLS(t *testing.T) *Server {
	t.Helper()
	s := newServer()
	s.httpServer = httptest.NewTLSServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.httpServer.Close)
	s.URL = s.httpServer.URL
	return s
}

func newServer() *Server {
	return &Server{
		buckets:   make(map[string]*bucket),
		uploads:   make(map[string]*multipartUpload),
		keyFaults: make(map[string]*Fault),
	}
}

// CreateBucket registers an empty bucket. Calling it more than once for
// the same name is a no-op (existing objects are preserved).
func (s *Server) CreateBucket(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.buckets[name]; !ok {
		s.buckets[name] = &bucket{objects: make(map[string]*keyVersions)}
	}
}

// Object returns the current/latest version of bucketName/key — exactly
// what a plain (non-versioned) caller would see — and whether it exists.
// If the key's latest version is a delete marker (possible only on a
// versioned bucket, after a Delete with no explicit version ID), Object
// reports the key as absent, matching what a plain GetObject/HeadObject
// against that key would see; use a Server-level versions accessor (none
// exists yet; tests needing the full history go through pkg/objstore's
// ListVersions against this same server instead) to see delete markers
// themselves.
func (s *Server) Object(bucketName, key string) (Object, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.buckets[bucketName]
	if !ok {
		return Object{}, false
	}
	v := b.objects[key].latest()
	if v == nil || v.isDeleteMarker {
		return Object{}, false
	}
	return Object{Data: v.data, ETag: v.etag, VersionID: v.versionID}, true
}

// DropObject removes a key and every version of it outright, with no
// delete marker and no trace in the call log, as if the server had silently
// lost it. It is the test-side simulation of the bug this whole tool exists
// to catch, and is deliberately not reachable over HTTP: a test asks for it
// directly rather than by issuing a DELETE, which would be a legitimate,
// recorded operation instead of a loss. It reports whether the key existed.
func (s *Server) DropObject(bucketName, key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.buckets[bucketName]
	if !ok {
		return false
	}
	if _, ok := b.objects[key]; !ok {
		return false
	}
	delete(b.objects, key)
	return true
}

// nextVersionID returns a new, process-unique version ID. IDs are a fixed
// 16-hex-digit, zero-padded, monotonically increasing counter, which is
// deliberate: it makes a plain string comparison between two version IDs
// agree with their creation order, so handleListObjectVersions's
// pagination (and TestGetVersionReturnsThatVersion's ordering assumption)
// can sort and compare version IDs as plain strings instead of needing a
// separate sequence number alongside each one.
func (s *Server) nextVersionID() string {
	n := s.versionCounter.Add(1)
	return fmt.Sprintf("FAKEVER%016X", n)
}

// putObject stores data/etag as a new current version of key within b: if
// b.versioningEnabled, it is appended to key's history (preserving every
// earlier version); otherwise it replaces key's entire history with this
// one entry, so a non-versioned bucket's storage shape never diverges from
// "one object per key" — the model every pre-Task-10 test exercises.
// versionID should be "" when b.versioningEnabled is false and a fresh
// Server.nextVersionID() otherwise; callers (handlePut,
// handleCompleteMultipartUpload) decide that outside this function so
// they can also report it to the client (e.g. an x-amz-version-id
// header) using the same value. Must be called with s.mu held.
func putObject(b *bucket, key string, data []byte, etag, versionID string) {
	kv, ok := b.objects[key]
	if !ok {
		kv = &keyVersions{}
		b.objects[key] = kv
	}
	nv := objectVersion{versionID: versionID, data: data, etag: etag}
	if b.versioningEnabled {
		kv.versions = append(kv.versions, nv)
	} else {
		kv.versions = []objectVersion{nv}
	}
}

// addDeleteMarker appends a delete marker as the new current/latest entry
// for key, creating key's history if it doesn't exist yet — real S3
// allows DELETEing a key that was never written, on a versioned bucket,
// and still records a delete marker for it. Must be called with s.mu
// held.
func addDeleteMarker(b *bucket, key, versionID string) {
	kv, ok := b.objects[key]
	if !ok {
		kv = &keyVersions{}
		b.objects[key] = kv
	}
	kv.versions = append(kv.versions, objectVersion{versionID: versionID, isDeleteMarker: true})
}

// removeVersion permanently deletes exactly the entry in key's history
// whose versionID matches, whether it is a real version or a delete
// marker — never creating a new delete marker of its own. This is real
// S3's DeleteObject/DeleteObjects-with-VersionId semantics (a genuine
// purge of one specific version), used by PurgeVersions, as distinct from
// addDeleteMarker (a version-less Delete on a versioned bucket, which
// marks rather than erases). If key's history becomes empty as a result,
// the key is removed from b.objects entirely, so a fully-purged key
// doesn't linger as an empty, allocated-but-pointless history. Must be
// called with s.mu held.
func removeVersion(b *bucket, key, versionID string) {
	kv, ok := b.objects[key]
	if !ok {
		return
	}
	kept := kv.versions[:0]
	for _, v := range kv.versions {
		if v.versionID != versionID {
			kept = append(kept, v)
		}
	}
	kv.versions = kept
	if len(kv.versions) == 0 {
		delete(b.objects, key)
	}
}

// InjectFault makes f apply to every request addressed at exactly
// (bucketName, key), taking precedence over any global fault. Replaces
// any fault previously injected for the same (bucketName, key).
func (s *Server) InjectFault(bucketName, key string, f Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := f
	s.keyFaults[faultMapKey(bucketName, key)] = &cp
}

// InjectGlobalFault makes f apply to every request that has no more
// specific per-key fault. Replaces any global fault previously injected.
func (s *Server) InjectGlobalFault(f Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := f
	s.globalFault = &cp
}

// ClearFault removes any per-key fault injected for (bucketName, key). It
// does not affect a global fault.
func (s *Server) ClearFault(bucketName, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.keyFaults, faultMapKey(bucketName, key))
}

// ClearGlobalFault removes the global fault, if any.
func (s *Server) ClearGlobalFault() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.globalFault = nil
}

// ClearFaults removes every per-key and global fault.
func (s *Server) ClearFaults() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keyFaults = make(map[string]*Fault)
	s.globalFault = nil
}

// Calls returns a snapshot of every request recorded so far, in the order
// received. The returned slice is a copy, safe to retain and mutate.
func (s *Server) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Call, len(s.calls))
	copy(out, s.calls)
	return out
}

// CallCount returns how many recorded calls have the given Op (one of the
// Op* constants, or a later task's own operation name once it extends
// classifyOp).
func (s *Server) CallCount(op string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if c.Op == op {
			n++
		}
	}
	return n
}

// ResetCalls clears the call log without touching stored objects or
// faults, so a test can set up state, reset the log, then assert only on
// what happened next.
func (s *Server) ResetCalls() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = nil
}

func faultMapKey(bucketName, key string) string {
	return bucketName + "\x00" + key
}

func (s *Server) nextRequestID() string {
	n := s.reqCounter.Add(1)
	return fmt.Sprintf("FAKE%016X", n)
}

// takeFault atomically matches and, if it has a finite Remaining,
// decrements/evicts the Fault for (bucketName, key) — a per-key fault if
// one is registered, else the global fault, else the zero Fault (which
// every call site below treats as a guaranteed no-op).
//
// Matching and decrementing happen under the same lock acquisition
// specifically so that two concurrent requests racing against a
// Remaining: 1 fault cannot both observe it before either decrements it:
// with match and decrement as separate locked steps, both could see
// Remaining == 1 and both apply the fault, over-firing a Fault a test
// expected to apply exactly once. Task 13 drives this fake from many
// concurrent worker goroutines, so that race is not theoretical.
func (s *Server) takeFault(bucketName, key string) Fault {
	s.mu.Lock()
	defer s.mu.Unlock()

	mk := faultMapKey(bucketName, key)
	if f, ok := s.keyFaults[mk]; ok {
		if f.Skip > 0 {
			f.Skip--
			return Fault{}
		}
		cp := *f
		if f.Remaining > 0 {
			f.Remaining--
			if f.Remaining == 0 {
				delete(s.keyFaults, mk)
			}
		}
		return cp
	}
	if s.globalFault != nil {
		if s.globalFault.Skip > 0 {
			s.globalFault.Skip--
			return Fault{}
		}
		cp := *s.globalFault
		if s.globalFault.Remaining > 0 {
			s.globalFault.Remaining--
			if s.globalFault.Remaining == 0 {
				s.globalFault = nil
			}
		}
		return cp
	}
	return Fault{}
}

// takeKeyFault matches and, if it has a finite Remaining,
// decrements/evicts the per-key Fault registered for exactly
// (bucketName, key) — never falling back to the global fault. It exists
// so DeleteObjects can simulate one specific object, among many in an
// otherwise-successful batch, failing inside the response body: the
// whole-request fault check in serveHTTP already ran once for this
// request (against key "", since a DeleteObjects POST addresses the
// bucket root), so handleDeleteObjects uses this instead of takeFault to
// avoid re-consuming that same global fault once per object in the
// batch.
func (s *Server) takeKeyFault(bucketName, key string) (Fault, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mk := faultMapKey(bucketName, key)
	f, ok := s.keyFaults[mk]
	if !ok {
		return Fault{}, false
	}
	cp := *f
	if f.Remaining > 0 {
		f.Remaining--
		if f.Remaining == 0 {
			delete(s.keyFaults, mk)
		}
	}
	return cp, true
}

// classifyOp maps an inbound request to an operation name. It knew only
// about the single-object operations pkg/objstore implemented as of Task
// 7; Task 8 added the two bucket-level operations below. Extend this
// switch, not a parallel one, when a later task adds an operation (GET
// with query.Has("versions") -> "ListObjectVersions" for Task 10, and so
// on) — that keeps every consumer's classification in one place instead
// of each test guessing at request shapes independently.
func classifyOp(method string, hasKey bool, query url.Values) string {
	switch {
	// The multipart cases must be checked before the plain PUT/POST/DELETE
	// cases below: a multipart request always also hasKey (it addresses a
	// specific object), so e.g. a PUT carrying ?uploadId=... would
	// otherwise be misclassified as a plain PutObject.
	case method == http.MethodPost && hasKey && query.Has("uploads"):
		return OpCreateMultipartUpload
	case method == http.MethodPut && hasKey && query.Has("uploadId"):
		return OpUploadPart
	case method == http.MethodPost && hasKey && query.Has("uploadId"):
		return OpCompleteMultipartUpload
	case method == http.MethodDelete && hasKey && query.Has("uploadId"):
		return OpAbortMultipartUpload
	case method == http.MethodGet && !hasKey && query.Has("uploads"):
		return OpListMultipartUploads
	case method == http.MethodPut && hasKey:
		return OpPutObject
	case method == http.MethodGet && hasKey:
		return OpGetObject
	case method == http.MethodHead && hasKey:
		return OpHeadObject
	case method == http.MethodDelete && hasKey:
		return OpDeleteObject
	case method == http.MethodGet && !hasKey && query.Get("list-type") == "2":
		return OpListObjectsV2
	case method == http.MethodPost && query.Has("delete"):
		return OpDeleteObjects
	case method == http.MethodPut && !hasKey && query.Has("versioning"):
		return OpPutBucketVersioning
	case method == http.MethodGet && !hasKey && query.Has("versioning"):
		return OpGetBucketVersioning
	case method == http.MethodGet && !hasKey && query.Has("versions"):
		return OpListObjectVersions
	default:
		return OpUnknown
	}
}

// splitPath splits a path-style request path ("/bucket/key/with/slashes")
// into its bucket and key. A request against the bucket root ("/bucket")
// yields an empty key.
func splitPath(p string) (bucketName, key string) {
	p = strings.TrimPrefix(p, "/")
	idx := strings.Index(p, "/")
	if idx < 0 {
		return p, ""
	}
	return p[:idx], p[idx+1:]
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	reqID := s.nextRequestID()
	w.Header().Set("x-amz-request-id", reqID)

	bucketName, key := splitPath(r.URL.Path)
	hasKey := key != ""
	op := classifyOp(r.Method, hasKey, r.URL.Query())

	fault := s.takeFault(bucketName, key)
	if fault.Delay > 0 {
		time.Sleep(fault.Delay)
	}

	var status int
	switch {
	case fault.StatusCode != 0:
		writeS3Error(w, fault.StatusCode, fault.code(), fault.message(), key, reqID)
		status = fault.StatusCode
	case op == OpPutObject:
		status = s.handlePut(w, r, bucketName, key, reqID)
	case op == OpGetObject:
		status = s.handleGet(w, r, bucketName, key, reqID, fault)
	case op == OpHeadObject:
		status = s.handleHead(w, r, bucketName, key)
	case op == OpDeleteObject:
		status = s.handleDelete(w, r, bucketName, key)
	case op == OpListObjectsV2:
		status = s.handleListObjectsV2(w, r, bucketName, reqID)
	case op == OpDeleteObjects:
		status = s.handleDeleteObjects(w, r, bucketName, reqID)
	case op == OpCreateMultipartUpload:
		status = s.handleCreateMultipartUpload(w, bucketName, key, reqID)
	case op == OpUploadPart:
		status = s.handleUploadPart(w, r, bucketName, key, reqID)
	case op == OpCompleteMultipartUpload:
		status = s.handleCompleteMultipartUpload(w, r, bucketName, key, reqID, fault)
	case op == OpAbortMultipartUpload:
		status = s.handleAbortMultipartUpload(w, r, bucketName, key, reqID)
	case op == OpListMultipartUploads:
		status = s.handleListMultipartUploads(w, r, bucketName, reqID)
	case op == OpPutBucketVersioning:
		status = s.handlePutBucketVersioning(w, r, bucketName, reqID)
	case op == OpGetBucketVersioning:
		status = s.handleGetBucketVersioning(w, bucketName, reqID)
	case op == OpListObjectVersions:
		status = s.handleListObjectVersions(w, r, bucketName, reqID)
	default:
		status = http.StatusNotImplemented
		w.WriteHeader(status)
	}

	s.mu.Lock()
	s.calls = append(s.calls, Call{
		Op:         op,
		Method:     r.Method,
		Bucket:     bucketName,
		Key:        key,
		Query:      r.URL.Query(),
		StatusCode: status,
		RequestID:  reqID,
		Time:       time.Now(),
	})
	s.mu.Unlock()
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, bucketName, key, reqID string) int {
	s.mu.Lock()
	b, ok := s.buckets[bucketName]
	s.mu.Unlock()
	if !ok {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", key, reqID)
		return http.StatusNotFound
	}

	// A real S3 implementation streams the request body straight to
	// storage; this fake buffers it because its storage *is* an in-memory
	// buffer and every object this test suite pushes through it is sized
	// for a test run, never a production-sized upload. The io.Reader-in,
	// io.ReadCloser-out streaming contract this fake exists to validate
	// lives in pkg/objstore's Ops, not here.
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), key, reqID)
		return http.StatusInternalServerError
	}

	sum := md5.Sum(data) //nolint:gosec // synthesizing a plausible S3 ETag, not a security control
	etag := `"` + hex.EncodeToString(sum[:]) + `"`

	s.mu.Lock()
	var versionID string
	if b.versioningEnabled {
		versionID = s.nextVersionID()
	}
	putObject(b, key, data, etag, versionID)
	s.mu.Unlock()

	w.Header().Set("ETag", etag)
	if versionID != "" {
		w.Header().Set("x-amz-version-id", versionID)
	}
	w.WriteHeader(http.StatusOK)
	return http.StatusOK
}

// lookupVersion resolves a GetObject-shaped lookup against
// (bucketName, key), optionally pinned to a specific versionID: an empty
// versionID means "the key's current/latest entry," matching plain
// GetObject. found reports whether a matching entry exists at all;
// isMarker (only meaningful when found is true) reports whether what was
// found is a delete marker rather than a real version, so handleGet can
// answer with the right S3 error code for each of the three distinct
// outcomes real S3 distinguishes (object body, 404-this-key-is-deleted,
// 405-you-explicitly-asked-for-a-delete-marker).
func (s *Server) lookupVersion(bucketName, key, versionID string) (v objectVersion, found, isMarker bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	b, ok := s.buckets[bucketName]
	if !ok {
		return objectVersion{}, false, false
	}
	kv, ok := b.objects[key]
	if !ok {
		return objectVersion{}, false, false
	}
	if versionID == "" {
		latest := kv.latest()
		if latest == nil {
			return objectVersion{}, false, false
		}
		return *latest, true, latest.isDeleteMarker
	}
	for _, entry := range kv.versions {
		if entry.versionID == versionID {
			return entry, true, entry.isDeleteMarker
		}
	}
	return objectVersion{}, false, false
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, bucketName, key, reqID string, fault Fault) int {
	versionID := r.URL.Query().Get("versionId")
	v, found, isMarker := s.lookupVersion(bucketName, key, versionID)
	if !found {
		code := "NoSuchKey"
		if versionID != "" {
			code = "NoSuchVersion"
		}
		writeS3Error(w, http.StatusNotFound, code, "The specified key does not exist.", key, reqID)
		return http.StatusNotFound
	}
	if isMarker {
		// Real S3: a GetObject that resolves to a delete marker — whether
		// reached as the latest version of a plain GetObject, or addressed
		// directly by its own version ID — never returns a body. Reached via
		// a plain (no versionId) GetObject, that is reported as a 404 (the
		// key "looks deleted"); addressed explicitly by its own version ID,
		// it is instead a 405 (the key isn't gone, the caller just asked to
		// GET something that, by definition, has no content).
		w.Header().Set("x-amz-delete-marker", "true")
		if v.versionID != "" {
			w.Header().Set("x-amz-version-id", v.versionID)
		}
		if versionID == "" {
			writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", key, reqID)
			return http.StatusNotFound
		}
		writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key, reqID)
		return http.StatusMethodNotAllowed
	}

	data := v.data
	status := http.StatusOK
	start, end := 0, len(data)-1 // inclusive, like the HTTP Range header

	if rangeHeader := r.Header.Get("Range"); rangeHeader != "" {
		var rangeOK bool
		start, end, rangeOK = parseByteRange(rangeHeader, len(data))
		if !rangeOK {
			writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable", key, reqID)
			return http.StatusRequestedRangeNotSatisfiable
		}
		status = http.StatusPartialContent
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	}

	slice := data[start : end+1]
	w.Header().Set("ETag", v.etag)
	if v.versionID != "" {
		w.Header().Set("x-amz-version-id", v.versionID)
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.Itoa(len(slice)))

	// TruncateBytes simulates a connection that dies mid-transfer: the
	// advertised Content-Length (set above) stays the full slice length,
	// but the handler returns after writing fewer bytes than that, so the
	// client observes a short/unexpected-EOF read.
	n := len(slice)
	if fault.TruncateBytes > 0 && fault.TruncateBytes < int64(n) {
		n = int(fault.TruncateBytes)
	}

	w.WriteHeader(status)
	_, _ = w.Write(slice[:n])
	return status
}

func (s *Server) handleHead(w http.ResponseWriter, _ *http.Request, bucketName, key string) int {
	obj, ok := s.Object(bucketName, key)
	if !ok {
		// Real S3 (and NooBaa) answer a HeadObject miss with a 404 and no
		// body — a HEAD response is defined to never carry one — so there
		// is no XML error to write here, unlike every other miss in this
		// file.
		w.WriteHeader(http.StatusNotFound)
		return http.StatusNotFound
	}
	w.Header().Set("ETag", obj.ETag)
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.Data)))
	w.Header().Set("Accept-Ranges", "bytes")
	w.WriteHeader(http.StatusOK)
	return http.StatusOK
}

// handleDelete implements DeleteObject. DeleteObject is idempotent in real
// S3: deleting an already-absent key (or a key in an absent bucket) still
// answers 204, never a 404 — true regardless of versioning or which of the
// three delete behaviors below applies.
//
// Three distinct behaviors, matching real S3 exactly:
//   - An explicit ?versionId=X query parameter means "permanently delete
//     this one version" (real or delete marker) — never creates a new
//     delete marker, regardless of the bucket's versioning state. This is
//     what PurgeVersions relies on.
//   - No versionId, bucket versioning enabled: the key is not erased — a
//     new delete marker is appended as the key's current/latest version
//     (see addDeleteMarker). This is the central behavior Task 10 exists
//     to make testable: a plain List now omits the key, but ListVersions
//     still shows everything.
//   - No versionId, bucket versioning not enabled: the key's entire
//     history is erased outright (the pre-Task-10 behavior, preserved
//     exactly for every bucket that never turns versioning on).
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, bucketName, key string) int {
	versionID := r.URL.Query().Get("versionId")
	s.mu.Lock()
	if b, ok := s.buckets[bucketName]; ok {
		switch {
		case versionID != "":
			removeVersion(b, key, versionID)
		case b.versioningEnabled:
			addDeleteMarker(b, key, s.nextVersionID())
		default:
			delete(b.objects, key)
		}
	}
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent
}

// listObjectXML and commonPrefixXML are the XML shapes of one <Contents>
// and one <CommonPrefixes> element in a ListObjectsV2 response.
type listObjectXML struct {
	Key  string `xml:"Key"`
	Size int64  `xml:"Size"`
	ETag string `xml:"ETag"`
}

type commonPrefixXML struct {
	Prefix string `xml:"Prefix"`
}

// listBucketResultXML is the XML body of a ListObjectsV2 response. Field
// names match the real S3 ListBucketResult element names the AWS SDK's
// deserializer matches case-insensitively by local name; the root
// element's own name is never checked by the SDK (it only fetches
// whatever the first element is), but ListBucketResult is what real S3
// sends, so this fake sends the same thing.
type listBucketResultXML struct {
	XMLName               xml.Name          `xml:"ListBucketResult"`
	Name                  string            `xml:"Name"`
	Prefix                string            `xml:"Prefix"`
	Delimiter             string            `xml:"Delimiter,omitempty"`
	MaxKeys               int               `xml:"MaxKeys"`
	KeyCount              int               `xml:"KeyCount"`
	IsTruncated           bool              `xml:"IsTruncated"`
	NextContinuationToken string            `xml:"NextContinuationToken,omitempty"`
	Contents              []listObjectXML   `xml:"Contents"`
	CommonPrefixes        []commonPrefixXML `xml:"CommonPrefixes"`
}

// handleListObjectsV2 implements GET ?list-type=2 against the bucket
// root: it filters the bucket's keys by prefix, groups them by delimiter
// into CommonPrefixes exactly like real S3 (a key that contains delimiter
// after prefix collapses into one CommonPrefixes entry instead of
// appearing in Contents), and paginates the combined, lexicographically
// ordered result at maxKeys items per page — a CommonPrefixes entry and a
// Contents entry each count as one item toward that limit, matching real
// S3's accounting.
func (s *Server) handleListObjectsV2(w http.ResponseWriter, r *http.Request, bucketName, reqID string) int {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	delimiter := q.Get("delimiter")
	continuationToken := q.Get("continuation-token")
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxKeys = n
		}
	}

	// Snapshot each key's size and ETag under the lock, rather than
	// retaining a reference to b.objects itself: b.objects is mutated by
	// concurrent Put/Delete calls under the same lock, so reading it again
	// below without holding s.mu (as this handler otherwise would, while
	// it paginates and builds the response) would be a genuine data race
	// once this fake is driven by many concurrent worker goroutines
	// (Task 13), not merely a theoretical one.
	s.mu.Lock()
	b, ok := s.buckets[bucketName]
	var allKeys []string
	sizes := make(map[string]int64)
	etags := make(map[string]string)
	if ok {
		allKeys = make([]string, 0, len(b.objects))
		for k, kv := range b.objects {
			v := kv.latest()
			if v == nil || v.isDeleteMarker {
				// A plain ListObjectsV2 must omit a key whose current
				// version is a delete marker — it "looks deleted," exactly
				// like a plain GetObject against the same key (see
				// handleGet) — even though ListVersions would still show
				// both it and the marker.
				continue
			}
			allKeys = append(allKeys, k)
			sizes[k] = int64(len(v.data))
			etags[k] = v.etag
		}
	}
	s.mu.Unlock()

	if !ok {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", "", reqID)
		return http.StatusNotFound
	}
	sort.Strings(allKeys)

	matched := allKeys[:0:0]
	for _, k := range allKeys {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		matched = append(matched, k)
	}

	startIdx := 0
	if continuationToken != "" {
		startIdx = sort.SearchStrings(matched, continuationToken)
		if startIdx < len(matched) && matched[startIdx] == continuationToken {
			startIdx++
		}
	}

	var contents []listObjectXML
	var commonPrefixes []commonPrefixXML
	seenPrefix := make(map[string]bool)
	i := startIdx
	for i < len(matched) && len(contents)+len(commonPrefixes) < maxKeys {
		k := matched[i]
		if delimiter != "" {
			rest := strings.TrimPrefix(k, prefix)
			if idx := strings.Index(rest, delimiter); idx >= 0 {
				cp := prefix + rest[:idx+len(delimiter)]
				if !seenPrefix[cp] {
					seenPrefix[cp] = true
					commonPrefixes = append(commonPrefixes, commonPrefixXML{Prefix: cp})
				}
				i++
				continue
			}
		}
		contents = append(contents, listObjectXML{Key: k, Size: sizes[k], ETag: etags[k]})
		i++
	}

	// A CommonPrefixes entry represents every key that shares it, however
	// many there are — real S3 counts the whole group as exactly one item
	// against maxKeys. If the loop above stopped (hit maxKeys) right after
	// adding a group's first representative key, matched[i] may still hold
	// further members of that same group: because matched is sorted and a
	// group's members are therefore always contiguous, the only group that
	// can possibly still have unconsumed members at this point is the last
	// one just added to commonPrefixes (any earlier group's range is
	// already fully behind i). Consuming those remaining members here,
	// without counting them against maxKeys again (they're already
	// represented by the one entry already appended), keeps the
	// continuation token past the whole group — otherwise the next page
	// would re-derive and re-emit the same CommonPrefixes entry for the
	// group's leftover keys, duplicating it across pages.
	if i < len(matched) && len(commonPrefixes) > 0 {
		lastCP := commonPrefixes[len(commonPrefixes)-1].Prefix
		for i < len(matched) {
			rest := strings.TrimPrefix(matched[i], prefix)
			idx := strings.Index(rest, delimiter)
			if idx < 0 || prefix+rest[:idx+len(delimiter)] != lastCP {
				break
			}
			i++
		}
	}

	isTruncated := i < len(matched)
	var nextToken string
	if isTruncated {
		nextToken = matched[i-1]
	}

	body, err := xml.Marshal(listBucketResultXML{
		Name:                  bucketName,
		Prefix:                prefix,
		Delimiter:             delimiter,
		MaxKeys:               maxKeys,
		KeyCount:              len(contents) + len(commonPrefixes),
		IsTruncated:           isTruncated,
		NextContinuationToken: nextToken,
		Contents:              contents,
		CommonPrefixes:        commonPrefixes,
	})
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), "", reqID)
		return http.StatusInternalServerError
	}

	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return http.StatusOK
}

// deleteObjectsRequestXML is the XML shape of a DeleteObjects request
// body: <Delete><Object><Key>...</Key></Object>...<Quiet>...</Quiet></Delete>.
type deleteObjectsRequestXML struct {
	XMLName xml.Name `xml:"Delete"`
	Objects []struct {
		Key string `xml:"Key"`
		// VersionId, when present, requests a permanent, version-specific
		// delete of exactly this version (or delete marker) — see
		// removeVersion — the same semantics an explicit ?versionId=X
		// query parameter gives handleDelete's single-object DeleteObject.
		// PurgeVersions is what drives this: it is this fake's only
		// DeleteObjects caller that ever sets it.
		VersionId string `xml:"VersionId"` //nolint:stylecheck,revive // matches the real S3/SDK XML element name verbatim
	} `xml:"Object"`
	Quiet bool `xml:"Quiet"`
}

type deletedObjectXML struct {
	Key string `xml:"Key"`
}

type deleteErrorXML struct {
	Key     string `xml:"Key"`
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

// deleteResultXML is the XML body of a DeleteObjects response: a 200
// response whose Deleted/Error elements carry the real, per-key outcome
// — the entire reason this fake exists to model DeleteObjects at all
// rather than reusing handleDelete's logic.
type deleteResultXML struct {
	XMLName xml.Name           `xml:"DeleteResult"`
	Deleted []deletedObjectXML `xml:"Deleted,omitempty"`
	Errors  []deleteErrorXML   `xml:"Error,omitempty"`
}

// handleDeleteObjects implements POST ?delete against the bucket root: it
// deletes every requested key except one with a per-key Fault registered
// via InjectFault (see takeKeyFault), which instead becomes an entry in
// the response's Errors list — simulating NooBaa/S3's real behavior of
// reporting a per-object failure inside an HTTP 200, which is exactly
// what a caller that only checks the status code would miss.
func (s *Server) handleDeleteObjects(w http.ResponseWriter, r *http.Request, bucketName, reqID string) int {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), "", reqID)
		return http.StatusInternalServerError
	}

	var req deleteObjectsRequestXML
	if err := xml.Unmarshal(data, &req); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error(), "", reqID)
		return http.StatusBadRequest
	}

	var result deleteResultXML
	s.mu.Lock()
	b, ok := s.buckets[bucketName]
	s.mu.Unlock()

	for _, o := range req.Objects {
		key := o.Key
		if f, faulted := s.takeKeyFault(bucketName, key); faulted && f.StatusCode != 0 {
			result.Errors = append(result.Errors, deleteErrorXML{Key: key, Code: f.code(), Message: f.message()})
			continue
		}
		if ok {
			s.mu.Lock()
			switch {
			case o.VersionId != "":
				removeVersion(b, key, o.VersionId)
			case b.versioningEnabled:
				addDeleteMarker(b, key, s.nextVersionID())
			default:
				delete(b.objects, key)
			}
			s.mu.Unlock()
		}
		result.Deleted = append(result.Deleted, deletedObjectXML{Key: key})
	}

	body, err := xml.Marshal(result)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), "", reqID)
		return http.StatusInternalServerError
	}

	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return http.StatusOK
}

// initiateMultipartUploadResultXML is the XML body of a
// CreateMultipartUpload response: real S3 names the root element
// InitiateMultipartUploadResult (the operation itself is named
// CreateMultipartUpload, but its response keeps the older
// "Initiate..." name) — matched purely by habit of mirroring real S3,
// since, as with listBucketResultXML above, the SDK's XML deserializer
// never actually checks the root element's name.
type initiateMultipartUploadResultXML struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadId string   `xml:"UploadId"` //nolint:stylecheck,revive // matches the real S3/SDK XML element name verbatim
}

// handleCreateMultipartUpload implements POST ?uploads against an object
// key: it allocates a new upload ID and records empty server-side state
// for it, keyed by (bucket, key) so a later UploadPart/Complete/Abort
// naming the right uploadId but the wrong bucket or key is rejected, same
// as real S3.
func (s *Server) handleCreateMultipartUpload(w http.ResponseWriter, bucketName, key, reqID string) int {
	s.mu.Lock()
	_, ok := s.buckets[bucketName]
	if !ok {
		s.mu.Unlock()
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", key, reqID)
		return http.StatusNotFound
	}
	uploadID := fmt.Sprintf("FAKE-UPLOAD-%016X", s.uploadCounter.Add(1))
	s.uploads[uploadID] = &multipartUpload{bucket: bucketName, key: key, parts: make(map[int32][]byte)}
	s.mu.Unlock()

	body, err := xml.Marshal(initiateMultipartUploadResultXML{Bucket: bucketName, Key: key, UploadId: uploadID})
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), key, reqID)
		return http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return http.StatusOK
}

// lookupUpload returns the multipart upload registered under uploadID,
// only if it also matches (bucketName, key) — never falling back to
// matching uploadID alone, exactly as real S3 scopes an uploadId to the
// object it was created against. Must be called with s.mu held.
func (s *Server) lookupUpload(bucketName, key, uploadID string) (*multipartUpload, bool) {
	up, ok := s.uploads[uploadID]
	if !ok || up.bucket != bucketName || up.key != key {
		return nil, false
	}
	return up, true
}

// handleUploadPart implements PUT ?partNumber=N&uploadId=... against an
// object key: it buffers this one part's body (this fake's storage is an
// in-memory buffer regardless of operation, same caveat as handlePut) and
// returns an ETag computed the same way a real S3's per-part ETag is: the
// plain MD5 of that part's bytes alone, never the whole-object multipart
// digest, which is only ever computed once, in
// handleCompleteMultipartUpload.
func (s *Server) handleUploadPart(w http.ResponseWriter, r *http.Request, bucketName, key, reqID string) int {
	q := r.URL.Query()
	uploadID := q.Get("uploadId")
	partNumber, err := strconv.Atoi(q.Get("partNumber"))
	if err != nil || partNumber < 1 {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "partNumber must be a positive integer", key, reqID)
		return http.StatusBadRequest
	}

	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), key, reqID)
		return http.StatusInternalServerError
	}

	s.mu.Lock()
	up, ok := s.lookupUpload(bucketName, key, uploadID)
	if !ok {
		s.mu.Unlock()
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist", key, reqID)
		return http.StatusNotFound
	}
	up.parts[int32(partNumber)] = data
	s.mu.Unlock()

	sum := md5.Sum(data) //nolint:gosec // synthesizing a plausible S3 per-part ETag, not a security control
	etag := `"` + hex.EncodeToString(sum[:]) + `"`
	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
	return http.StatusOK
}

// completeMultipartUploadRequestXML is the XML shape of a
// CompleteMultipartUpload request body: an ordered list of the parts the
// caller wants assembled, identified by PartNumber. Real S3 also validates
// the caller-echoed per-part ETag against what it recorded at UploadPart
// time; this fake does not need that cross-check to prove PutMultipart's
// own behavior, so it is intentionally not parsed here.
type completeMultipartUploadRequestXML struct {
	XMLName xml.Name `xml:"CompleteMultipartUpload"`
	Parts   []struct {
		PartNumber int32 `xml:"PartNumber"`
	} `xml:"Part"`
}

// completeMultipartUploadResultXML is the XML body of a successful
// CompleteMultipartUpload response.
type completeMultipartUploadResultXML struct {
	XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
	Bucket  string   `xml:"Bucket"`
	Key     string   `xml:"Key"`
	ETag    string   `xml:"ETag"`
}

// multipartETag computes the real S3/NooBaa multipart ETag convention —
// md5(concat(md5(part_i)))-N, quoted like every other ETag this fake
// returns — from the ordered list of per-part MD5 sums. This is
// deliberately a small, self-contained duplicate of
// pkg/objstore.MultipartETag's algorithm rather than a call into that
// function: fakes3 is imported by pkg/objstore's tests, so the reverse
// import would be a cycle. Both implementations exist only to agree with
// each other — pkg/objstore/multipart_test.go's TestExpectedETagMatchesPut
// is what actually proves they do.
func multipartETag(partMD5s [][]byte) string {
	h := md5.New() //nolint:gosec // implementing the S3 multipart ETag convention, which is MD5-based by spec, not a security control
	for _, sum := range partMD5s {
		h.Write(sum)
	}
	return fmt.Sprintf(`"%s-%d"`, hex.EncodeToString(h.Sum(nil)), len(partMD5s))
}

// handleCompleteMultipartUpload implements POST ?uploadId=... against an
// object key: it assembles the final object by concatenating this
// upload's parts in the order the request body's <Part> list gives (not
// necessarily numeric order, though every real caller sends them in
// order), computes the object's final ETag using the real multipart
// convention (see multipartETag), stores the assembled object exactly as
// handlePut would, and discards the upload's in-progress state — after
// this call, the uploadId is gone, same as AbortMultipartUpload.
//
// fault.BadETag, when set, overrides the correctly-computed etag with that
// value for both the response and what gets persisted — see Fault's doc
// comment. Every other Fault field is irrelevant here (StatusCode, if set,
// never reaches this handler at all; serveHTTP short-circuits on it
// before dispatching).
func (s *Server) handleCompleteMultipartUpload(w http.ResponseWriter, r *http.Request, bucketName, key, reqID string, fault Fault) int {
	uploadID := r.URL.Query().Get("uploadId")

	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), key, reqID)
		return http.StatusInternalServerError
	}
	var req completeMultipartUploadRequestXML
	if err := xml.Unmarshal(data, &req); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error(), key, reqID)
		return http.StatusBadRequest
	}

	s.mu.Lock()
	up, ok := s.lookupUpload(bucketName, key, uploadID)
	if !ok {
		s.mu.Unlock()
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist", key, reqID)
		return http.StatusNotFound
	}

	var assembled []byte
	var partMD5s [][]byte
	for _, p := range req.Parts {
		partData, ok := up.parts[p.PartNumber]
		if !ok {
			s.mu.Unlock()
			writeS3Error(w, http.StatusBadRequest, "InvalidPart", fmt.Sprintf("part %d was never uploaded", p.PartNumber), key, reqID)
			return http.StatusBadRequest
		}
		assembled = append(assembled, partData...)
		sum := md5.Sum(partData) //nolint:gosec // part of the S3 multipart ETag convention, not a security control
		partMD5s = append(partMD5s, sum[:])
	}
	etag := multipartETag(partMD5s)
	if fault.BadETag != "" {
		etag = fault.BadETag
	}
	delete(s.uploads, uploadID)
	b := s.buckets[bucketName] // guaranteed present: lookupUpload only matched because the upload was created against an existing bucket, and this fake has no DeleteBucket operation that could have removed it since.
	var versionID string
	if b.versioningEnabled {
		versionID = s.nextVersionID()
	}
	putObject(b, key, assembled, etag, versionID)
	s.mu.Unlock()

	if versionID != "" {
		w.Header().Set("x-amz-version-id", versionID)
	}

	body, err := xml.Marshal(completeMultipartUploadResultXML{Bucket: bucketName, Key: key, ETag: etag})
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), key, reqID)
		return http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return http.StatusOK
}

// handleAbortMultipartUpload implements DELETE ?uploadId=... against an
// object key: it discards the upload's in-progress state. Unlike
// handleDelete (DeleteObject, idempotent by design in real S3), aborting
// an uploadId that does not exist (or was already aborted/completed) is a
// real error in real S3 — NoSuchUpload — so that is what this returns,
// rather than silently succeeding.
func (s *Server) handleAbortMultipartUpload(w http.ResponseWriter, r *http.Request, bucketName, key, reqID string) int {
	uploadID := r.URL.Query().Get("uploadId")

	s.mu.Lock()
	_, ok := s.lookupUpload(bucketName, key, uploadID)
	if !ok {
		s.mu.Unlock()
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist", key, reqID)
		return http.StatusNotFound
	}
	delete(s.uploads, uploadID)
	s.mu.Unlock()

	w.WriteHeader(http.StatusNoContent)
	return http.StatusNoContent
}

// listMultipartUploadEntryXML is the XML shape of one <Upload> element in
// a ListMultipartUploads response.
type listMultipartUploadEntryXML struct {
	Key      string `xml:"Key"`
	UploadId string `xml:"UploadId"` //nolint:stylecheck,revive // matches the real S3/SDK XML element name verbatim
}

// listMultipartUploadsResultXML is the XML body of a ListMultipartUploads
// response. This fake does not paginate multipart uploads (unlike
// ListObjectsV2): PutMultipart's own tests never create more uploads than
// fit in one unpaginated page, and ListMultipartUploads exists mainly for
// a cleanup/diagnostic pass, not a scale verification path, so IsTruncated
// is always false here.
type listMultipartUploadsResultXML struct {
	XMLName xml.Name                      `xml:"ListMultipartUploadsResult"`
	Bucket  string                        `xml:"Bucket"`
	Uploads []listMultipartUploadEntryXML `xml:"Upload"`
}

// handleListMultipartUploads implements GET ?uploads against the bucket
// root: it lists every in-progress upload whose bucket matches, sorted by
// key then upload ID (matching real S3's ordering) so a test asserting on
// order gets a stable result.
func (s *Server) handleListMultipartUploads(w http.ResponseWriter, _ *http.Request, bucketName, reqID string) int {
	s.mu.Lock()
	_, ok := s.buckets[bucketName]
	var entries []listMultipartUploadEntryXML
	if ok {
		for id, up := range s.uploads {
			if up.bucket == bucketName {
				entries = append(entries, listMultipartUploadEntryXML{Key: up.key, UploadId: id})
			}
		}
	}
	s.mu.Unlock()

	if !ok {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", "", reqID)
		return http.StatusNotFound
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Key != entries[j].Key {
			return entries[i].Key < entries[j].Key
		}
		return entries[i].UploadId < entries[j].UploadId
	})

	body, err := xml.Marshal(listMultipartUploadsResultXML{Bucket: bucketName, Uploads: entries})
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), "", reqID)
		return http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return http.StatusOK
}

// versioningConfigurationXML is the XML shape of both a PutBucketVersioning
// request body and a GetBucketVersioning response body: real S3 uses the
// same VersioningConfiguration element for both, with Status one of
// "Enabled" or "Suspended" — or the element present but with no Status
// child at all, which is what real S3 (and this fake) returns for a bucket
// that has never had versioning configured. Status is left as a plain
// string (not types.BucketVersioningStatus) since this is this fake's own
// wire format, independent of which SDK version happens to be vendored.
type versioningConfigurationXML struct {
	XMLName xml.Name `xml:"VersioningConfiguration"`
	Status  string   `xml:"Status,omitempty"`
}

// handlePutBucketVersioning implements PUT ?versioning against the bucket
// root: it sets the bucket's versioning state to exactly
// req.Status == "Enabled" — see bucket.versioningEnabled's doc comment for
// what this fake deliberately does not model about a "Suspended" request
// (Status anything other than "Enabled", including "Suspended").
func (s *Server) handlePutBucketVersioning(w http.ResponseWriter, r *http.Request, bucketName, reqID string) int {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), "", reqID)
		return http.StatusInternalServerError
	}
	var req versioningConfigurationXML
	if err := xml.Unmarshal(data, &req); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error(), "", reqID)
		return http.StatusBadRequest
	}

	s.mu.Lock()
	b, ok := s.buckets[bucketName]
	if !ok {
		s.mu.Unlock()
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", "", reqID)
		return http.StatusNotFound
	}
	b.versioningEnabled = req.Status == "Enabled"
	s.mu.Unlock()

	w.WriteHeader(http.StatusOK)
	return http.StatusOK
}

// handleGetBucketVersioning implements GET ?versioning against the bucket
// root: it reports the bucket's current versioning state, with an empty
// (absent) Status for a bucket that has never had PutBucketVersioning
// called against it, matching real S3's "never configured" response
// exactly (as opposed to "Suspended", which this fake never reports — see
// bucket.versioningEnabled's doc comment).
func (s *Server) handleGetBucketVersioning(w http.ResponseWriter, bucketName, reqID string) int {
	s.mu.Lock()
	b, ok := s.buckets[bucketName]
	var enabled bool
	if ok {
		enabled = b.versioningEnabled
	}
	s.mu.Unlock()

	if !ok {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", "", reqID)
		return http.StatusNotFound
	}

	var status string
	if enabled {
		status = "Enabled"
	}
	body, err := xml.Marshal(versioningConfigurationXML{Status: status})
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), "", reqID)
		return http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return http.StatusOK
}

// objectVersionEntryXML and deleteMarkerEntryXML are the XML shapes of one
// <Version> and one <DeleteMarker> element, respectively, in a
// ListObjectVersions response — real S3's two distinct element names for
// "a real stored version" and "a delete marker" sharing the same flat,
// per-key version timeline.
type objectVersionEntryXML struct {
	Key       string `xml:"Key"`
	VersionId string `xml:"VersionId"` //nolint:stylecheck,revive // matches the real S3/SDK XML element name verbatim
	IsLatest  bool   `xml:"IsLatest"`
	Size      int64  `xml:"Size"`
	ETag      string `xml:"ETag"`
}

type deleteMarkerEntryXML struct {
	Key       string `xml:"Key"`
	VersionId string `xml:"VersionId"` //nolint:stylecheck,revive // matches the real S3/SDK XML element name verbatim
	IsLatest  bool   `xml:"IsLatest"`
}

// listVersionsResultXML is the XML body of a ListObjectVersions response.
// Field names (including the two-cursor KeyMarker/VersionIdMarker pagination
// scheme, rather than ListObjectsV2's single ContinuationToken) match real
// S3's ListVersionsResult exactly, since the AWS SDK's
// ListObjectVersionsInput/Output marshal/unmarshal those specific field
// names — unlike listBucketResultXML's root element name, these field names
// are not cosmetic.
type listVersionsResultXML struct {
	XMLName             xml.Name                `xml:"ListVersionsResult"`
	Name                string                  `xml:"Name"`
	Prefix              string                  `xml:"Prefix"`
	KeyMarker           string                  `xml:"KeyMarker"`
	VersionIdMarker     string                  `xml:"VersionIdMarker"` //nolint:stylecheck,revive // matches the real S3/SDK XML element name verbatim
	NextKeyMarker       string                  `xml:"NextKeyMarker,omitempty"`
	NextVersionIdMarker string                  `xml:"NextVersionIdMarker,omitempty"` //nolint:stylecheck,revive // matches the real S3/SDK XML element name verbatim
	MaxKeys             int                     `xml:"MaxKeys"`
	IsTruncated         bool                    `xml:"IsTruncated"`
	Versions            []objectVersionEntryXML `xml:"Version"`
	DeleteMarkers       []deleteMarkerEntryXML  `xml:"DeleteMarker"`
}

// flatVersionEntry is one (key, version) pair in the fully-flattened,
// globally-ordered view handleListObjectVersions builds on every request:
// keys ascending lexicographically, and within a key, versions newest
// first (matching real S3's documented ListObjectVersions ordering, and
// what this package's ListVersions (versioning.go) in turn documents and
// TestGetVersionReturnsThatVersion relies on).
type flatVersionEntry struct {
	key            string
	versionID      string
	isDeleteMarker bool
	size           int64
	etag           string
	isLatest       bool
}

// handleListObjectVersions implements GET ?versions against the bucket
// root. It rebuilds the complete, globally-ordered flatVersionEntry view of
// every key's full history on every call (the same "re-derive the whole
// catalog under the lock, every page" approach handleListObjectsV2 already
// takes — see its own doc comment — not a new pattern), then paginates that
// view at maxKeys entries per page using the real S3 KeyMarker /
// VersionIdMarker two-field cursor.
//
// Because version IDs are generated by Server.nextVersionID as a
// zero-padded, monotonically increasing counter, plain string comparison
// between two version IDs agrees with their creation order: the startIdx
// scan below can resume pagination exactly past (keyMarker, versionIdMarker)
// using only string comparisons, with no separate sequence numbers to
// carry alongside each entry, and it degrades gracefully (resumes at the
// right logical position by order, rather than erroring or looping) even
// if the exact marker entry no longer exists by the time a later page is
// requested — e.g. purged out from under an in-progress ListVersions by a
// concurrent caller.
func (s *Server) handleListObjectVersions(w http.ResponseWriter, r *http.Request, bucketName, reqID string) int {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	keyMarker := q.Get("key-marker")
	versionIDMarker := q.Get("version-id-marker")
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxKeys = n
		}
	}

	// Snapshot every key's full version history under the lock (same
	// rationale as handleListObjectsV2's snapshot: b.objects is mutated by
	// concurrent Put/Delete/PurgeVersions calls under the same lock, so
	// reading it again below without the lock held would be a genuine
	// data race, not a theoretical one).
	s.mu.Lock()
	b, ok := s.buckets[bucketName]
	var keys []string
	snapshot := make(map[string][]objectVersion)
	if ok {
		keys = make([]string, 0, len(b.objects))
		for k, kv := range b.objects {
			keys = append(keys, k)
			cp := make([]objectVersion, len(kv.versions))
			copy(cp, kv.versions)
			snapshot[k] = cp
		}
	}
	s.mu.Unlock()

	if !ok {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", "", reqID)
		return http.StatusNotFound
	}
	sort.Strings(keys)

	var flat []flatVersionEntry
	for _, k := range keys {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		vs := snapshot[k]
		for i := len(vs) - 1; i >= 0; i-- { // newest first within a key
			v := vs[i]
			flat = append(flat, flatVersionEntry{
				key:            k,
				versionID:      v.versionID,
				isDeleteMarker: v.isDeleteMarker,
				size:           int64(len(v.data)),
				etag:           v.etag,
				isLatest:       i == len(vs)-1,
			})
		}
	}

	startIdx := 0
	if keyMarker != "" {
		for startIdx < len(flat) {
			e := flat[startIdx]
			// Resume strictly after (keyMarker, versionIDMarker): a later
			// key always qualifies; the same key only once its version ID
			// has sorted past the marker in the newest-first ordering
			// above (i.e. a smaller version ID, since IDs are zero-padded
			// and increasing with age... see this function's doc comment).
			if e.key > keyMarker || (e.key == keyMarker && e.versionID < versionIDMarker) {
				break
			}
			startIdx++
		}
	}

	end := startIdx + maxKeys
	if end > len(flat) {
		end = len(flat)
	}
	page := flat[startIdx:end]

	var versions []objectVersionEntryXML
	var markers []deleteMarkerEntryXML
	for _, e := range page {
		if e.isDeleteMarker {
			markers = append(markers, deleteMarkerEntryXML{Key: e.key, VersionId: e.versionID, IsLatest: e.isLatest})
		} else {
			versions = append(versions, objectVersionEntryXML{Key: e.key, VersionId: e.versionID, IsLatest: e.isLatest, Size: e.size, ETag: e.etag})
		}
	}

	isTruncated := end < len(flat)
	var nextKeyMarker, nextVersionIDMarker string
	if isTruncated {
		last := page[len(page)-1]
		nextKeyMarker = last.key
		nextVersionIDMarker = last.versionID
	}

	body, err := xml.Marshal(listVersionsResultXML{
		Name:                bucketName,
		Prefix:              prefix,
		KeyMarker:           keyMarker,
		VersionIdMarker:     versionIDMarker,
		NextKeyMarker:       nextKeyMarker,
		NextVersionIdMarker: nextVersionIDMarker,
		MaxKeys:             maxKeys,
		IsTruncated:         isTruncated,
		Versions:            versions,
		DeleteMarkers:       markers,
	})
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), "", reqID)
		return http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return http.StatusOK
}

// s3Error is the XML shape every modeled S3 error response body uses.
// Marshaled via encoding/xml (rather than hand-built with fmt.Sprintf) so
// a Message containing XML-special characters can never produce a
// malformed body.
type s3Error struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Key       string   `xml:"Key,omitempty"`
	RequestID string   `xml:"RequestId"`
	HostID    string   `xml:"HostId"`
}

func writeS3Error(w http.ResponseWriter, status int, code, message, key, reqID string) {
	body, err := xml.Marshal(s3Error{
		Code:      code,
		Message:   message,
		Key:       key,
		RequestID: reqID,
		HostID:    "fakes3",
	})
	if err != nil {
		// xml.Marshal on a struct built entirely from plain strings here
		// cannot fail; this is an unreachable last resort, not a path any
		// test is expected to take.
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// parseByteRange parses a single-range HTTP Range header value (e.g.
// "bytes=1000-1499", "bytes=1000-", "bytes=-500") against a resource of
// the given size, returning an inclusive [start, end] byte range. ok is
// false for anything this fake doesn't need to support (multiple ranges,
// malformed syntax, a range wholly outside the resource).
func parseByteRange(header string, size int) (start, end int, ok bool) {
	const prefix = "bytes="
	if !strings.HasPrefix(header, prefix) || size == 0 {
		return 0, 0, false
	}
	spec := strings.TrimPrefix(header, prefix)
	if strings.Contains(spec, ",") {
		return 0, 0, false // multiple ranges: unsupported by this fake
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}

	if parts[0] == "" {
		// Suffix range: "-N" means the last N bytes.
		n, err := strconv.Atoi(parts[1])
		if err != nil || n <= 0 {
			return 0, 0, false
		}
		if n > size {
			n = size
		}
		return size - n, size - 1, true
	}

	start, err := strconv.Atoi(parts[0])
	if err != nil || start < 0 || start >= size {
		return 0, 0, false
	}
	if parts[1] == "" {
		return start, size - 1, true
	}
	end, err = strconv.Atoi(parts[1])
	if err != nil || end < start {
		return 0, 0, false
	}
	if end >= size {
		end = size - 1
	}
	return start, end, true
}
