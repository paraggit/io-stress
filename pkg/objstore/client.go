package objstore

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// ErrMismatch is a verification failure. It is never retried.
var ErrMismatch = errors.New("verification mismatch")

// apiErr is a smithy.APIError used for probe results synthesized from a
// per-key DeleteObjects error (those are not SDK errors).
type apiErr struct {
	code   string
	msg    string
	status int
}

func (e *apiErr) Error() string                 { return e.msg }
func (e *apiErr) ErrorCode() string             { return e.code }
func (e *apiErr) ErrorMessage() string          { return e.msg }
func (e *apiErr) ErrorFault() smithy.ErrorFault { return smithy.FaultClient }
func (e *apiErr) HTTPStatusCode() int           { return e.status }

// Options builds a path-style S3 client. The control plane does not use this;
// only the in-cluster worker does.
type Options struct {
	Endpoint    string
	Region      string
	AccessKey   string
	SecretKey   string
	CAFile      string
	InsecureTLS bool
	MaxRetries  int
	OpTimeout   time.Duration
	Stats       *Stats
	// Events, when set, receives one NDJSON Event per attempt of every S3
	// call this client makes. Stats collapses a run into totals; the event
	// stream keeps the time axis needed to line failures up against an
	// external fault timeline. Nil disables the stream entirely.
	Events *Emitter
	// Inflight, when set, registers every upload attempt so a second upload
	// of a key that is already being written is reported on the event and
	// counted. It only observes; the upload is never delayed.
	Inflight *InflightTracker
}

// Client is a path-style S3 client with its own retry counter.
type Client struct {
	api        *s3.Client
	stats      *Stats
	events     *Emitter
	inflight   *InflightTracker
	maxRetries int
	opTimeout  time.Duration
}

var insecureOnce sync.Once

// NewClient builds a path-style client. Virtual-host addressing does not work
// against the in-cluster service DNS name.
func NewClient(ctx context.Context, opt Options) (*Client, error) {
	if opt.Endpoint == "" {
		return nil, fmt.Errorf("s3 endpoint is empty")
	}
	if opt.Region == "" {
		opt.Region = "us-east-1"
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if opt.InsecureTLS {
		tlsConfig.InsecureSkipVerify = true
		insecureOnce.Do(func() {
			log.Printf("WARNING: object TLS verification is disabled (--object-insecure-tls / insecure_tls). The worker is not authenticating the S3 endpoint.")
		})
	} else if opt.CAFile != "" {
		pem, err := os.ReadFile(opt.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read service CA %s: %w", opt.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("service CA %s contained no certificates", opt.CAFile)
		}
		tlsConfig.RootCAs = pool
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(opt.Region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(opt.AccessKey, opt.SecretKey, "")),
		config.WithHTTPClient(&http.Client{Transport: transport}),
		config.WithRetryer(func() aws.Retryer { return aws.NopRetryer{} }),
	)
	if err != nil {
		return nil, fmt.Errorf("s3 config: %w", err)
	}
	endpoint := opt.Endpoint
	api := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(endpoint)
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	if opt.Stats == nil {
		opt.Stats = NewStats()
	}
	return &Client{api: api, stats: opt.Stats, events: opt.Events, inflight: opt.Inflight, maxRetries: opt.MaxRetries, opTimeout: opt.OpTimeout}, nil
}

// Stats returns the counters this client records into.
func (c *Client) Stats() *Stats { return c.stats }

// Events returns the NDJSON event emitter, or nil when the stream is off.
func (c *Client) Events() *Emitter { return c.events }

// target is the object an attempt was made against. It is carried separately
// from the op name so an event can name the bucket and key that failed;
// correlating a fault window against "some PutObject failed" is not useful.
type target struct {
	bucket string
	key    string
}

func (c *Client) withRetry(ctx context.Context, op string, fn func(context.Context) error) error {
	return c.withRetryOn(ctx, op, target{}, fn)
}

func (c *Client) withRetryOn(ctx context.Context, op string, tgt target, fn func(context.Context) error) error {
	max := c.maxRetries
	if max < 0 {
		max = 0
	}
	var last error
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		callCtx, cancel := c.callContext(ctx)
		info := &attemptInfo{}
		callCtx = withAttempt(callCtx, info)
		var tok *InflightToken
		if isUpload(op) {
			tok = c.inflight.Begin(tgt.bucket, tgt.key)
		}
		start := time.Now()
		last = fn(callCtx)
		d := time.Since(start)
		cancel()
		inFlight, overlap := tok.End()
		c.stats.Observe(op, d)
		at := attemptEvent{start: start, iteration: iterationOf(ctx), requestID: info.requestID, inFlight: inFlight, overlap: overlap}
		if last == nil {
			c.emit(op, tgt, "ok", nil, d, attempt, at)
			return nil
		}
		if !retryable(last) || attempt >= max {
			c.stats.NoteError(apiCode(last), RequestID(last))
			c.stats.NoteOp(op, "error", apiCode(last))
			c.emit(op, tgt, "error", last, d, attempt, at)
			return last
		}
		c.stats.NoteRetry(apiCode(last), RequestID(last))
		c.stats.NoteOp(op, "retry", apiCode(last))
		c.emit(op, tgt, "retry", last, d, attempt, at)
		timer := time.NewTimer(backoff(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// attemptEvent is what the retry loop knows about one attempt beyond the
// outcome: when it began, which sustained pass it ran in, the request id of a
// success, and how many uploads of the same key it ran beside.
type attemptEvent struct {
	start     time.Time
	iteration int
	requestID string
	inFlight  int
	overlap   bool
}

// maxEventError bounds the error text on one event line.
const maxEventError = 300

// emit records one attempt on the event stream. A nil emitter is a no-op, so
// the control plane and every existing caller pay nothing for this.
func (c *Client) emit(op string, tgt target, status string, err error, d time.Duration, attempt int, at attemptEvent) {
	if c.events == nil {
		return
	}
	ev := Event{
		Start:     at.start,
		Bucket:    tgt.bucket,
		Key:       tgt.key,
		Op:        op,
		Status:    status,
		LatencyMs: float64(d) / float64(time.Millisecond),
		Attempt:   attempt,
		RequestID: at.requestID,
		Iteration: at.iteration,
		InFlight:  at.inFlight,
		Overlap:   at.overlap,
	}
	if err != nil {
		ev.Code = apiCode(err)
		ev.HTTP = httpStatus(err)
		ev.RequestID = RequestID(err)
		ev.Error = err.Error()
		if len(ev.Error) > maxEventError {
			ev.Error = ev.Error[:maxEventError]
		}
	}
	c.events.Emit(ev)
}

func (c *Client) callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.opTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.opTimeout)
}

func backoff(attempt int) time.Duration {
	d := 200 * time.Millisecond * time.Duration(1<<attempt)
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	jitter := time.Duration(rand.Int64N(int64(d/2) + 1))
	return d/2 + jitter
}

func retryable(err error) bool {
	if err == nil || errors.Is(err, ErrMismatch) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	switch apiCode(err) {
	case "SlowDown", "ServiceUnavailable", "InternalError", "RequestTimeout", "RequestTimeTooSkewed",
		"Throttling", "ThrottlingException", "ProvisionedThroughputExceededException":
		return true
	case "NotImplemented", "MethodNotAllowed", "NoSuchKey", "NoSuchBucket", "AccessDenied",
		"InvalidArgument", "BucketAlreadyExists", "BucketAlreadyOwnedByYou", "NoSpace", "QuotaExceeded":
		return false
	}
	switch httpStatus(err) {
	case 500, 502, 503, 504:
		return true
	default:
		return false
	}
}

// IsCapacity reports a full-cluster stop, not an error to tally per object.
func IsCapacity(err error) bool {
	switch apiCode(err) {
	case "NoSpace", "QuotaExceeded":
		return true
	default:
		return false
	}
}

// IsUnsupported reports a capability this NooBaa build does not implement.
func IsUnsupported(err error) bool {
	switch apiCode(err) {
	case "NotImplemented", "MethodNotAllowed", "AccessDenied":
		return true
	}
	switch httpStatus(err) {
	case 501, 405, 403:
		return true
	default:
		return false
	}
}

// IsCopyLimit reports an object size or request shape RGW rejects for CopyObject.
func IsCopyLimit(err error) bool {
	switch apiCode(err) {
	case "EntityTooLarge", "InvalidRequest":
		return true
	default:
		return false
	}
}

func apiCode(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() != "" {
		return api.ErrorCode()
	}
	if st := httpStatus(err); st != 0 {
		return fmt.Sprintf("HTTP%d", st)
	}
	return "Unknown"
}

func httpStatus(err error) int {
	var re interface{ HTTPStatusCode() int }
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

// RequestID returns the S3 request id carried on an SDK error, if any.
func RequestID(err error) string {
	var re interface{ ServiceRequestID() string }
	if errors.As(err, &re) {
		return re.ServiceRequestID()
	}
	var resp *smithyhttp.ResponseError
	if errors.As(err, &resp) && resp.Response != nil {
		return resp.Response.Header.Get("x-amz-request-id")
	}
	return ""
}

// Code returns the S3 error code for err.
func Code(err error) string { return apiCode(err) }

// StatusCode returns the HTTP status on err, or 0.
func StatusCode(err error) int { return httpStatus(err) }
