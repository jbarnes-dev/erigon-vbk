package vbkarchive

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/rpc"
)

type MethodCost struct {
	Calls         int64         `json:"calls"`
	ResponseBytes int64         `json:"response_bytes"`
	Elapsed       time.Duration `json:"elapsed_ns"`
}

type Measurement struct {
	First       uint64                 `json:"first"`
	Last        uint64                 `json:"last"`
	Incremental bool                   `json:"incremental"`
	Covered     uint64                 `json:"covered"`
	Complete    bool                   `json:"complete"`
	Elapsed     time.Duration          `json:"elapsed_ns"`
	Methods     map[string]*MethodCost `json:"methods"`
	Before      map[string]tableStats  `json:"before"`
	After       map[string]tableStats  `json:"after"`
}

// The backfill client issues one synchronous HTTP request at a time.
// Measure through body close, including reads, without buffering a second
// copy of potentially large trace responses.
type measuredTransport struct {
	next    http.RoundTripper
	methods map[string]*MethodCost
}

type measuredBody struct {
	io.ReadCloser
	cost  *MethodCost
	start time.Time
}

func (b *measuredBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.cost.ResponseBytes += int64(n)
	return n, err
}

func (b *measuredBody) Close() error {
	err := b.ReadCloser.Close()
	b.cost.Elapsed += time.Since(b.start)
	return err
}

func (m measuredTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.GetBody == nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errors.New("missing RPC request body")
	}
	body, err := req.GetBody()
	if err != nil {
		_ = req.Body.Close()
		return nil, err
	}
	defer body.Close()
	var call struct {
		Method string `json:"method"`
	}
	if decodeErr := json.NewDecoder(body).Decode(&call); decodeErr != nil {
		_ = req.Body.Close()
		return nil, decodeErr
	}
	cost := m.methods[call.Method]
	if cost == nil {
		cost = &MethodCost{}
		m.methods[call.Method] = cost
	}
	cost.Calls++
	start := time.Now()
	resp, err := m.next.RoundTrip(req)
	if err != nil {
		cost.Elapsed += time.Since(start)
		return nil, err
	}
	resp.Body = &measuredBody{ReadCloser: resp.Body, cost: cost, start: start}
	return resp, nil
}

func ValidateMeasurement(first, last uint64) error {
	if first < launchHeight || last < first || last-first >= 512 {
		return errors.New("measure requires 1 to 512 deployed heights")
	}
	return nil
}

// Measure runs the real backfill on an exclusively owned pilot. Stats
// scans and client setup are outside the timed interval. On error the
// requested range may be partially committed. Do not extrapolate it.
func Measure(ctx context.Context, db kv.RwDB, url string, first, last uint64, incremental bool) (Measurement, error) {
	m := Measurement{First: first, Last: last, Incremental: incremental, Methods: make(map[string]*MethodCost)}
	if err := ValidateMeasurement(first, last); err != nil {
		return m, err
	}
	httpClient := &http.Client{
		Timeout:       30 * time.Second,
		Transport:     measuredTransport{next: http.DefaultTransport, methods: m.Methods},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}
	client, err := rpc.DialHTTPWithClient(url, httpClient, log.New())
	if err != nil {
		return m, err
	}
	defer client.Close()
	m.Before, err = Stats(ctx, db)
	if err != nil {
		return m, err
	}
	start := time.Now()
	covered, runErr := runBackfill(ctx, db, client, first, last, incremental)
	m.Covered = covered
	m.Elapsed = time.Since(start)
	if canceled := ctx.Err(); canceled != nil {
		// An HTTP response can race cancellation. Preserve both errors even
		// when the transport reports EOF before it observes the cancellation.
		return m, errors.Join(canceled, runErr)
	}
	m.After, err = Stats(ctx, db)
	if err != nil {
		m.After = nil
	}
	m.Complete = runErr == nil && err == nil
	return m, errors.Join(runErr, err)
}
