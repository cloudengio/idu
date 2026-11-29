// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"cloudeng.io/cmd/idu/cli/analyze"
	"cloudeng.io/cmd/idu/cli/progress"
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/query"
	"cloudeng.io/cmd/idu/summary"
)

const (
	analyzeSampleInterval  = time.Second
	analyzeHistoryLen      = 60
	maxAnalyzeOutputBytes  = 256 * 1024
	maxAnalyzeRequestBytes = 16 * 1024
)

// AnalyzeRunner executes an analysis for f, reporting progress to p and
// writing human-readable output to out.
type AnalyzeRunner func(ctx context.Context, f iduconfig.Filesystem, p analyze.Progress, out io.Writer, force bool) error

// WithAnalyzer sets the function used to run filesystem analyses from the
// web UI's Analyze page.
func WithAnalyzer(fn AnalyzeRunner) Option {
	return func(o *options) {
		o.analyzer = fn
	}
}

// AnalyzePrevious holds the totals from the previous analysis of the
// filesystem, if known.
type AnalyzePrevious struct {
	Known    bool      `json:"known"`
	Prefixes int64     `json:"prefixes"`
	Files    int64     `json:"files"`
	When     time.Time `json:"when,omitzero"`
}

// AnalyzeRates holds the current rate, peak rate, and recent history for a
// counter.
type AnalyzeRates struct {
	Current float64   `json:"current"`
	Peak    float64   `json:"peak"`
	History []float64 `json:"history"`
}

// AnalyzeMemory mirrors progress.Memory for JSON responses.
type AnalyzeMemory struct {
	HeapBytes   uint64    `json:"heap_bytes"`
	TotalBytes  uint64    `json:"total_bytes"`
	MaxRSSBytes int64     `json:"max_rss_bytes"`
	Goroutines  uint64    `json:"goroutines"`
	GCCycles    uint64    `json:"gc_cycles"`
	HeapHistory []float64 `json:"heap_history"`
}

// AnalyzeStatus is returned by GET /api/v1/analyze/status.
type AnalyzeStatus struct {
	Supported            bool            `json:"supported"`
	Running              bool            `json:"running"`
	Done                 bool            `json:"done"`
	FS                   string          `json:"fs,omitempty"`
	Kind                 string          `json:"kind,omitempty"`
	Phase                string          `json:"phase,omitempty"`
	PhaseForSeconds      float64         `json:"phase_for_seconds"`
	ElapsedSeconds       float64         `json:"elapsed_seconds"`
	Error                string          `json:"error,omitempty"`
	Previous             AnalyzePrevious `json:"previous"`
	PrefixesStarted      int64           `json:"prefixes_started"`
	PrefixesFinished     int64           `json:"prefixes_finished"`
	Files                int64           `json:"files"`
	FSStats              int64           `json:"fs_stats"`
	StatsStarted         int64           `json:"stats_started"`
	FSStatMeanLatencyNs  int64           `json:"fs_stat_mean_latency_ns"`
	Errors               int64           `json:"errors"`
	PrefixesDeleted      int64           `json:"prefixes_deleted"`
	ParentUnchanged      int64           `json:"parent_unchanged"`
	ChildrenUnchanged    int64           `json:"children_unchanged"`
	FilesRestated        int64           `json:"files_restated"`
	FilesRestatedChanged int64           `json:"files_restated_changed"`
	SynchronousScans     int64           `json:"synchronous_scans"`
	SlowScans            int64           `json:"slow_scans"`
	PrefixRate           AnalyzeRates    `json:"prefix_rate"`
	FileRate             AnalyzeRates    `json:"file_rate"`
	StatRate             AnalyzeRates    `json:"stat_rate"`
	Memory               AnalyzeMemory   `json:"memory"`
	Output               string          `json:"output"`
}

type analyzeState struct {
	mu       sync.Mutex
	closed   bool
	running  bool
	done     bool
	fs       string
	kind     string
	errMsg   string
	previous AnalyzePrevious
	cancel   context.CancelFunc
	progress *webProgress
	output   *cappedBuffer
}

type cappedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func newCappedBuffer(maxBytes int) *cappedBuffer {
	return &cappedBuffer{max: maxBytes}
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	origLen := len(p)
	if len(p) > b.max {
		b.buf.Reset()
		p = p[len(p)-b.max:]
	} else if b.buf.Len()+len(p) > b.max {
		excess := b.buf.Len() + len(p) - b.max
		if excess >= b.buf.Len() {
			b.buf.Reset()
		} else {
			data := b.buf.Bytes()[excess:]
			b.buf.Reset()
			b.buf.Write(data)
		}
	}
	if _, err := b.buf.Write(p); err != nil {
		return 0, err
	}
	return origLen, nil
}

func (b *cappedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type webProgress struct {
	start time.Time
	done  chan struct{}
	once  sync.Once
	wg    sync.WaitGroup

	mu           sync.Mutex
	s            analyze.Summary
	statsStarted int64
	phase        string
	phaseStart   time.Time

	smu         sync.Mutex
	stopped     bool
	stoppedAt   time.Time
	lastElapsed time.Duration
	lastCounts  [3]int64
	rates       [3]float64
	peaks       [3]float64
	history     [3][]float64
	memory      progress.Memory
	heapHistory []float64
}

func newWebProgress() *webProgress {
	p := &webProgress{
		start: time.Now(),
		done:  make(chan struct{}),
	}
	p.wg.Go(p.runSampler)
	return p
}

func (p *webProgress) runSampler() {
	ticker := time.NewTicker(analyzeSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.done:
			return
		case <-ticker.C:
			p.sample(false)
		}
	}
}

func (p *webProgress) sample(final bool) {
	p.smu.Lock()
	defer p.smu.Unlock()
	if p.stopped && !final {
		return
	}
	p.mu.Lock()
	s := p.s
	p.mu.Unlock()

	elapsed := time.Since(p.start)
	if secs := (elapsed - p.lastElapsed).Seconds(); secs > 0 {
		current := [3]int64{s.PrefixesFinished, s.Files, s.FSStats}
		for i := range current {
			r := float64(current[i]-p.lastCounts[i]) / secs
			p.rates[i] = r
			p.peaks[i] = max(p.peaks[i], r)
			p.history[i] = append(p.history[i], r)
			if n := len(p.history[i]); n > analyzeHistoryLen {
				p.history[i] = p.history[i][n-analyzeHistoryLen:]
			}
		}
		p.lastCounts = current
		p.lastElapsed = elapsed
	}
	p.memory = progress.ReadMemory()
	p.heapHistory = append(p.heapHistory, float64(p.memory.HeapBytes))
	if n := len(p.heapHistory); n > analyzeHistoryLen {
		p.heapHistory = p.heapHistory[n-analyzeHistoryLen:]
	}
}

func (p *webProgress) Before() time.Time {
	p.mu.Lock()
	p.statsStarted++
	p.mu.Unlock()
	return time.Now()
}

func (p *webProgress) After(start time.Time) {
	p.mu.Lock()
	p.s.FSStats++
	p.s.FSStatsTotal += int64(time.Since(start))
	p.mu.Unlock()
}

func (p *webProgress) PrefixStarted() {
	p.mu.Lock()
	p.s.PrefixesStarted++
	p.mu.Unlock()
}

func (p *webProgress) PrefixDone(deleted int, files int64) {
	p.mu.Lock()
	p.s.PrefixesFinished++
	p.s.PrefixesDeleted += int64(deleted)
	p.s.Files += files
	p.mu.Unlock()
}

func (p *webProgress) Error() {
	p.mu.Lock()
	p.s.Errors++
	p.mu.Unlock()
}

func (p *webProgress) ParentUnchanged() {
	p.mu.Lock()
	p.s.ParentUnchanged++
	p.mu.Unlock()
}

func (p *webProgress) ChildrenUnchanged() {
	p.mu.Lock()
	p.s.ChildrenUnchanged++
	p.mu.Unlock()
}

func (p *webProgress) SlowScan() {
	p.mu.Lock()
	p.s.SlowScans++
	p.mu.Unlock()
}

func (p *webProgress) SyncScans(n int64) {
	p.mu.Lock()
	p.s.SynchronousScans = max(p.s.SynchronousScans, n)
	p.mu.Unlock()
}

func (p *webProgress) Restated(files, changed int) {
	p.mu.Lock()
	p.s.FilesRestated += int64(files)
	p.s.FilesRestatedChanged += int64(changed)
	p.mu.Unlock()
}

func (p *webProgress) Phase(name string) {
	p.mu.Lock()
	p.phase = name
	p.phaseStart = time.Now()
	p.mu.Unlock()
}

func (p *webProgress) Stop() {
	p.once.Do(func() {
		p.smu.Lock()
		p.stopped = true
		p.stoppedAt = time.Now()
		p.smu.Unlock()
		close(p.done)
		p.wg.Wait()
		p.sample(true)
	})
}

// Report implements analyze.Progress.
func (p *webProgress) Report(context.Context) {
	p.Stop()
}

func (p *webProgress) Summary() analyze.Summary {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.s
	if s.FSStats > 0 {
		s.FSStatMeanLatency = s.FSStatsTotal / s.FSStats
	}
	return s
}

func (p *webProgress) snapshot(st AnalyzeStatus) AnalyzeStatus {
	p.mu.Lock()
	s := p.s
	statsStarted := p.statsStarted
	phase := p.phase
	phaseStart := p.phaseStart
	p.mu.Unlock()

	if s.FSStats > 0 {
		s.FSStatMeanLatency = s.FSStatsTotal / s.FSStats
	}

	p.smu.Lock()
	now := time.Now()
	if !p.stoppedAt.IsZero() {
		now = p.stoppedAt
	}
	st.ElapsedSeconds = now.Sub(p.start).Seconds()
	if !phaseStart.IsZero() {
		st.PhaseForSeconds = now.Sub(phaseStart).Seconds()
	}
	st.Phase = phase
	st.StatsStarted = statsStarted
	st.PrefixesStarted = s.PrefixesStarted
	st.PrefixesFinished = s.PrefixesFinished
	st.Files = s.Files
	st.FSStats = s.FSStats
	st.FSStatMeanLatencyNs = s.FSStatMeanLatency
	st.Errors = s.Errors
	st.PrefixesDeleted = s.PrefixesDeleted
	st.ParentUnchanged = s.ParentUnchanged
	st.ChildrenUnchanged = s.ChildrenUnchanged
	st.FilesRestated = s.FilesRestated
	st.FilesRestatedChanged = s.FilesRestatedChanged
	st.SynchronousScans = s.SynchronousScans
	st.SlowScans = s.SlowScans
	st.PrefixRate = AnalyzeRates{Current: p.rates[0], Peak: p.peaks[0], History: append([]float64(nil), p.history[0]...)}
	st.FileRate = AnalyzeRates{Current: p.rates[1], Peak: p.peaks[1], History: append([]float64(nil), p.history[1]...)}
	st.StatRate = AnalyzeRates{Current: p.rates[2], Peak: p.peaks[2], History: append([]float64(nil), p.history[2]...)}
	st.Memory = AnalyzeMemory{
		HeapBytes:   p.memory.HeapBytes,
		TotalBytes:  p.memory.TotalBytes,
		MaxRSSBytes: p.memory.MaxRSSBytes,
		Goroutines:  p.memory.Goroutines,
		GCCycles:    p.memory.GCCycles,
		HeapHistory: append([]float64(nil), p.heapHistory...),
	}
	p.smu.Unlock()
	return st
}

func (s *Server) handleAnalyzeStatus(w http.ResponseWriter, _ *http.Request) {
	st := s.analyze.snapshot(s.opts.analyzer != nil)
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleAnalyzeStart(w http.ResponseWriter, r *http.Request) {
	if s.opts.analyzer == nil {
		writeError(w, http.StatusNotImplemented, "analyze is not configured for this server")
		return
	}
	var req struct {
		FS    string `json:"fs"`
		Force bool   `json:"force"`
	}
	if r.Body != nil {
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxAnalyzeRequestBytes)).Decode(&req)
		if err != nil && !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, "invalid analyze request: "+err.Error())
			return
		}
	}
	f, err := s.selectFS(req.FS, "")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	kind := "analyze"
	if req.Force {
		kind += " --force"
	}
	if f.Config().SnapshotDir != "" {
		kind += " --snapshot"
	}

	// Reserve the analysis before reading the previous totals so that a
	// concurrent start is rejected immediately rather than after waiting
	// for the database.
	runCtx, cancel := context.WithCancel(context.Background())
	s.analyze.mu.Lock()
	switch {
	case s.analyze.closed:
		s.analyze.mu.Unlock()
		cancel()
		writeError(w, http.StatusServiceUnavailable, "the server is shutting down")
		return
	case s.analyze.running:
		s.analyze.mu.Unlock()
		cancel()
		writeError(w, http.StatusConflict, "an analysis is already running")
		return
	}
	prog := newWebProgress()
	out := newCappedBuffer(maxAnalyzeOutputBytes)
	s.analyze.running = true
	s.analyze.done = false
	s.analyze.fs = cmp.Or(f.Config().Name, f.Location())
	s.analyze.kind = kind
	s.analyze.errMsg = ""
	s.analyze.previous = AnalyzePrevious{}
	s.analyze.cancel = cancel
	s.analyze.progress = prog
	s.analyze.output = out
	s.analyzeWG.Add(1)
	s.analyze.mu.Unlock()

	prevCtx, cancelPrev := context.WithCancel(r.Context())
	stopAfter := context.AfterFunc(runCtx, cancelPrev)
	prev := s.previousTotals(prevCtx, f)
	stopAfter()
	cancelPrev()
	s.analyze.mu.Lock()
	s.analyze.previous = prev
	s.analyze.mu.Unlock()

	go func() {
		defer s.analyzeWG.Done()
		s.runAnalysis(runCtx, cancel, f, prog, out, req.Force)
	}()
	writeJSON(w, http.StatusAccepted, s.analyze.snapshot(true))
}

// Close cancels any running analysis and waits for it to finish, so that
// its database is closed cleanly. No new analyses can be started once
// Close has been called.
func (s *Server) Close() {
	s.analyze.mu.Lock()
	s.analyze.closed = true
	cancel := s.analyze.cancel
	s.analyze.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.analyzeWG.Wait()
}

func (s *Server) handleAnalyzeCancel(w http.ResponseWriter, _ *http.Request) {
	s.analyze.mu.Lock()
	cancel := s.analyze.cancel
	running := s.analyze.running
	s.analyze.mu.Unlock()
	if !running || cancel == nil {
		writeError(w, http.StatusConflict, "no analysis is currently running")
		return
	}
	cancel()
	writeJSON(w, http.StatusOK, map[string]string{"status": "canceling"})
}

func (s *Server) runAnalysis(ctx context.Context, cancel context.CancelFunc, f iduconfig.Filesystem, prog *webProgress, out *cappedBuffer, force bool) {
	defer cancel()
	err := s.opts.analyzer(ctx, f, prog, out, force)
	prog.Stop()

	s.analyze.mu.Lock()
	s.analyze.running = false
	s.analyze.done = true
	s.analyze.cancel = nil
	if err != nil {
		s.analyze.errMsg = err.Error()
		_, _ = fmt.Fprintf(out, "\nanalyze failed: %v\n", err)
	}
	s.analyze.mu.Unlock()
}

func (s *Server) previousTotals(ctx context.Context, f iduconfig.Filesystem) AnalyzePrevious {
	var prev AnalyzePrevious
	_ = s.withDB(ctx, f, func(db idudb.Reader, _ *summary.Reader) error {
		_, stop, _, err := db.LastLog(ctx)
		if err == nil {
			prev.When = stop
		}
		res, err := query.New(f, db).Run(ctx, query.Query{
			Scope:  query.Self,
			Within: f.Location(),
		})
		if err != nil || len(res.Rows) == 0 || res.Rows[0].Total == nil {
			return err
		}
		prev.Known = true
		prev.Prefixes = res.Rows[0].Total.SubPrefixes
		prev.Files = res.Rows[0].Total.Files
		return nil
	})
	return prev
}

func (a *analyzeState) snapshot(supported bool) AnalyzeStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.snapshotLocked(supported)
}

func (a *analyzeState) snapshotLocked(supported bool) AnalyzeStatus {
	st := AnalyzeStatus{
		Supported: supported,
		Running:   a.running,
		Done:      a.done,
		FS:        a.fs,
		Kind:      a.kind,
		Error:     a.errMsg,
		Previous:  a.previous,
	}
	if a.output != nil {
		st.Output = a.output.String()
	}
	if a.progress != nil {
		return a.progress.snapshot(st)
	}
	return st
}
