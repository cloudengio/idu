# Package [cloudeng.io/cmd/idu/webui](https://pkg.go.dev/cloudeng.io/cmd/idu/webui?tab=doc)
[![CircleCI](https://circleci.com/gh/cloudengio/go.gotools.svg?style=svg)](https://circleci.com/gh/cloudengio/go.gotools) [![Go Report Card](https://goreportcard.com/badge/cloudeng.io/cmd/idu/webui)](https://goreportcard.com/report/cloudeng.io/cmd/idu/webui)

```go
import cloudeng.io/cmd/idu/webui
```

Package webui provides a read-only HTTP API and embedded web UI for
exploring the disk usage databases maintained by idu.

## Constants
### BasePath
```go
const BasePath = "/api/v1"
```
BasePath is the URL prefix under which the REST API is mounted.

### DefaultOpenTimeout
```go
const DefaultOpenTimeout = 5 * time.Second
```
DefaultOpenTimeout is the default time a request waits for a locked
database.



## Variables
### ErrLocked
```go
ErrLocked = errors.New("the database is locked, probably because an analysis is running: try again later")

```
ErrLocked is returned when a database cannot be opened within the open
timeout.

### ErrUnknownFilesystem
```go
ErrUnknownFilesystem = apiquery.ErrUnknownFilesystem

```
ErrUnknownFilesystem is returned when a request names, or refers to a prefix
within, a filesystem that is not configured.



## Functions
### Func FrontendAssets
```go
func FrontendAssets(opts ...webassets.AssetsOption) fs.FS
```
FrontendAssets returns the embedded frontend assets, or a live-reloading
filesystem when webassets.WithReloading is passed in opts.



## Types
### Type AnalyzeMemory
```go
type AnalyzeMemory struct {
	HeapBytes   uint64    `json:"heap_bytes"`
	TotalBytes  uint64    `json:"total_bytes"`
	MaxRSSBytes int64     `json:"max_rss_bytes"`
	Goroutines  uint64    `json:"goroutines"`
	GCCycles    uint64    `json:"gc_cycles"`
	HeapHistory []float64 `json:"heap_history"`
}
```
AnalyzeMemory mirrors progress.Memory for JSON responses.


### Type AnalyzePrevious
```go
type AnalyzePrevious struct {
	Known    bool      `json:"known"`
	Prefixes int64     `json:"prefixes"`
	Files    int64     `json:"files"`
	When     time.Time `json:"when,omitzero"`
}
```
AnalyzePrevious holds the totals from the previous analysis of the
filesystem, if known.


### Type AnalyzeRates
```go
type AnalyzeRates struct {
	Current float64   `json:"current"`
	Peak    float64   `json:"peak"`
	History []float64 `json:"history"`
}
```
AnalyzeRates holds the current rate, peak rate, and recent history for a
counter.


### Type AnalyzeRunner
```go
type AnalyzeRunner func(ctx context.Context, f iduconfig.Filesystem, p analyze.Progress, out io.Writer, force bool) error
```
AnalyzeRunner executes an analysis for f, reporting progress to p and
writing human-readable output to out.


### Type AnalyzeStatus
```go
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
```
AnalyzeStatus is returned by GET /api/v1/analyze/status.


### Type Child
```go
type Child struct {
	Path      string  `json:"path"`
	Recursive *Totals `json:"recursive,omitempty"`
	Direct    Totals  `json:"direct"`
}
```
Child is a single child directory entry in Children.


### Type Children
```go
type Children struct {
	Path     string  `json:"path"`
	Metric   string  `json:"metric"`
	Total    int     `json:"total"`
	Children []Child `json:"children"`
	Note     string  `json:"note,omitempty"`
}
```
Children is returned by GET /api/v1/children.


### Type ErrorEntry
```go
type ErrorEntry struct {
	Path    string    `json:"path"`
	When    time.Time `json:"when"`
	Message string    `json:"message"`
}
```
ErrorEntry is an analyze error recorded in the database.


### Type ErrorsResult
```go
type ErrorsResult struct {
	Path   string       `json:"path"`
	Errors []ErrorEntry `json:"errors"`
	More   bool         `json:"more"`
}
```
ErrorsResult is returned by GET /api/v1/errors.


### Type Filesystem
```go
type Filesystem struct {
	Name         string    `json:"name,omitempty"`
	Location     string    `json:"location"`
	Database     string    `json:"database"`
	Separator    string    `json:"separator"`
	LastAnalyzed time.Time `json:"last_analyzed,omitzero"`
	Status       string    `json:"status"`
	Default      string    `json:"default,omitempty"`
}
```
Filesystem describes a configured filesystem and its latest analysis status.


### Type Health
```go
type Health struct {
	Status  string `json:"status"`
	Version string `json:"version"`
	// CanExit is true if POST /api/v1/exit is supported.
	CanExit bool `json:"can_exit"`
}
```
Health is the response to GET /api/v1/health.


### Type Option
```go
type Option func(*options)
```
Option configures a Server.

### Functions

```go
func WithAnalyzer(fn AnalyzeRunner) Option
```
WithAnalyzer sets the function used to run filesystem analyses from the web
UI's Analyze page.


```go
func WithAssets(assets fs.FS) Option
```
WithAssets sets the filesystem used to serve the frontend static assets.


```go
func WithDefaultFilesystem(name string) Option
```
WithDefaultFilesystem sets the default filesystem by name or location.


```go
func WithExit(exit func()) Option
```
WithExit enables POST /api/v1/exit, which calls exit, once the response has
been written, to ask the process serving the web UI to shut down. exit must
not block waiting for the shutdown to complete.


```go
func WithLogger(logger *slog.Logger) Option
```
WithLogger sets the logger used by the server.


```go
func WithOpenOptions(opts ...idudb.OpenOption) Option
```
WithOpenOptions sets the options used to open databases, which should
include idudb.WithBackendFactory.


```go
func WithOpenTimeout(d time.Duration) Option
```
WithOpenTimeout sets the time a request waits for a locked database.


```go
func WithVersion(v string) Option
```
WithVersion sets the version reported by the health endpoint.




### Type Server
```go
type Server struct {
	// contains filtered or unexported fields
}
```
Server serves the idu web UI and JSON API.

### Functions

```go
func NewServer(cfg iduconfig.T, opts ...Option) *Server
```
NewServer constructs a Server for cfg.



### Methods

```go
func (s *Server) APIHandler() http.Handler
```
APIHandler returns the HTTP handler for the /api/v1 endpoints.


```go
func (s *Server) Close()
```
Close cancels any running analysis and waits for it to finish, so that its
database is closed cleanly. No new analyses can be started once Close has
been called.


```go
func (s *Server) Handler() http.Handler
```
Handler returns the root http.Handler serving /api/v1/ and the embedded SPA.




### Type TopEntry
```go
type TopEntry struct {
	Path    string `json:"path,omitempty"`
	User    string `json:"user,omitempty"`
	Group   string `json:"group,omitempty"`
	ID      *int64 `json:"id,omitempty"`
	Value   int64  `json:"value"`
	Hotspot string `json:"hotspot,omitempty"`
}
```
TopEntry is a single ranked item in TopResult.


### Type TopResult
```go
type TopResult struct {
	Path    string     `json:"path"`
	Metric  string     `json:"metric"`
	By      string     `json:"by"`
	Exact   bool       `json:"exact"`
	Source  string     `json:"source"`
	Entries []TopEntry `json:"entries"`
}
```
TopResult is returned by GET /api/v1/top.


### Type Totals
```go
type Totals struct {
	Files        int64 `json:"files"`
	Prefixes     int64 `json:"prefixes"`
	Bytes        int64 `json:"bytes"`
	StorageBytes int64 `json:"storage_bytes"`
	PrefixBytes  int64 `json:"prefix_bytes"`
	Hardlinks    int64 `json:"hardlinks"`
	SparseFiles  int64 `json:"sparse_files"`
	SparseBytes  int64 `json:"sparse_bytes"`
}
```
Totals represents disk usage totals for a prefix, user, or group.


### Type Usage
```go
type Usage struct {
	Path      string  `json:"path"`
	Recursive *Totals `json:"recursive,omitempty"`
	Direct    Totals  `json:"direct"`
	Note      string  `json:"note,omitempty"`
}
```
Usage is returned by GET /api/v1/usage.





