# Package [cloudeng.io/cmd/idu/internal/apiquery](https://pkg.go.dev/cloudeng.io/cmd/idu/internal/apiquery?tab=doc)

```go
import cloudeng.io/cmd/idu/internal/apiquery
```

Package apiquery provides filesystem lookup and query helpers shared by the
mcpserver and webui packages.

## Variables
### ErrUnknownFilesystem
```go
ErrUnknownFilesystem = errors.New("unknown filesystem")

```
ErrUnknownFilesystem is returned when a request names, or refers to a prefix
within, a filesystem that is not configured.



## Functions
### Func BuildTopQuery
```go
func BuildTopQuery(by string, metric stats.Metric, user, group string, limit int) (query.Query, error)
```
BuildTopQuery builds a top-N ranking query.

### Func DefaultFS
```go
func DefaultFS(cfg iduconfig.T, defaultFS string) (iduconfig.Filesystem, string, error)
```
DefaultFS returns the default filesystem and a description of why it was
chosen: defaultFS if set, the sole configured filesystem, or the local root
filesystem.

### Func Labels
```go
func Labels(cfg iduconfig.T) string
```
Labels returns a comma-separated list of the configured filesystem labels.

### Func Lookup
```go
func Lookup(cfg iduconfig.T, defaultFS, fsName, prefix string) (iduconfig.Filesystem, string, error)
```
Lookup returns the filesystem selected for fsName and prefix, and the
cleaned path within it.

### Func LookupIDs
```go
func LookupIDs(user, group string) (uid, gid *int64, err error)
```
LookupIDs resolves optional user and group names (or numeric IDs) into UID
and GID pointers.

### Func ParseMetric
```go
func ParseMetric(name string) (stats.Metric, error)
```
ParseMetric parses name, accepting underscores or hyphens, defaulting to
stats.MetricStorageBytes when name is empty.

### Func ResolvePrincipal
```go
func ResolvePrincipal(table query.Table, id *int64, user, group *string)
```
ResolvePrincipal populates *user or *group from id according to table.

### Func RunChildren
```go
func RunChildren(ctx context.Context, run func(context.Context, query.Query) (query.Result, string, error), metric stats.Metric) (res query.Result, path, note string, err error)
```
RunChildren runs a query.Children query ordered by metric, falling back to
direct totals if subtree totals are stale.

### Func SelectFS
```go
func SelectFS(cfg iduconfig.T, defaultFS, fsName, prefix string) (iduconfig.Filesystem, error)
```
SelectFS selects the configured filesystem to use:
 1. fsName, if set, matches a filesystem by name or location;
 2. otherwise an absolute prefix selects the filesystem with the longest
    matching root;
 3. otherwise DefaultFS is used.




