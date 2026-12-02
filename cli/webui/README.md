# Package [cloudeng.io/cmd/idu/cli/webui](https://pkg.go.dev/cloudeng.io/cmd/idu/cli/webui?tab=doc)
[![CircleCI](https://circleci.com/gh/cloudengio/go.gotools.svg?style=svg)](https://circleci.com/gh/cloudengio/go.gotools) [![Go Report Card](https://goreportcard.com/badge/cloudeng.io/cmd/idu/cli/webui)](https://goreportcard.com/report/cloudeng.io/cmd/idu/cli/webui)

```go
import cloudeng.io/cmd/idu/cli/webui
```

Package webui implements the `idu webui` command.

## Types
### Type Commands
```go
type Commands struct {
	// contains filtered or unexported fields
}
```
Commands implements the `idu webui` command.

### Functions

```go
func New(env *cli.Env) *Commands
```
New returns Commands for env.



### Methods

```go
func (c *Commands) Serve(ctx context.Context, values any, _ []string) error
```
Serve runs the web UI HTTP server until ctx is canceled.




### Type Flags
```go
type Flags struct {
	Address     string        `subcmd:"address,,listen address overriding webui.listen_address (default 127.0.0.1:8080)"`
	VerifyJWT   bool          `subcmd:"verify-jwt,true,require a valid JWT cookie on all requests"`
	KeyFile     string        `subcmd:"key-file,,comma-separated key files to load into the keystore"`
	OpenTimeout time.Duration `subcmd:"open-timeout,5s,how long a request waits for a locked database"`
	ReloadDir   string        `subcmd:"reload-dir,,directory to reload frontend assets from during development"`
	OpenBrowser bool          `subcmd:"open-browser,true,open the web UI in the default browser"`
}
```
Flags are the flags for `idu webui`.





