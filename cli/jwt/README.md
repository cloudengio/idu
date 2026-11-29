# Package [cloudeng.io/cmd/idu/cli/jwt](https://pkg.go.dev/cloudeng.io/cmd/idu/cli/jwt?tab=doc)
[![CircleCI](https://circleci.com/gh/cloudengio/go.gotools.svg?style=svg)](https://circleci.com/gh/cloudengio/go.gotools) [![Go Report Card](https://goreportcard.com/badge/cloudeng.io/cmd/idu/cli/jwt)](https://goreportcard.com/report/cloudeng.io/cmd/idu/cli/jwt)

```go
import cloudeng.io/cmd/idu/cli/jwt
```

Package jwt implements the `idu jwt create` and `idu jwt issue` commands.

## Types
### Type Commands
```go
type Commands struct {
	// contains filtered or unexported fields
}
```
Commands implements the `idu jwt` subcommands.

### Functions

```go
func New(env *cli.Env) *Commands
```
New returns Commands for env.



### Methods

```go
func (c *Commands) Create(ctx context.Context, values any, _ []string) error
```
Create generates a new Ed25519 key pair and writes the private and public
key files in cloudeng.io/cmdutil/keys.Info JSON format.


```go
func (c *Commands) Issue(ctx context.Context, values any, _ []string) error
```
Issue runs an HTTP server that issues a signed JWT authentication cookie at
an ephemeral (or fixed) URL path.




### Type CreateFlags
```go
type CreateFlags struct {
	User           string `subcmd:"user,,user associated with the signing key"`
	ID             string `subcmd:"id,,key identifier"`
	PrivateKeyFile string `subcmd:"private-key,,file to write the private signing key JSON to"`
	PublicKeyFile  string `subcmd:"public-key,,file to write the public verification key JSON to"`
}
```
CreateFlags are the flags for `idu jwt create`.


### Type IssueFlags
```go
type IssueFlags struct {
	Address       string `subcmd:"address,127.0.0.1:0,address to listen on for the JWT issuer"`
	Subject       string `subcmd:"subject,,JWT subject claim (defaults to current OS user)"`
	SigningKey    string `subcmd:"signing-key,,key spec (user:id or id) overriding jwt_issuer.signing_key"`
	KeyFile       string `subcmd:"key-file,,comma-separated key files to load into the keystore"`
	OneShot       bool   `subcmd:"one-shot,true,shut down after issuing a single token"`
	OpenBrowser   bool   `subcmd:"open-browser,false,open the issuer URL in the default browser"`
	FixedURLPath  bool   `subcmd:"fixed-url-path,false,use a fixed /auth path instead of a random one"`
	IssueRedirect bool   `subcmd:"issue-redirect,true,redirect to jwt_issuer.redirect after issuing the cookie"`
}
```
IssueFlags are the flags for `idu jwt issue`.





