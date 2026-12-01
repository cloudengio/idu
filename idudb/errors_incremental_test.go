// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package idudb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"testing"
	"time"

	"cloudeng.io/file"
	"cloudeng.io/file/filewalk"
	"cloudeng.io/file/localfs"
)

// lstatFaultFS fails Lstat for the files in fail and LevelScanner for the
// directories in failDir.
type lstatFaultFS struct {
	filewalk.FS
	fail    map[string]bool
	failDir map[string]bool
}

var (
	errInjectedStat = errors.New("injected stat failure")
	errInjectedScan = errors.New("injected scan failure")
)

func (f lstatFaultFS) Lstat(ctx context.Context, path string) (file.Info, error) {
	if f.fail[path] {
		return file.Info{}, errInjectedStat
	}
	return f.FS.Lstat(ctx, path)
}

func (f lstatFaultFS) LevelScanner(path string) filewalk.LevelScanner {
	if f.failDir[path] {
		return errLevelScanner{err: errInjectedScan}
	}
	return f.FS.LevelScanner(path)
}

type errLevelScanner struct {
	err error
}

func (s errLevelScanner) Scan(context.Context, int) bool { return false }
func (s errLevelScanner) Contents() []filewalk.Entry     { return nil }
func (s errLevelScanner) Err() error                     { return s.err }

func recordedErrors(ctx context.Context, t *testing.T, dbDir string) []string {
	t.Helper()
	rdb, err := openDatabase(ctx, dbDir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close(ctx)
	var keys []string
	if err := rdb.VisitErrors(ctx, "", func(_ context.Context, k string, _ time.Time, _ []byte) bool {
		keys = append(keys, k)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	sort.Strings(keys)
	return keys
}

// TestIncrementalScanKeepsErrors verifies that the errors recorded by a
// previous analysis survive a subsequent incremental analysis in which
// nothing has changed: the errors are deleted when the analysis starts and
// must therefore be found, and recorded, again.
func TestIncrementalScanKeepsErrors(t *testing.T) {
	t.Run("level_scanner_fault", func(t *testing.T) {
		runIncrementalScanKeepsErrors(t, true)
	})
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		t.Run("chmod_0000", func(t *testing.T) {
			runIncrementalScanKeepsErrors(t, false)
		})
	}
}

func runIncrementalScanKeepsErrors(t *testing.T, injectDirErr bool) {
	t.Helper()
	ctx := context.Background()
	root, sub, dbDir := createRootAndSub(t)
	badFile := filepath.Join(sub, "bad")
	if err := os.WriteFile(badFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	want := []string{badFile}

	noread := filepath.Join(root, "noread")
	if err := os.Mkdir(noread, 0o755); err != nil {
		t.Fatal(err)
	}
	failDir := map[string]bool{}
	if injectDirErr {
		failDir[noread] = true
	} else {
		if err := os.Chmod(noread, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(noread, 0o755) })
	}
	want = append(want, noread)
	sort.Strings(want)

	fs := lstatFaultFS{FS: localfs.New(), fail: map[string]bool{badFile: true}, failDir: failDir}
	analyze := func(target string, force bool) {
		t.Helper()
		db, err := openTestDB(ctx, dbDir)
		if err != nil {
			t.Fatal(err)
		}
		opts := []AnalyzeOption{WithFS(fs)}
		if force {
			opts = append(opts, WithForce(true))
		}
		if err := NewAnalyzer(db, root, opts...).Analyze(ctx, target); err != nil {
			t.Fatalf("Analyze: %v", err)
		}
		if err := db.LogAndClose(ctx, time.Now(), time.Now(), []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	check := func(when string) {
		t.Helper()
		if got := recordedErrors(ctx, t, dbDir); !slices.Equal(got, want) {
			t.Errorf("%v: got errors for %v, want %v", when, got, want)
		}
	}

	analyze(root, false)
	check("initial analysis")

	analyze(root, false)
	check("incremental analysis, nothing changed")

	analyze(sub, false)
	check("incremental analysis of a sub-prefix")

	// Touch the directory so that it is rescanned.
	now := time.Now().Add(time.Second)
	if err := os.Chtimes(sub, now, now); err != nil {
		t.Fatal(err)
	}
	analyze(root, false)
	check("incremental analysis, directory changed")

	analyze(root, true)
	check("forced analysis")

	size, _, bytesBefore := storedFile(ctx, t, dbDir, sub, "bad")
	if size != -1 {
		t.Errorf("a file that can't be stat'ed should not be stored")
	}

	// Once the file can be stat'ed, its error is no longer reported and it
	// is stored, even though its directory is unchanged.
	delete(fs.fail, badFile)
	analyze(root, false)
	want = []string{noread}
	check("after the error is fixed")
	size, _, bytesAfter := storedFile(ctx, t, dbDir, sub, "bad")
	if size != 1 || bytesAfter != bytesBefore+1 {
		t.Errorf("got size %v, summary bytes %v, want 1, %v", size, bytesAfter, bytesBefore+1)
	}
}
