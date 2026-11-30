package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSubmissionDiagnosticsCannotHideFailure(t *testing.T) {
	source := t.TempDir()
	f, err := os.Create(filepath.Join(t.TempDir(), "closed"))
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	c := newRootCommand()
	c.SetErr(f)
	c.SetArgs([]string{"job", "exec", "--source", source, "--", "true"})
	if code := run(c); code != 1 {
		t.Fatal(code)
	}
	for _, args := range [][]string{{"--state", "", "job", "exec", "--", "true"}, {"job", "run", "example", "--source", source, "--project", "missing.json"}} {
		if _, _, code := execute(context.Background(), args...); code == 0 {
			t.Fatal(args)
		}
	}
}

func TestSubmissionDialFailureReportsNothingSubmitted(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "missing.sock")
	_, stderr, code := execute(context.Background(), "--socket", socket, "job", "exec", "--source", t.TempDir(), "--", "true")
	if code != 1 || !strings.Contains(stderr, "coordinator unavailable at") || !strings.Contains(stderr, "was not submitted") || strings.Contains(stderr, "before resubmitting") {
		t.Fatalf("%d %q", code, stderr)
	}
}
