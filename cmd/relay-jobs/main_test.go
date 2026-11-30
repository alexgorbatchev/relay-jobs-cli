package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alexgorbatchev/relay-jobs-cli/internal/display"
	"github.com/alexgorbatchev/relay-jobs-cli/internal/job"
	"github.com/pelletier/go-toml/v2"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

var integrationBinary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "rj-cli-")
	if err != nil {
		panic(err)
	}
	// Keep godeps' managed executable directory out of the real home.
	os.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))
	integrationBinary = filepath.Join(dir, "relay-jobs")
	cmd := exec.Command("go", "build", "-o", integrationBinary, ".")
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		os.Stderr.Write(out)
		os.RemoveAll(dir)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}
func execute(ctx context.Context, args ...string) (string, string, int) {
	out, stderr := new(bytes.Buffer), new(bytes.Buffer)
	c := newRootCommand()
	c.SetContext(ctx)
	c.SetOut(out)
	c.SetErr(stderr)
	c.SetArgs(args)
	code := run(c)
	return out.String(), stderr.String(), code
}
func TestCLIHelpAndSkill(t *testing.T) {
	for _, mode := range []string{"0", "1", "true", "yes"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("AGENT", mode)
			for _, args := range [][]string{{"--version"}, {"skill"}, {"--help"}, {"help", "job"}, {"job", "run", "--help"}} {
				out, stderr, code := execute(context.Background(), args...)
				if code != 0 || stderr != "" {
					t.Fatalf("%v: %s %s", args, out, stderr)
				}
				if args[0] == "--version" && out != version+"\n" {
					t.Fatal(out)
				}
				if args[0] == "skill" && out != skillInstructions {
					t.Fatal(out)
				}
			}
			if _, stderr, code := execute(context.Background(), "invalid"); code != 1 || stderr == "" {
				t.Fatal("missing CLI diagnostic")
			}
		})
	}
}
func walk(c *cobra.Command, visit func(*cobra.Command)) {
	if c.Hidden {
		return
	}
	visit(c)
	for _, child := range c.Commands() {
		walk(child, visit)
	}
}

// TestSkillSectionsDocumentCommandFlags holds SKILL.md to its layout: every
// command has its own section, and each flag appears in that section's table with
// its type and default.
func TestSkillSectionsDocumentCommandFlags(t *testing.T) {
	text := readSkill(t)
	c := newRootCommand()
	c.InitDefaultHelpCmd()
	c.InitDefaultCompletionCmd()
	walk(c, func(c *cobra.Command) {
		c.InitDefaultHelpFlag()
		c.InitDefaultVersionFlag()
		usage := c.Use
		if c.Parent() != nil {
			usage = c.Parent().CommandPath() + " " + usage
		}
		_, section, ok := strings.Cut(text, "## `"+usage+"`\n")
		if !ok {
			t.Errorf("undocumented command %s", usage)
			return
		}
		section, _, _ = strings.Cut(section, "\n## ")
		if c.CommandPath() == "relay-jobs job run" {
			_, shared, _ := strings.Cut(text, "## `relay-jobs job exec -- <command...>`\n")
			shared, _, _ = strings.Cut(shared, "\n## ")
			section += shared
		}
		check := func(f *pflag.Flag) {
			if f.Hidden || (f.Name == "help" && c.Parent() != nil) {
				return
			}
			verifyFlagReference(t, section, f)
		}
		c.LocalNonPersistentFlags().VisitAll(check)
		c.PersistentFlags().VisitAll(check)
	})
}

func verifyFlagReference(t *testing.T, section string, f *pflag.Flag) {
	t.Helper()
	if f.Name == "no-descriptions" {
		want := fmt.Sprintf("`--%s` (%s, %s)", f.Name, f.Value.Type(), f.DefValue)
		if !strings.Contains(section, want) {
			t.Errorf("missing completion flag metadata %s", want)
		}
		return
	}
	for _, line := range strings.Split(section, "\n") {
		if !strings.HasPrefix(line, "| `--"+f.Name+"` |") {
			continue
		}
		cells := strings.Split(line, "|")
		if strings.Trim(cells[2], " `") != f.Value.Type() {
			t.Errorf("%s type is undocumented", f.Name)
		}
		switch f.Name {
		case "config", "state", "cache", "socket":
			return
		}
		expected := f.DefValue
		if expected == "" {
			expected = "empty"
		}
		if strings.Trim(cells[3], " `") != expected {
			t.Errorf("%s default is undocumented: %s", f.Name, expected)
		}
		return
	}
	t.Errorf("undocumented flag %s", f.Name)
}
func TestOutputAndPathBoundaries(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, tc := range []struct{ in, want string }{{home, "~"}, {home + "/a", "~/a"}, {home + "-other/a", home + "-other/a"}, {"error: '" + home + "/a'", "error: '~/a'"}} {
		if got := display.Path(tc.in); got != tc.want {
			t.Errorf("%q => %q", tc.in, got)
		}
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "closed"))
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	for _, args := range [][]string{{"skill"}, {"--help"}} {
		c := newRootCommand()
		c.SetOut(f)
		c.SetErr(new(bytes.Buffer))
		c.SetArgs(args)
		err = c.Execute()
		if args[0] == "skill" && !errors.Is(err, os.ErrClosed) {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ in, want string }{{"/srv" + home + "/a", "/srv" + home + "/a"}, {home + " and " + home + "/a", "~ and ~/a"}, {"/outside/a", "/outside/a"}} {
		if got := display.Path(tc.in); got != tc.want {
			t.Errorf("%q => %q", tc.in, got)
		}
	}
	t.Setenv("HOME", "")
	if display.Path("/tmp/other-user") != "/tmp/other-user" {
		t.Fatal("missing home changed unrelated path")
	}
}
func socketTestDir(t *testing.T) string {
	t.Helper()
	// Unix socket addresses have a small kernel limit even when TMPDIR is deep.
	// Ordinary temporary files still use the caller's TMPDIR.
	dir, err := os.MkdirTemp("/tmp", "rj-cli-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("remove socket fixture: %v", err)
		}
	})
	return dir
}

func socketServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	dir := socketTestDir(t)
	socket := filepath.Join(dir, "api")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var serveErr error
	t.Cleanup(func() {
		cancel()
		<-done
		if serveErr != nil {
			t.Error(serveErr)
		}
	})
	go func() {
		defer close(done)
		serveErr = job.Serve(ctx, socket, handler)
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		select {
		case <-done:
			t.Fatalf("socket %s failed to start: %v", socket, serveErr)
		default:
		}
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("socket did not start")
		}
		time.Sleep(time.Millisecond)
	}
	return socket
}
func TestCLIJobWorkflow(t *testing.T) {
	requireNativeManager(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &job.Worker{Store: job.Store{Dir: t.TempDir()}, Cache: t.TempDir(), Binary: integrationBinary, Slots: 2}
	stopExecutions(t, w)
	workerSocket := socketServer(t, w.Handler())
	paths := job.Paths{State: t.TempDir()}
	config := job.Config{Workers: []job.WorkerConfig{{Name: "test", Socket: workerSocket, Labels: []string{"linux"}}}}
	coordinator := job.NewCoordinator(paths, config, integrationBinary)
	stopExecutions(t, coordinator.Local)
	defer coordinator.Close()
	socket := socketServer(t, coordinator.Handler(ctx))
	source := t.TempDir()
	project := job.Project{Jobs: map[string]job.Spec{"example": {Command: []string{"sh", "-c", "printf '%s' \"$VALUE\"; printf err >&2; exit 37"}}}}
	if err := writeTOML(filepath.Join(source, "relay-jobs.toml"), project); err != nil {
		t.Fatal(err)
	}
	out, stderr, code := execute(ctx, "--socket", socket, "job", "run", "example", "--source", source, "--workers", "test", "--requires", "sh", "--labels", "linux", "--env", "VALUE=byte exact", "--exclude", "cache/", "--unavailable", "fail")
	if code != 37 || out != "byte exact" || !strings.Contains(stderr, "err") {
		t.Fatalf("%d %q %q", code, out, stderr)
	}
	id := strings.Fields(stderr)[1]
	if out, _, code = execute(ctx, "--socket", socket, "job", "status", id); code != 0 || !strings.Contains(out, "failed") {
		t.Fatalf("%d %s", code, out)
	}
	if out, stderr, code = execute(ctx, "--socket", socket, "job", "logs", id); code != 0 || out != "byte exact" || stderr != "err" {
		t.Fatalf("%d %q %q", code, out, stderr)
	}
	if _, _, code = execute(ctx, "--socket", socket, "job", "logs", id, "--follow"); code != 37 {
		t.Fatal(code)
	}
	out, stderr, code = execute(ctx, "--socket", socket, "job", "exec", "--source", source, "--quiet", "--", "sh", "-c", "printf '\\000\\377'; printf '\\357\\273\\277err\\000' >&2; exit 37")
	if code != 37 || !bytes.Equal([]byte(out), []byte{0, 0xff}) || !bytes.Equal([]byte(stderr), []byte{0xef, 0xbb, 0xbf, 'e', 'r', 'r', 0}) {
		t.Fatalf("binary command output: %d %v %v", code, []byte(out), []byte(stderr))
	}
	if out, _, code = execute(ctx, "--socket", socket, "worker", "list"); code != 0 || !strings.Contains(out, "test") {
		t.Fatal(out)
	}
	detached := job.NewID()
	if out, _, code = execute(ctx, "--socket", socket, "job", "exec", "--source", source, "--id", detached, "--detach", "--", "sleep", "5"); code != 0 || !strings.Contains(out, detached) {
		t.Fatalf("%d %s", code, out)
	}
	time.Sleep(100 * time.Millisecond)
	if out, stderr, code = execute(ctx, "--socket", socket, "job", "cancel", detached); code != 0 || !strings.Contains(out, "canceled") {
		t.Fatalf("%d %s %s", code, out, stderr)
	}
	for _, args := range [][]string{
		{"job", "run", "missing", "--source", source}, {"job", "run", "a", "b", "--source", source}, {"job", "exec", "--source", source, "--env", "invalid", "--", "true"},
		{"job", "exec", "--source", source, "--id", "bad", "--", "true"}, {"job", "exec", "--source", "/nonexistent-rj", "--", "true"},
		{"job", "status", job.NewID()}, {"job", "cancel", job.NewID()},
	} {
		if _, _, code = execute(ctx, append([]string{"--socket", socket}, args...)...); code == 0 {
			t.Errorf("unexpected success: %v", args)
		}
	}
	unknown := job.NewID()
	if _, stderr, code = execute(ctx, "--socket", socket, "job", "status", unknown); code != 1 || !strings.Contains(stderr, "job "+unknown+" not found") || strings.Contains(stderr, "record.json") {
		t.Fatalf("unknown job status: %d %q", code, stderr)
	}
}

// stopExecutions cancels a failed test's unfinished jobs and lets Status release
// finished native units, so they never stay loaded in the user's manager.
// Registered after the store's temporary directory, it runs before its removal.
func stopExecutions(t *testing.T, w *job.Worker) {
	t.Helper()
	t.Cleanup(func() {
		records, err := w.Store.List()
		if err != nil {
			t.Errorf("list executions for cleanup: %v", err)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, r := range records {
			if !r.Terminal() {
				if _, err = w.Cancel(ctx, r.ID); err != nil {
					t.Errorf("cancel %s: %v", r.ID, err)
				}
			}
			if _, err = w.Status(ctx, r.ID); err != nil {
				t.Errorf("release %s: %v", r.ID, err)
			}
		}
	})
}

func writeTOML(path string, v any) error {
	b, err := toml.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0600)
}
