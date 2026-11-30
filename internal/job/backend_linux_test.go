package job

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func nativeManagerError() error {
	return exec.Command("systemctl", "--user", "show-environment").Run()
}

func nativeManager(t *testing.T) {
	t.Helper()
	if nativeErr != nil {
		t.Skip("integration requires the Linux user systemd manager")
	}
}

func TestSystemdLifecycle(t *testing.T) {
	nativeManager(t)
	ctx := context.Background()
	w := worker(t, 2)
	r := request(t, "sh", "-c", "printf started; sleep .2; printf done; exit 37")
	start(t, w, r)
	if _, err := w.Start(ctx, r.ID); err != nil {
		t.Fatal(err)
	}
	// A fresh agent object reads the running unit and final receipt from durable state.
	replacement := &Worker{Store: w.Store, Cache: w.Cache, Binary: w.Binary, Slots: 2}
	rec := wait(t, func() (Record, error) { return replacement.Status(ctx, r.ID) }, "failed")
	if rec.ExitCode != 37 {
		t.Fatal(rec)
	}
	b, _ := os.ReadFile(w.Store.Path(r.ID, "stdout"))
	if string(b) != "starteddone" {
		t.Fatalf("%q", b)
	}
	slow := request(t, "sh", "-c", "sleep 30 & wait")
	start(t, w, slow)
	wait(t, func() (Record, error) { return w.Status(ctx, slow.ID) }, "running")
	rec, err := w.Cancel(ctx, slow.ID)
	if err != nil || rec.State != "canceled" {
		t.Fatalf("%+v %v", rec, err)
	}
	out, err := exec.Command("systemctl", "--user", "show", Unit(slow.ID), "--property=ActiveState", "--value").Output()
	if err == nil && strings.TrimSpace(string(out)) == "active" {
		t.Fatal("canceled unit is still active")
	}
	// Unknown execution after a disappeared transient unit is terminal and never replayed.
	lost := request(t, "true")
	receipt, err := w.Prepare(lost)
	if err != nil {
		t.Fatal(err)
	}
	receipt.State = "running"
	w.Store.Put(receipt)
	rec, err = w.Status(ctx, lost.ID)
	if err != nil || rec.State != "lost" {
		t.Fatalf("%+v %v", rec, err)
	}
}

// nativeShim puts a script named after a native tool first on PATH. It runs the real tool as $REAL.
func nativeShim(t *testing.T, dir, name, script string) {
	t.Helper()
	real, err := exec.LookPath(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\nREAL='"+real+"'\n"+script), 0700); err != nil {
		t.Fatal(err)
	}
}

func awaitFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not appear", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func touch(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestStatusDuringStartDoesNotLoseTheJob(t *testing.T) {
	nativeManager(t)
	dir := t.TempDir()
	entered, probes := filepath.Join(dir, "entered"), filepath.Join(dir, "probes")
	launch, work := filepath.Join(dir, "launch"), filepath.Join(dir, "work")
	second, query := filepath.Join(dir, "second"), filepath.Join(dir, "query")
	nativeShim(t, dir, "systemd-run", ": > '"+entered+"'\nwhile [ ! -e '"+launch+"' ]; do sleep 0.02; done\nexec \"$REAL\" \"$@\"\n")
	nativeShim(t, dir, "systemctl", "if [ \"$2\" = show ] && [ -e '"+probes+"' ] && [ ! -e '"+query+"' ]; then\n: > '"+second+"'\nwhile [ ! -e '"+query+"' ]; do sleep 0.02; done\nfi\n\"$REAL\" \"$@\"\nstatus=$?\nif [ \"$2\" = show ]; then printf x >> '"+probes+"'; fi\nexit $status\n")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	w := worker(t, 1)
	// The workload outlives the status answer, so a terminal receipt cannot stand in for the query under the lock.
	r := request(t, "sh", "-c", "while [ ! -e '"+work+"' ]; do sleep 0.02; done; printf ran")
	if _, err := w.Prepare(r); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	var running sync.WaitGroup
	t.Cleanup(func() {
		for _, release := range []string{launch, work, query} {
			if err := os.WriteFile(release, nil, 0600); err != nil {
				t.Errorf("release %s: %v", release, err)
			}
		}
		running.Wait()
		cancel()
		// A lost receipt makes the generic cleanup leave a running unit alone.
		if out, err := exec.Command("systemctl", "--user", "stop", Unit(r.ID)).CombinedOutput(); err != nil && !strings.Contains(string(out), "not loaded") {
			t.Logf("stop %s: %v: %s", Unit(r.ID), err, out)
		}
	})
	started := make(chan error, 1)
	running.Add(1)
	go func() {
		defer running.Done()
		_, err := w.Start(ctx, r.ID)
		started <- err
	}()
	awaitFile(t, entered)
	type answer struct {
		rec Record
		err error
	}
	answered := make(chan answer, 1)
	running.Add(1)
	go func() {
		defer running.Done()
		rec, err := w.Status(ctx, r.ID)
		answered <- answer{rec, err}
	}()
	// The launcher is held until the first query has seen no unit, so the status waits for the job lock on a stale answer.
	awaitFile(t, probes)
	touch(t, launch)
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	// Start has released the job lock, so the second query runs while the status holds it. The workload is held, so
	// the supervisor that waits for the lock cannot be its holder.
	awaitFile(t, second)
	if lock, err := Lock(w.Store.Path(r.ID, "job.lock")); err == nil || !lockBusy(err) {
		if lock != nil {
			lock.Close()
		}
		t.Fatalf("the job lock is free during the second query: %v", err)
	}
	touch(t, query)
	got := <-answered
	if got.err != nil || got.rec.State == stateLost || got.rec.Terminal() {
		t.Fatalf("status during start: %+v %v", got.rec, got.err)
	}
	if seen, err := os.ReadFile(probes); err != nil || len(seen) < 2 {
		t.Fatalf("the status made %d queries: %v", len(seen), err)
	}
	touch(t, work)
	rec := wait(t, func() (Record, error) { return w.Status(ctx, r.ID) }, "succeeded", "lost")
	b, _ := os.ReadFile(w.Store.Path(r.ID, "stdout"))
	if rec.State != "succeeded" || string(b) != "ran" {
		t.Fatalf("%+v %q", rec, b)
	}
}

func TestSlowNativeQueryUnderLockDoesNotHoldTheJob(t *testing.T) {
	nativeManager(t)
	ctx := context.Background()
	dir := t.TempDir()
	count, slow := filepath.Join(dir, "count"), filepath.Join(dir, "slow")
	nativeShim(t, dir, "systemctl", "if [ \"$2\" = show ] && [ -e '"+count+"' ]; then : > '"+slow+"'; exec sleep 30; fi\n\"$REAL\" \"$@\"\nstatus=$?\nif [ \"$2\" = show ]; then : > '"+count+"'; fi\nexit $status\n")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	probe := executionProbeTimeout
	executionProbeTimeout = 300 * time.Millisecond
	t.Cleanup(func() { executionProbeTimeout = probe })
	w := worker(t, 1)
	t.Cleanup(func() { os.Remove(count) })
	r := request(t, "true")
	rec, err := w.Prepare(r)
	if err != nil {
		t.Fatal(err)
	}
	rec.State = stateRunning
	if err := w.Store.Put(rec); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	receipt, err := os.ReadFile(w.Store.Path(r.ID, "record.json"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := w.Status(ctx, r.ID)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "query execution unit") || got.State != stateRunning {
		t.Fatalf("slow query: %+v %v", got, err)
	}
	if _, err := os.Stat(slow); err != nil {
		t.Fatalf("the second query was not reached: %v", err)
	}
	if kept, err := os.ReadFile(w.Store.Path(r.ID, "record.json")); err != nil || string(kept) != string(receipt) {
		t.Fatalf("receipt after a slow query: %s %v", kept, err)
	}
	if elapsed := time.Since(began); elapsed > 10*time.Second {
		t.Fatalf("the query held the job lock for %s", elapsed)
	}
	lock, err := recordLock(w.Store.Path(r.ID, "job.lock"))
	if err != nil {
		t.Fatal(err)
	}
	lock.Close()
}
