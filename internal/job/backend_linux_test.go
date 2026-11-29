package job

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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

func TestStatusDuringStartDoesNotLoseTheJob(t *testing.T) {
	nativeManager(t)
	ctx := context.Background()
	launcher, err := exec.LookPath("systemd-run")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	entered := filepath.Join(bin, "entered")
	script := "#!/bin/sh\n: > '" + entered + "'\nsleep 1.5\nexec '" + launcher + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "systemd-run"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	w := worker(t, 1)
	r := request(t, "sh", "-c", "printf ran")
	started := make(chan error, 1)
	if _, err := w.Prepare(r); err != nil {
		t.Fatal(err)
	}
	go func() {
		_, err := w.Start(ctx, r.ID)
		started <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(entered); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the launcher did not run")
		}
		time.Sleep(10 * time.Millisecond)
	}
	rec, err := w.Status(ctx, r.ID)
	if err != nil || rec.State == "lost" {
		t.Fatalf("status during start: %+v %v", rec, err)
	}
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	rec = wait(t, func() (Record, error) { return w.Status(ctx, r.ID) }, "succeeded", "lost")
	b, _ := os.ReadFile(w.Store.Path(r.ID, "stdout"))
	if rec.State != "succeeded" || string(b) != "ran" {
		t.Fatalf("%+v %q", rec, b)
	}
}
