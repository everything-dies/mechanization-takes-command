package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func runDevCommand(args []string, stdout, stderr io.Writer) int {
	fsFlags := newFlagSet("dev", "Usage: mtc dev [--dir <dir>] [--interval <duration>] [--once] [--no-serve] [--dry-run]", stderr)
	dir := fsFlags.String("dir", ".", "working directory")
	interval := fsFlags.Duration("interval", 750*time.Millisecond, "polling interval")
	once := fsFlags.Bool("once", false, "run one generate+check+migrate cycle and exit")
	noServe := fsFlags.Bool("no-serve", false, "do not run cmd/host")
	dryRun := fsFlags.Bool("dry-run", false, "print planned steps cleanly without executing")

	if done, code := parseCommandFlags(fsFlags, args); done {
		if code == 0 {
			fsFlags.SetOutput(stdout)
			fsFlags.Usage()
		}
		return code
	}

	pollInterval := *interval
	if pollInterval <= 0 {
		pollInterval = 750 * time.Millisecond
	}

	d := &devLoop{
		dir:      *dir,
		interval: pollInterval,
		once:     *once,
		noServe:  *noServe,
		dryRun:   *dryRun,
		stdout:   stdout,
		stderr:   stderr,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return d.run(ctx)
}

type devLoop struct {
	stdout     io.Writer
	stderr     io.Writer
	hostCmd    *exec.Cmd
	hostCancel context.CancelFunc
	hostDone   chan struct{}
	dir        string
	lastFinger string
	interval   time.Duration
	once       bool
	noServe    bool
	dryRun     bool
}

func (d *devLoop) run(ctx context.Context) int {
	if d.once || d.dryRun {
		return d.cycle(ctx)
	}

	finger, _ := d.fingerprint()
	d.lastFinger = finger
	d.cycle(ctx)

	ticker := time.NewTicker(d.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			d.stopHost()
			return 0
		case <-ticker.C:
			nextFinger, changed := d.fingerprint()
			if changed {
				d.lastFinger = nextFinger
				d.cycle(ctx)
			}
		}
	}
}

func (d *devLoop) fingerprint() (string, bool) {
	var out strings.Builder

	walkFunc := func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			name := entry.Name()
			if name == ".git" || name == "vendor" || name == "node_modules" || name == ".mtc" {
				return filepath.SkipDir
			}
			return nil
		}

		name := entry.Name()
		if name == "zz_generated.go" || strings.HasSuffix(name, "_gen.go") {
			return nil
		}

		track := false
		if name == "feature.json" || name == "contracts.go" {
			track = true
		} else if strings.HasSuffix(name, ".sql") {
			rel, relErr := filepath.Rel(d.dir, path)
			if relErr == nil {
				rel = filepath.ToSlash(rel)
				if strings.HasPrefix(rel, "store/migrations/") || strings.HasPrefix(rel, "store/queries/") {
					track = true
				}
			}
		}

		if track {
			info, infoErr := entry.Info()
			if infoErr != nil {
				return infoErr
			}
			_, _ = fmt.Fprintf(&out, "%s:%d:%d\n", filepath.ToSlash(path), info.Size(), info.ModTime().UnixNano())
		}
		return nil
	}

	_ = filepath.WalkDir(d.dir, walkFunc)
	res := out.String()
	return res, res != d.lastFinger
}

func (d *devLoop) cycle(ctx context.Context) int {
	if !d.dryRun {
		d.stopHost()
	}

	_, _ = fmt.Fprintln(d.stdout, "[dev] Running go generate ./...")
	if !d.dryRun {
		cmd := exec.CommandContext(ctx, "go", "generate", "./...")
		cmd.Dir = d.dir
		cmd.Stdout = d.stdout
		cmd.Stderr = d.stderr
		if err := cmd.Run(); err != nil {
			_, _ = fmt.Fprintf(d.stderr, "[dev] go generate failed: %v\n", err)
			return 1
		}
	}

	_, _ = fmt.Fprintln(d.stdout, "[dev] Running mtc check --fail-on ERROR")
	if !d.dryRun {
		report, err := evaluateCheckGates(d.dir, "features", "ERROR")
		if err != nil {
			_, _ = fmt.Fprintf(d.stderr, "[dev] mtc check failed: %v\n", err)
			return 1
		}
		for _, g := range report.Gates {
			mark := "PASS"
			switch g.Status {
			case "fail":
				mark = "FAIL"
			case "skipped":
				mark = "SKIP"
			}
			_, _ = fmt.Fprintf(d.stdout, "[%s] %-11s %s\n", mark, g.Gate, g.Summary)
		}
		if !report.Passed {
			_, _ = fmt.Fprintln(d.stderr, "[dev] mtc check failed")
			return 2
		}
	}

	if os.Getenv("DATABASE_URL") != "" {
		migrateDir := filepath.Join(d.dir, "cmd", "migrate")
		if info, err := os.Stat(migrateDir); err == nil && info.IsDir() {
			_, _ = fmt.Fprintln(d.stdout, "[dev] Running go run ./cmd/migrate")
			if !d.dryRun {
				cmd := exec.CommandContext(ctx, "go", "run", "./cmd/migrate")
				cmd.Dir = d.dir
				cmd.Stdout = d.stdout
				cmd.Stderr = d.stderr
				if err := cmd.Run(); err != nil {
					_, _ = fmt.Fprintf(d.stderr, "[dev] migrate failed: %v\n", err)
					return 1
				}
			}
		}
	}

	if !d.noServe && !d.once {
		hostDir := filepath.Join(d.dir, "cmd", "host")
		if info, err := os.Stat(hostDir); err == nil && info.IsDir() {
			_, _ = fmt.Fprintln(d.stdout, "[dev] Running go run ./cmd/host")
			if !d.dryRun {
				hostCtx, cancel := context.WithCancel(ctx)
				cmd := exec.CommandContext(hostCtx, "go", "run", "./cmd/host")
				cmd.Dir = d.dir
				cmd.Stdout = d.stdout
				cmd.Stderr = d.stderr
				if err := cmd.Start(); err != nil {
					cancel()
					_, _ = fmt.Fprintf(d.stderr, "[dev] start host failed: %v\n", err)
					return 1
				}
				done := make(chan struct{})
				go func() {
					_ = cmd.Wait()
					close(done)
				}()
				d.hostCmd = cmd
				d.hostCancel = cancel
				d.hostDone = done
			}
		}
	}

	return 0
}

func (d *devLoop) stopHost() {
	if d.hostCmd != nil && d.hostCmd.Process != nil {
		_ = d.hostCmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-time.After(2 * time.Second):
			if d.hostCancel != nil {
				d.hostCancel()
			}
			_ = d.hostCmd.Process.Kill()
			if d.hostDone != nil {
				<-d.hostDone
			}
		case <-d.hostDone:
		}
	}
	if d.hostCancel != nil {
		d.hostCancel()
	}
	d.hostCmd = nil
	d.hostCancel = nil
	d.hostDone = nil
}
