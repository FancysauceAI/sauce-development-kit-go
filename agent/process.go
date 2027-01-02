package agent

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Command is the complete worker invocation. Args excludes Program.
// Env replaces the inherited environment and can contain secrets.
type Command struct {
	Program, Dir string
	Args         []string
	Env          []string `json:"-"`
}

// Process owns a started worker. Wait must reap the leader independently
// of pipe reads. Stop must terminate the whole sandbox, even after Wait.
// The SDK calls each once. Stop and pipe closes may overlap Wait and I/O.
type Process struct {
	Stdin      io.WriteCloser
	Stdout     io.ReadCloser
	Wait, Stop func() error
}

func startLocal(ctx context.Context, c Command) (Process, error) {
	cmd := exec.CommandContext(ctx, c.Program, c.Args...)
	prepareProcess(cmd)
	cmd.Dir, cmd.Env = c.Dir, c.Env
	// Own both pipes. Cmd.Wait would close StdoutPipe before the reader
	// could drain a final frame from a fast-exiting worker.
	in, input, err := os.Pipe()
	if err != nil {
		return Process{}, err
	}
	defer in.Close()
	output, out, err := os.Pipe()
	if err != nil {
		input.Close()
		return Process{}, err
	}
	defer out.Close()
	cmd.Stdin, cmd.Stdout = in, out
	if err := cmd.Start(); err != nil {
		input.Close()
		output.Close()
		return Process{}, err
	}
	return Process{Stdin: input, Stdout: output, Wait: cmd.Wait, Stop: func() error { return stopGroup(cmd) }}, nil
}

func (w Worker) execute(ctx context.Context, binary string, args, env []string, run func(stream) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.Executable != "" {
		binary = w.Executable
	}
	start := w.Start
	if start == nil {
		start = startLocal
	}
	// Environ applies os/exec's last-value-wins semantics before handoff.
	cmd := exec.Cmd{Env: w.environment(env)}
	proc, err := start(ctx, Command{Program: binary, Dir: w.Dir, Args: args, Env: cmd.Environ()})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return turnError(fmt.Errorf("agent: start worker: %w", err), ProcessExit)
	}
	if proc.Stdin == nil || proc.Stdout == nil || proc.Stop == nil || proc.Wait == nil {
		if proc.Stdin != nil {
			proc.Stdin.Close()
		}
		if proc.Stdout != nil {
			proc.Stdout.Close()
		}
		if proc.Stop != nil {
			_ = proc.Stop()
		}
		return turnError(errors.New("agent: incomplete worker process"), ProcessExit)
	}
	closeInput := sync.OnceFunc(func() { proc.Stdin.Close() })
	closeOutput := sync.OnceFunc(func() { proc.Stdout.Close() })
	stop := sync.OnceFunc(func() { _ = proc.Stop() })
	interrupt := context.AfterFunc(ctx, func() { closeOutput(); closeInput(); stop() })
	defer interrupt()
	exited, done := make(chan struct{}), make(chan struct{})
	defer close(done)
	var waitErr error
	go func() {
		waitErr = proc.Wait()
		close(exited)
		// A descendant can keep either pipe open after the CLI dies.
		select {
		case <-done:
		case <-time.After(250 * time.Millisecond):
			closeOutput()
			closeInput()
		}
	}()
	lines := bufio.NewScanner(proc.Stdout)
	lines.Buffer(make([]byte, 64<<10), maxFrame)
	if err = ctx.Err(); err == nil {
		err = run(stream{ctx, proc.Stdin, lines})
	}
	closeInput()
	if err == nil {
		select {
		case <-ctx.Done():
		case <-exited:
		case <-time.After(300 * time.Millisecond):
		}
	}
	closeOutput()
	stop()
	<-exited
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, errWorkerClosed) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) || errors.Is(err, syscall.EPIPE) {
		if waitErr != nil {
			err = errors.Join(err, waitErr)
		}
		return turnError(err, ProcessExit)
	}
	return turnError(err, Other)
}
