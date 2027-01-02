package agent

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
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
// Closing a pipe must unblock pending I/O. After Wait returns, the SDK
// reads until the final frame, EOF, cancellation or a two-second drain
// limit. A launcher relaying stdout must finish within that interval.
// Stop and any remaining Wait share a ten-second cleanup deadline.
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
	exited := make(chan struct{})
	return Process{Stdin: input, Stdout: output, Wait: func() error {
		defer close(exited)
		return cmd.Wait()
	}, Stop: func() error {
		err := stopGroup(cmd)
		if errors.Is(err, os.ErrProcessDone) {
			return nil
		}
		if runtime.GOOS == "darwin" {
			return localStopError(err, exited)
		}
		return err
	}}, nil
}

func localStopError(err error, exited <-chan struct{}) error {
	// Darwin can report EPERM for a process group containing only a
	// zombie. Only suppress it once Wait has reaped the leader.
	if errors.Is(err, syscall.EPERM) {
		select {
		case <-exited:
			return nil
		case <-time.After(150 * time.Millisecond):
		}
	}
	return err
}

func (w Worker) execute(ctx context.Context, binary string, args, env []string, run func(stream) error) error {
	turn, cleanup := w.executeTurn(ctx, binary, args, env, nil, run)
	return withCleanup(turn, cleanup)
}

func withCleanup(turn, cleanup error) error {
	if cleanup != nil {
		return errors.Join(turn, cleanup)
	}
	return turn
}

// Finish cleanup before returning, but let the factory record the turn's
// outcome independently of a sandbox teardown failure.
func (w Worker) executeTurn(ctx context.Context, binary string, args, env []string, started func(time.Time), run func(stream) error) (error, error) {
	if err := ctx.Err(); err != nil {
		return err, nil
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
			return ctx.Err(), nil
		}
		return turnError(fmt.Errorf("agent: start worker: %w", err), ProcessExit), nil
	}
	startedAt := time.Now().UTC()
	if proc.Stdin == nil || proc.Stdout == nil || proc.Stop == nil || proc.Wait == nil {
		if proc.Stdin != nil {
			proc.Stdin.Close()
		}
		if proc.Stdout != nil {
			proc.Stdout.Close()
		}
		err := errors.New("agent: incomplete worker process")
		if proc.Stop != nil {
			exited := make(chan struct{})
			if proc.Wait != nil {
				go func() { _ = proc.Wait(); close(exited) }()
			} else {
				close(exited)
			}
			err = errors.Join(err, stopProcess(proc.Stop, exited))
		}
		return turnError(err, ProcessExit), nil
	}
	closeInput := sync.OnceFunc(func() { proc.Stdin.Close() })
	closeOutput := sync.OnceFunc(func() { proc.Stdout.Close() })
	closePipes := func() { closeOutput(); closeInput() }
	interrupt := context.AfterFunc(ctx, closePipes)
	defer interrupt()

	exited, done := make(chan struct{}), make(chan struct{})
	defer close(done)
	var waitErr error
	go func() {
		waitErr = proc.Wait()
		close(exited)
		// The CLI can exit before a relay delivers its last frame, or
		// leave a descendant holding a pipe open indefinitely.
		select {
		case <-done:
		case <-time.After(drainLimit):
			closePipes()
		}
	}()
	if started != nil {
		started(startedAt)
	}
	lines := bufio.NewScanner(proc.Stdout)
	lines.Buffer(make([]byte, 64<<10), maxFrame)
	input := &protocolInput{writer: proc.Stdin, closeOutput: closeOutput}
	if err = ctx.Err(); err == nil {
		err = run(stream{ctx, input, lines})
	}
	if input.timer != nil {
		input.timer.Stop()
	}
	// Decide the outcome before cleanup. Cancellation may have unblocked
	// an unfinished read, but cannot supersede a terminal provider frame.
	var failure *TurnError
	if err != nil && !errors.As(err, &failure) {
		if ctx.Err() != nil {
			err = ctx.Err()
		} else if input.err != nil {
			err = errors.Join(input.err, errWorkerClosed)
		}
	}
	closeInput()
	if err == nil {
		select {
		case <-ctx.Done():
		case <-exited:
		case <-time.After(5 * time.Second):
		}
	}
	closeOutput()
	cleanup := stopProcess(proc.Stop, exited)
	if errors.Is(err, errWorkerClosed) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) || errors.Is(err, syscall.EPIPE) {
		select {
		case <-exited:
			if waitErr != nil {
				err = errors.Join(err, waitErr)
			}
		default:
		}
		err = turnError(err, ProcessExit)
	}
	return turnError(err, Other), cleanup
}

var errWorkerRunning = errors.New("agent: worker may still be running")

const drainLimit = 2 * time.Second

// A broken stdin can race a final provider error on stdout. Leave the
// protocol reader in control, stop writing, and bound the remaining read.
type protocolInput struct {
	writer      io.Writer
	closeOutput func()
	timer       *time.Timer
	err         error
}

func (p *protocolInput) Write(data []byte) (int, error) {
	if p.err == nil {
		n, err := p.writer.Write(data)
		if err == nil && n == len(data) {
			return n, nil
		}
		if err == nil {
			err = io.ErrShortWrite
		}
		p.err = err
		p.timer = time.AfterFunc(drainLimit, p.closeOutput)
	}
	return len(data), nil
}

func stopProcess(stop func() error, exited <-chan struct{}) error {
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	limit := time.NewTimer(10 * time.Second)
	defer limit.Stop()
	var err error
	select {
	case err = <-stopped:
	case <-limit.C:
		return fmt.Errorf("Stop timed out: %w", errWorkerRunning)
	}
	if err != nil {
		err = fmt.Errorf("Stop failed: %w: %w", err, errWorkerRunning)
	}
	select {
	case <-exited:
		return err
	case <-limit.C:
		return errors.Join(err, fmt.Errorf("Wait timed out: %w", errWorkerRunning))
	}
}
