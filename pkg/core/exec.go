package core

import (
	"context"
	"fmt"
	"io"
)

// ExecTarget is resolved from the current Pod UID and its durable binding.
type ExecTarget struct{ Namespace, WorkloadUID, RemoteID, ContainerName string }

// TerminalSize carries the attached client's terminal dimensions.
type TerminalSize struct{ Width, Height uint16 }

// ExecOptions carries the streams exactly as the kubectl client attached them.
// Stdin is nil when the client did not attach standard input. Stdout and Stderr
// are always set; with TTY the SSH protocol merges stderr into stdout and
// providers ignore Stderr. Resize is nil unless TTY is set.
type ExecOptions struct {
	Command []string
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	TTY     bool
	Resize  <-chan TerminalSize
}

// ProviderExecutor is optional; lifecycle-only adapters need not implement it.
type ProviderExecutor interface {
	Exec(context.Context, ExecTarget, ExecOptions) error
}

// ExecExitError reports a remote command that ran and exited non-zero.
// Virtual Kubelet's exec handler type-asserts the returned error against
// k8s.io/utils/exec.ExitError, so it must be returned unwrapped: wrapping it
// hides the exit code from kubectl.
type ExecExitError struct{ Code int }

func (e *ExecExitError) Error() string {
	return fmt.Sprintf("command terminated with exit code %d", e.Code)
}

// Exited reports that the command ran to completion, as k8s.io/utils/exec expects.
func (e *ExecExitError) Exited() bool { return true }

// ExitStatus returns the command's exit code, as k8s.io/utils/exec expects.
func (e *ExecExitError) ExitStatus() int { return e.Code }
