package vk

import (
	"context"
	"errors"

	"github.com/aibrix/neocloud-node/pkg/core"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// runInContainer mirrors containerLogs: it resolves the live Pod and binding
// the same way, then hands the streams to the selected provider executor.
// The returned error is passed through unwrapped so that a provider's
// *core.ExecExitError survives Virtual Kubelet's type assertion and kubectl
// reports the remote exit code.
func (p *Provider) runInContainer(ctx context.Context, namespace, podName, containerName string, cmd []string, attach api.AttachIO) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(cmd) == 0 {
		return errdefs.InvalidInput("exec requires a command")
	}
	pod := p.getCachedPod(podKey(namespace, podName))
	if p.podClient != nil {
		current, err := p.podClient.Pods(namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		pod = current
	}
	if pod == nil || pod.UID == "" || pod.Spec.NodeName != p.nodeName {
		return errdefs.NotFound("pod does not belong to this virtual node")
	}
	if len(pod.Spec.Containers) != 1 {
		return errdefs.InvalidInput("exec requires exactly one supported container")
	}
	if containerName == "" {
		containerName = pod.Spec.Containers[0].Name
	}
	if containerName != pod.Spec.Containers[0].Name {
		return errdefs.InvalidInput("unknown container")
	}
	binding, err := p.store.GetByWorkloadUID(ctx, namespace, string(pod.UID))
	if errors.Is(err, core.ErrBindingNotFound) {
		return errdefs.NotFound("pod binding not found")
	}
	if err != nil {
		return err
	}
	if binding.Namespace != namespace || binding.WorkloadUID != string(pod.UID) || binding.RemoteID == "" || binding.Phase == core.BindingDeleted || binding.Deleting {
		return errdefs.NotFound("pod has no running remote resource")
	}
	if core.FindCondition(binding.Conditions, core.ConditionRemoteCleanedUp) != nil {
		return errdefs.NotFound("remote resource cleanup has started; exec is no longer available")
	}
	selected := binding.Placement.Provider
	if selected == "" {
		selected = binding.Request.Provider
	}
	executor := p.executors[selected]
	if executor == nil {
		return unsupportedMethod("exec for selected provider")
	}
	opts := core.ExecOptions{
		Command: cmd,
		Stdout:  attach.Stdout(),
		Stderr:  attach.Stderr(),
		TTY:     attach.TTY(),
	}
	if stdin := attach.Stdin(); stdin != nil {
		opts.Stdin = stdin
	}
	if attach.TTY() {
		if resize := attach.Resize(); resize != nil {
			converted := make(chan core.TerminalSize)
			// The goroutine owns the channel close; ctx is canceled when the
			// exec handler returns, bounding the goroutine's lifetime.
			go func() {
				defer close(converted)
				for {
					select {
					case size, ok := <-resize:
						if !ok {
							return
						}
						select {
						case converted <- core.TerminalSize{Width: size.Width, Height: size.Height}:
						case <-ctx.Done():
							return
						}
					case <-ctx.Done():
						return
					}
				}
			}()
			opts.Resize = converted
		}
	}
	return executor.Exec(ctx, core.ExecTarget{
		Namespace:     namespace,
		WorkloadUID:   string(pod.UID),
		RemoteID:      binding.RemoteID,
		ContainerName: containerName,
	}, opts)
}
