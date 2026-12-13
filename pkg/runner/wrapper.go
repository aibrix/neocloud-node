package runner

import (
	"strconv"
	"strings"

	"github.com/aibrix/neocloud-node/pkg/core"
)

// WrapContainerCommand wraps a container command and args in a POSIX /bin/sh
// launcher that reports Running and terminal exit-code status through the
// signed runner callback endpoint. Callers should invoke it only for
// restartPolicy: Never workloads with an explicit command on providers that do
// not expose container exit codes directly.
func WrapContainerCommand(config CloudInitConfig) ([]string, error) {
	if strings.TrimSpace(config.WorkloadID) == "" {
		return nil, &ConfigError{Code: "MissingWorkloadID", Message: "workload ID is required"}
	}
	if strings.TrimSpace(config.CallbackURL) == "" {
		return nil, &ConfigError{Code: "MissingCallbackURL", Message: "callback URL is required"}
	}
	if len(config.Request.Command) == 0 || strings.TrimSpace(config.Request.Command[0]) == "" {
		return nil, &ConfigError{Code: "InvalidCommand", Message: "container command is required for exit-code wrapper"}
	}

	argv := make([]string, 0, len(config.Request.Command)+len(config.Request.Args))
	for _, arg := range config.Request.Command {
		argv = append(argv, shellQuote(arg))
	}
	for _, arg := range config.Request.Args {
		argv = append(argv, shellQuote(arg))
	}

	workloadID := shellQuote(strconv.Quote(config.WorkloadID))
	runningPayloadFormat := shellQuote(`{"workloadID":%s,"phase":"Running","message":"container launcher started"}`)
	terminalPayloadFormat := shellQuote(`{"workloadID":%s,"phase":"%s","exitCode":%s}`)

	prereqCheck := "command -v curl >/dev/null 2>&1"
	if strings.TrimSpace(config.CallbackSecret) != "" {
		prereqCheck += " && command -v python3 >/dev/null 2>&1"
	}
	sendIfReady := func(cmd string) string {
		return "if " + prereqCheck + "; then " + cmd + " || true; else echo 'neocloud-node runner wrapper: missing curl or python3; skipping callback' >&2; fi"
	}

	script := strings.Join([]string{
		"set +e",
		sendIfReady(callbackCommand(config, "$(printf "+runningPayloadFormat+" "+workloadID+")")),
		strings.Join(argv, " "),
		"code=$?",
		`if [ "$code" -eq 0 ]; then phase=Succeeded; else phase=Failed; fi`,
		sendIfReady(callbackCommand(config, "$(printf "+terminalPayloadFormat+" "+workloadID+` "$phase" "$code")`)),
		"exit $code",
	}, "; ")

	return []string{"/bin/sh", "-c", script}, nil
}

// SupportsExitCodeWrapper reports whether a workload request is eligible for
// the shell exit-code callback wrapper on container providers like Vast.ai.
// Only restartPolicy: Never (or empty default) with an explicit command is
// wrapped so Always serving workloads and OnFailure in-place retries are not
// terminated prematurely.
func SupportsExitCodeWrapper(request core.WorkloadRequest) bool {
	if len(request.Command) == 0 || strings.TrimSpace(request.Command[0]) == "" {
		return false
	}
	switch strings.TrimSpace(request.RestartPolicy) {
	case "", string(core.RestartPolicyNever):
		return true
	default:
		return false
	}
}
