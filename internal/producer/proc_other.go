//go:build !unix

package producer

import (
	"os/exec"
	"time"
)

// extraFiles says a process can be given files beside its standard ones,
// which the live output is (split.go).
const extraFiles = false

// stopGracefully is a kill where there are no process groups to interrupt.
func stopGracefully(cmd *exec.Cmd, interrupt bool, grace time.Duration) (done func()) {
	cmd.WaitDelay = grace

	return func() {}
}
