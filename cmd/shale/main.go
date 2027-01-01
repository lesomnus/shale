// Command shale is a payday app.
//
// What to read first is `cmd/serve.go`: it is the stack, written out, and it is
// the whole of what this app says to stand up a served, migrated, walled
// server. `cli` is the command line over it, and is a package of its own so
// that what only a process needs -- the database engine, the migration engine
// -- is not linked into a sandbox that needs neither.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/lesomnus/payday/pdcmd"

	"github.com/lesomnus/shale/cli"
	"github.com/lesomnus/shale/cmd"
)

func main() {
	// SIGTERM is how systemd, Docker and Kubernetes ask a process to stop:
	// it ends as Ctrl-C does, so a producer ends its captures gracefully
	// (§38.3) and a role closes what it holds.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c cmd.Config
	if err := cli.Cmd(&c).Run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "shale:", err)
		os.Exit(pdcmd.ExitCode(err))
	}
}
