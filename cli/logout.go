package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/lesomnus/xli"

	"github.com/lesomnus/shale/cmd"
)

// NewCmdLogout is `shale logout`: whatever sign-in is kept here goes,
// however it was made (§33.1).
func NewCmdLogout(c *cmd.Config) *xli.Command {
	return &xli.Command{
		Name:  "logout",
		Brief: "sign out: forget the sessions kept here, and revoke the issuer's login",
		Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
			return logout(ctx, c, self)
		}),
	}
}

// logout removes the sessions a password sign-in kept, for the tenant API
// and the cluster API as configured, and the login `--sso` kept, which the
// issuer is asked to revoke. What is kept here goes first and whatever a
// server says, so nobody stays signed in because one is down.
//
// The control plane is not told of a password session: it is sealed into
// its cookie and the server keeps none of it, so there is nothing there to
// end (§33.1). A copy taken of it is ended by signing the person out
// everywhere at roster.
func logout(ctx context.Context, c *cmd.Config, out io.Writer) error {
	kept := false
	for _, cluster := range []bool{false, true} {
		addr := apiAddr(c, cluster)
		p, err := sessionFile(addr)
		if err != nil {
			return err
		}
		if err := os.Remove(p); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		kept = true
		fmt.Fprintf(out, "signed out of %s\n", addr)
	}

	file, err := loginFile(c)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(file); errors.Is(err, os.ErrNotExist) {
		if !kept {
			fmt.Fprintln(out, "not signed in")
		}

		return nil
	} else if err != nil {
		return err
	}

	// The issuer is the control plane's to name, so one that does not
	// answer leaves the login here to be removed and nobody to tell.
	t, err := terminalOf(c)(ctx)
	if err != nil {
		if rerr := os.Remove(file); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			return rerr
		}
		fmt.Fprintf(out, "signed out here; the issuer was not told (%v), and the sign-in lasts there until it expires\n", err)

		return nil
	}
	revoked, err := t.Logout(ctx)
	if err != nil {
		return err
	}
	if revoked {
		fmt.Fprintln(out, "signed out at the issuer")
	} else {
		fmt.Fprintln(out, "signed out here; the issuer was not told, and the sign-in lasts there until it expires")
	}

	return nil
}
