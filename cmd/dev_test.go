package cmd_test

import (
	"testing"

	"github.com/lesomnus/shale/cli"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
)

// devConfig is development mode under a temporary directory, naming a
// roster that nothing in these tests reaches: Shale runs none of its own,
// and dials the one it names only when somebody is asked about.
func devConfig(t *testing.T) *cmd.Config {
	t.Helper()
	c := &cmd.Config{}
	cli.ApplyDev(c, t.TempDir())
	c.Auth.Roster = identity.Config{Addr: "127.0.0.1:1", Insecure: true, Key: "rt_unreached"}

	return c
}
