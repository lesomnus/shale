package cli

import (
	"bytes"
	"context"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/cfg"

	"github.com/lesomnus/shale/cmd"
)

// load is `cfg.Load`, but that a variable the configuration file itself
// names, `${env:SHALE_ROSTER_ADDR}`, is not reported as one nothing reads.
//
// The loader reports every SHALE_ variable that is no field's, which is how
// a mistyped one is found, and does not count the ones it has just read
// through the file's references. The compose file passes two that way, and
// every command said of both that nothing read them.
func load(l *cfg.Loader[cmd.Config], except ...*xli.Command) xli.Handler {
	next := cfg.Load(l, except...)

	return xli.Handle(func(ctx context.Context, self *xli.Command, rest xli.Next) error {
		w := self.ErrWriter
		if w == nil {
			w = os.Stderr
		}
		self.ErrWriter = &unreadFilter{Writer: w, names: func() map[string]bool {
			s := l.Current()
			if s == nil || s.Path == "" {
				return nil
			}
			b, err := os.ReadFile(s.Path)
			if err != nil {
				return nil
			}

			return envRefs(b)
		}}

		return next.Handle(ctx, self, func(ctx context.Context) error {
			self.ErrWriter = w

			return rest(ctx)
		})
	})
}

const unreadMark = " is set and nothing reads it"

// unreadFilter drops the loader's line for each variable of names. The
// loader writes one line at a time.
type unreadFilter struct {
	io.Writer
	names func() map[string]bool
}

func (w *unreadFilter) Write(b []byte) (int, error) {
	if i := bytes.Index(b, []byte(unreadMark)); i >= 0 {
		name := string(b[bytes.LastIndexByte(b[:i], ' ')+1 : i])
		if w.names()[name] {
			return len(b), nil
		}
	}

	return w.Writer.Write(b)
}

// `$$` is a dollar sign, so what follows one is no reference.
var envRef = regexp.MustCompile(`\$\$|\$\{env:([A-Za-z_][A-Za-z0-9_]*)`)

// envRefs are the variables a configuration file names, outside the lines
// that are comments.
func envRefs(file []byte) map[string]bool {
	out := map[string]bool{}
	for _, line := range strings.Split(string(file), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		for _, m := range envRef.FindAllStringSubmatch(line, -1) {
			if m[1] != "" {
				out[m[1]] = true
			}
		}
	}

	return out
}
