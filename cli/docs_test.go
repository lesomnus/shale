package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/arg"
	"github.com/lesomnus/xli/flg"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/payday/slug"

	"github.com/lesomnus/shale/cmd"
)

// The commands the documents tell somebody to type are typed here (§32), at
// the command line a process has. A command that reaches an API reaches one
// that answers nothing: what is checked is that the line is read, down to
// the reference and the request it makes, and not what the control plane
// says to it. `login --password @acme/admin`, which took the person for the
// password, a bare alias where an identifier or an `@alias` goes, a flag
// after the arguments and a request with a field that is not there were all
// in the documents once, and each is what somebody types first.
//
// A document writes what to fill in as `<node>`, and here it is filled in:
// an identifier of the kind the word names, `<alias>` a bare alias, `<t>` a
// moment. A synopsis, `shale node ls|pending|get`, is held to its commands
// being there.

// notTyped are the lines that are no command as they stand, by what they
// begin with, and why.
var notTyped = map[string]string{
	"shale lamina reschedule ...": "the rest of the line above it",
}

type docLine struct {
	at   string
	text string
}

func TestDocumentedCommandsAreTheCommandLines(t *testing.T) {
	isolate(t)

	var lines []docLine
	root := ".."
	for _, dir := range []string{"README.md", "docs", "deploy"} {
		require.NoError(t, filepath.WalkDir(filepath.Join(root, dir), func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(p, ".md") {
				return err
			}
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			name, _ := filepath.Rel(root, p)
			lines = append(lines, docCommands(name, string(b))...)

			return nil
		}))
	}
	// Fewer means the extraction stopped finding them.
	require.Greater(t, len(lines), 150, "commands found in the documents")

	for path, h := range verbs {
		lines = append(lines, docLine{"cli/verbs.go: " + path, h.example})
	}
	used := map[string]bool{}
	todo := make(chan docLine)
	var wg sync.WaitGroup
	for range 8 {
		cli := newDocCli(t)
		wg.Go(func() {
			for v := range todo {
				for _, args := range docArgs(v.text) {
					if err := cli.typed(args); err != nil {
						t.Errorf("%s:\n  %s\n  as %q\n  %v", v.at, v.text, args, err)
					}
				}
			}
		})
	}
	for _, v := range lines {
		if why, ok := skipped(v.text); ok {
			used[why] = true
			continue
		}
		todo <- v
	}
	close(todo)
	wg.Wait()
	for _, why := range notTyped {
		require.True(t, used[why], "notTyped: no document has it: %s", why)
	}
}

// What the check is worth: each of these was in a document.
func TestACommandNobodyCanTypeIsFound(t *testing.T) {
	isolate(t)
	cli := newDocCli(t)
	for _, line := range []string{
		`shale login --password @acme/admin`,
		`shale node adopt <alias>`,
		`shale producer adopt <producer> '{"set":{"alias":"<set>"}}'`,
		`shale lamina reschedule <lamina> --expired <t> --reason <text>`,
		`shale address-policy get @dns -o protojson`,
		`shale holder set-password @acme/admin`,
		`shale holder ls|set-password`,
		`shale --addr https://10.1.2.74:30400 --cluster-addr https://10.1.2.74:30400 set ls`,
	} {
		bad := false
		for _, args := range docArgs(line) {
			bad = bad || cli.typed(args) != nil
		}
		require.True(t, bad, line)
	}
}

func TestEveryCustomVerbHasHelp(t *testing.T) {
	for path := range custom {
		h := verbs[path]
		require.NotEmpty(t, h.brief, path)
		require.NotEmpty(t, h.long, path)
		require.True(t, strings.HasPrefix(h.example, "shale "+strings.Replace(path, "/", " ", 1)), path)
	}
	for path := range verbs {
		require.Contains(t, custom, path)
	}
}

func skipped(line string) (string, bool) {
	for prefix, why := range notTyped {
		if strings.HasPrefix(line, prefix) {
			return why, true
		}
	}

	return "", false
}

// docCli types a line at the command line, against an API that answers
// every call with an empty message.
type docCli struct {
	addr  string
	calls atomic.Int64
}

func newDocCli(t *testing.T) *docCli {
	v := &docCli{}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	g := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, s grpc.ServerStream) error {
		v.calls.Add(1)

		return s.SendMsg(&emptypb.Empty{})
	}))
	go func() { _ = g.Serve(l) }()
	t.Cleanup(g.Stop)
	v.addr = "http://" + l.Addr().String()

	// Waiting for a round that nothing will run.
	wait := gcWait
	gcWait = 0
	t.Cleanup(func() { gcWait = wait })

	return v
}

// apart are the commands that do something to this machine, or go on until
// they are stopped: their line is read, and nothing of them is run.
var apart = map[string]bool{
	"init": true, "serve": true, "login": true, "logout": true, "camera": true, "config": true, "version": true,
}

func (v *docCli) typed(args []string) error {
	// As it is written first, with nothing run. The root's flags are the
	// deployment's in the document, so they are left out of what is run.
	var line []string
	var c cmd.Config
	x := Cmd(&c)
	x.Handler = xli.RequireSubcommand()
	flags := map[string]string{}
	stub(x, func(self *xli.Command) error {
		path := self.Tree()
		for _, name := range []string{"addr", "cluster-addr"} {
			flags[name], _ = flg.Find[string](self, name)
		}
		if len(path) > 1 && path[1].Name == "login" {
			return loginLine(self)
		}

		return nil
	})
	if err := v.run(x, args); err != nil {
		return err
	}
	if flags["addr"] != "" && flags["addr"] == flags["cluster-addr"] {
		return errors.New("one address for two APIs")
	}

	for i := 0; i < len(args); i++ {
		if !strings.HasPrefix(args[i], "-") {
			line = args[i:]
			break
		}
		if !strings.Contains(args[i], "=") {
			i++ // every flag of the root's takes a value
		}
	}
	if len(line) == 0 || line[len(line)-1] == "--help" || apart[line[0]] || (line[0] == "producer" && len(line) > 1 && (line[1] == "scan" || line[1] == "probe" || line[1] == "push")) {
		return nil
	}

	// What reads a file of the reader's before it calls.
	for _, w := range line {
		if w == "--file" || w == "--material-file" {
			return nil
		}
	}

	c = cmd.Config{}
	calls := v.calls.Load()
	err := v.run(Cmd(&c), append([]string{"--config=", "--as=@acme/admin", "--addr=" + v.addr, "--cluster-addr=" + v.addr}, line...))
	// Past the call, it is the answer that has nothing in it; and a file a
	// line names is the reader's to have.
	if v.calls.Load() > calls || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		return errors.New("nothing was called")
	}

	return err
}

func (v *docCli) run(x *xli.Command, args []string) error {
	x.ReadCloser = io.NopCloser(strings.NewReader("{}"))
	x.Writer = io.Discard
	x.ErrWriter = io.Discard

	return x.Run(context.Background(), args)
}

func stub(x *xli.Command, f func(self *xli.Command) error) {
	for _, sub := range x.Commands {
		if len(sub.Commands) == 0 {
			sub.Handler = xli.OnRun(func(_ context.Context, self *xli.Command, _ xli.Next) error { return f(self) })
		} else if sub.Handler != nil {
			sub.Handler = xli.RequireSubcommand()
		}
		stub(sub, f)
	}
}

func loginLine(self *xli.Command) error {
	if v, _ := flg.Find[bool](self, "sso"); v {
		return nil
	}
	who, _ := arg.Get[string](self, "WHO")
	s, err := slug.Parse(who)
	if err != nil {
		return fmt.Errorf("WHO: %w", err)
	}
	if s.Tenant() == "" {
		return errors.New("WHO: a person is @tenant/alias")
	}

	return nil
}

var (
	docFence = regexp.MustCompile("^\\s*(```+)")
	docSpan  = regexp.MustCompile("(?s)`(shale [^`]+)`")
	// A shale of a line's own, at a prompt, in a container, as another
	// user or in a `$(`.
	docStart = regexp.MustCompile(`^\s*(?:\$ |[A-Z_]+=\$\(|sudo (?:-u shale )?|docker compose exec shale )*(?:\./)?shale (.*)$`)
)

// docCommands are the lines of a document's fenced blocks that run shale,
// each put back on one line, and the commands its prose quotes with
// something after them to read.
func docCommands(name, text string) []docLine {
	var out []docLine
	var prose []string
	lines := strings.Split(text, "\n")
	fenced := false
	for i := 0; i < len(lines); i++ {
		if docFence.MatchString(lines[i]) {
			fenced = !fenced
			prose = append(prose, "")
			continue
		}
		if !fenced {
			prose = append(prose, lines[i])
			continue
		}
		prose = append(prose, "")
		m := docStart.FindStringSubmatch(lines[i])
		if m == nil || strings.HasPrefix(m[1], "→") {
			continue
		}
		at, line := i+1, m[1]
		for i+1 < len(lines) && !docFence.MatchString(lines[i+1]) {
			if strings.HasSuffix(line, `\`) {
				line = strings.TrimSuffix(line, `\`)
			} else if _, open := shellWords(line); !open {
				break
			}
			i++
			line += " " + strings.TrimSpace(lines[i])
		}
		out = append(out, docLine{fmt.Sprintf("%s:%d", name, at), "shale " + line})
	}
	all := strings.Join(prose, "\n")
	for _, m := range docSpan.FindAllStringSubmatchIndex(all, -1) {
		line := strings.Join(strings.Fields(all[m[2]:m[3]]), " ")
		// Quoted by its name alone, a command is being talked about.
		if strings.ContainsAny(line, "<@{") {
			out = append(out, docLine{fmt.Sprintf("%s:%d", name, 1+strings.Count(all[:m[2]], "\n")), line})
		}
	}

	return out
}

// shellWords are the words of one command, up to its comment, a pipe or a
// redirection; open says a quote was left so.
func shellWords(line string) (out []string, open bool) {
	var b strings.Builder
	var quote rune
	in := false
	rs := []rune(line)
	for i := 0; i < len(rs); i++ {
		r := rs[i]
		switch {
		case quote == '\'' && r != '\'', quote == '"' && r != '"' && r != '\\':
			b.WriteRune(r)
		case quote == '"' && r == '\\', quote == 0 && r == '\\':
			if i++; i < len(rs) {
				b.WriteRune(rs[i])
				in = true
			}
		case quote != 0:
			quote = 0
		case r == '\'' || r == '"':
			quote, in = r, true
		case r == ' ' || r == '\t':
			if in {
				out = append(out, b.String())
				b.Reset()
			}
			in = false
		case r == '#' && !in, r == '|' && !in, r == '&', r == ';', r == ')', r == '>' && !in, r == '→':
			return ended(out, &b, in), false
		case r == '<' && !in && (i+1 == len(rs) || rs[i+1] == ' '):
			return out, false
		default:
			b.WriteRune(r)
			in = true
		}
	}

	return ended(out, &b, in), quote != 0
}

func ended(out []string, b *strings.Builder, in bool) []string {
	if in {
		return append(out, b.String())
	}

	return out
}

var (
	docHole = regexp.MustCompile(`<([a-zA-Z][a-zA-Z -]*)>`)
	docUuid = regexp.MustCompile(`\b([A-Z]+)_UUID\b`)
	docAt   = regexp.MustCompile(`"\.\.\."|"\$V"|\$V\b`)
)

// docKinds are the words the documents use for a row that are not the name
// of its entity.
var docKinds = map[string]string{
	"person": "Holder", "job": "CameraJob", "network": "CameraNetwork", "binding": "CameraBinding",
	"camera-device": "CameraDevice", "policy": "CameraPolicy", "assignment": "CameraAssignment", "worker": "CameraWorker",
}

func docId(word string) string {
	name := docKinds[strings.ToLower(word)]
	if name == "" {
		name = strings.ToUpper(word[:1]) + strings.ToLower(word[1:])
	}
	d, ok := pdid.Lookup("shale." + name)
	if !ok {
		return ""
	}

	return pdid.New(d).String()
}

// docArgs is what the shell would hand shale for a line of a document, its
// holes filled in; several for a synopsis, one for each of its commands.
func docArgs(line string) [][]string {
	const when = "2026-11-09T12:00:00Z"
	moments := 0
	camera := strings.Contains(line, " camera-")
	fill := func(s string) string {
		// An `@` or a `/` before a hole says that an alias goes in it.
		var b strings.Builder
		at := 0
		for _, m := range docHole.FindAllStringSubmatchIndex(s, -1) {
			b.WriteString(s[at:m[0]])
			at = m[1]
			word := s[m[2]:m[3]]
			named := m[0] > 0 && strings.ContainsAny(s[m[0]-1:m[0]], "@/-")
			if camera && word == "device" {
				word = "camera-device"
			}
			switch id := docId(word); {
			case word == "t" || strings.HasPrefix(word, "date"):
				// Each after the one before, as a range is.
				moments++
				b.WriteString(time.Date(2026, 11, 9, moments, 0, 0, 0, time.UTC).Format(time.RFC3339))
			case named || id == "":
				b.WriteString("x")
			default:
				b.WriteString(id)
			}
		}
		b.WriteString(s[at:])
		s = docUuid.ReplaceAllStringFunc(b.String(), func(v string) string {
			word := strings.TrimSuffix(v, "_UUID")
			if camera && word == "DEVICE" {
				word = "camera-device"
			}

			return docId(word)
		})
		s = strings.ReplaceAll(s, `:n,`, `:5,`)
		s = strings.ReplaceAll(s, `{...}`, `{}`)

		return docAt.ReplaceAllStringFunc(s, func(v string) string {
			if strings.HasPrefix(v, `"`) {
				return `"` + when + `"`
			}

			return when
		})
	}

	words, _ := shellWords(line)
	words = words[1:]
	var out []string
	for _, w := range words {
		// `[--flag]` is an option, here taken; `a|b` a choice, here the
		// first, unless it is of the command. No request is a list.
		if strings.HasPrefix(w, "[") || (strings.HasSuffix(w, "]") && !strings.Contains(w, "{")) {
			w = strings.TrimSuffix(strings.TrimPrefix(w, "["), "]")
		}
		if !strings.Contains(w, "{") {
			if head, _, ok := strings.Cut(w, "|"); ok && strings.HasPrefix(w, "-") {
				w = head
			}
		}
		if w == "-" || !strings.HasPrefix(w, "<") || !strings.Contains(w, "|") {
			out = append(out, fill(w))
			continue
		}
		out = append(out, fill(w[:strings.Index(w, "|")]))
	}

	for i, w := range out {
		if i > 2 || !strings.Contains(w, "|") || strings.ContainsAny(w, `{"`) {
			continue
		}
		var all [][]string
		for _, verb := range strings.Split(w, "|") {
			all = append(all, append(append([]string{}, out[:i]...), verb, "--help"))
		}

		return all
	}

	return [][]string{out}
}
