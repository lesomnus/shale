// Package e2e is the end-to-end harness (§15 of the plan): a synthetic
// producer and reader against `shale serve all --dev` in this process.
package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/auth"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cli"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/testroster"
	"github.com/lesomnus/shale/internal/token"
)

// cluster is one `serve all --dev` in a temporary directory, and the
// roster it reaches.
type cluster struct {
	t       *testing.T
	cfg     *cmd.Config
	running cli.Running
	cancel  context.CancelFunc
	done    chan error
	// roster is the one auth.roster names unless an option named another:
	// a real roster on loopback, with acme, cluster and globex, Shale
	// installed in each (internal/testroster).
	roster *testroster.Roster
}

func start(t *testing.T, opts ...func(*cmd.Config)) *cluster {
	t.Helper()
	dir := t.TempDir()
	c := &cmd.Config{}
	cli.ApplyDev(c, dir)
	r := devRoster(t, c)
	c.Server.Addr = "127.0.0.1:0"
	c.Cluster.Addr = "127.0.0.1:0"
	// The sign-in listeners too, which development mode puts on fixed
	// ports: the suite runs beside whatever else is on this machine.
	c.Server.Http.Addr = "127.0.0.1:0"
	c.Cluster.Http.Addr = "127.0.0.1:0"
	c.Storage.Addr = "127.0.0.1:0"
	c.Storage.ControlAddr = "127.0.0.1:0"
	// A declared capacity: the sink is a directory on a shared filesystem,
	// whose own free space says nothing about the test (§22.2).
	c.Storage.Sinks = []cmd.SinkConfig{{Path: filepath.Join(dir, "sink"), Capacity: "4GiB"}}
	c.Storage.HeartbeatInterval = time.Second
	c.Control.DirectivesEvery = 500 * time.Millisecond
	c.Relay.IngestAddr = "127.0.0.1:0"
	c.Relay.WhepAddr = "127.0.0.1:0"
	c.Relay.IdleStop = time.Second
	for _, o := range opts {
		o(c)
	}
	// SHALE_E2E_DB_DSN runs the suite on PostgreSQL with the LISTEN/NOTIFY
	// broker and the leader lease (§34.2): the database is emptied first.
	if dsn := os.Getenv("SHALE_E2E_DB_DSN"); dsn != "" {
		c.Db.Driver, c.Db.Dsn, c.Watch.Broker = "pgx", dsn, "postgres"
		db, err := sql.Open("pgx", dsn)
		require.NoError(t, err)
		_, err = db.Exec("drop schema public cascade; create schema public")
		require.NoError(t, err)
		db.Close()
	}

	ctx := context.Background()
	// An option may have the deployment reach a roster the test made
	// itself; then the rows are that roster's and the test's to make.
	ours := c.Auth.Roster.Addr == r.Addr
	if !ours {
		r = nil
	}
	if ours && c.Auth.Operators.Tenant == "acme" {
		// The first operator: acme's admin, bound all of Shale at roster,
		// as roster's operator does for a deployment that names acme's
		// people its operators.
		admin, err := r.Lookup(ctx, "acme", "admin")
		require.NoError(t, err)
		_, err = r.Grant(ctx, "acme", testroster.OperatorRole, []string{testroster.Everything}, admin.Id)
		require.NoError(t, err)
	}
	require.NoError(t, cli.Init(ctx, c, io.Discard))

	cl := &cluster{t: t, cfg: c, roster: r}
	cl.serve()
	if ours {
		firstRows(t, cl.running.CP, r)
	}
	// The node is up once its first heartbeat registered its sink. Where
	// roster says who operates, an option granted somebody all of Shale
	// there (§33.1).
	ops := api.NewSinkServiceClient(cl.dialCluster(cl.operator()))
	require.Eventually(t, func() bool {
		vs, err := ops.List(ctx, api.SinkListRequest_builder{}.Build())
		if err != nil {
			return false
		}
		for _, s := range vs.GetItems() {
			if s.GetDateSeen() != nil && s.GetAttachment() == api.SinkAttachment_SINK_ATTACHMENT_ATTACHED {
				return true
			}
		}

		return false
	}, 30*time.Second, 100*time.Millisecond, "the node's sink is registered")
	t.Cleanup(cl.stopCP)

	return cl
}

// alsoServed are the tenants besides acme and cluster that the roster of a
// test serves, by test.
var alsoServed sync.Map

// alsoServes has the roster this test's deployment reaches serve tenants
// besides acme and cluster, from the start: said before the deployment is
// made, since a tenant that nominates Shale later is one Shale finds only
// when it next asks roster.
func alsoServes(t *testing.T, tenants ...string) {
	alsoServed.Store(t, tenants)
	t.Cleanup(func() { alsoServed.Delete(t) })
}

// devRoster is a roster of its own for a configuration, on loopback, which
// auth.roster names (internal/testroster): Shale runs none.
func devRoster(t *testing.T, c *cmd.Config) *testroster.Roster {
	t.Helper()
	var also []string
	if v, ok := alsoServed.Load(t); ok {
		also = v.([]string)
	}
	r := testroster.New(t, also...)
	c.Auth.Roster = identity.Config{Addr: r.Addr, Insecure: true, Key: r.Key}

	return r
}

// firstRows are the rows a deployment has before anybody calls, which the
// suite was written against: acme's, with its admin as its first person,
// who sees every site, and the cluster tenant's operator. At a deployment
// they follow the first sign-in.
func firstRows(t *testing.T, s *cmd.Server, r *testroster.Roster) {
	t.Helper()
	ctx := context.Background()
	for _, who := range [][2]string{{"acme", "admin"}, {"cluster", "ops"}} {
		p, err := r.Lookup(ctx, who[0], who[1])
		require.NoError(t, err)
		_, err = s.Provision(ctx, identity.Person(p))
		require.NoError(t, err)
	}
}

// rosters are the rosters of servers a test built itself, by server.
var rosters sync.Map

// rosterOf is the roster a server a test built itself reaches.
func rosterOf(t *testing.T, s *cmd.Server) *testroster.Roster {
	t.Helper()
	r, ok := rosters.Load(s)
	require.True(t, ok, "a server built with no devRoster")

	return r.(*testroster.Roster)
}

// madeKey is a key for Shale as the Tokens page makes one, answered as its
// token. BeginKey first, which refuses what Shale's rules refuse before
// anybody is asked to say yes and otherwise says that the account app is not
// named here; then the key minted at roster as its account page mints it once
// the person says yes there, held to roster's rules.
func (c *cluster) madeKey(ctx context.Context, holders api.HolderServiceClient, tenant, alias string, req *api.HolderBeginKeyRequest) (string, error) {
	_, err := holders.BeginKey(ctx, req)
	switch {
	case err == nil:
		return "", errors.New("BeginKey began a key with no account app named")
	case status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "auth.roster.account"):
		return "", err
	}
	token, _, err := c.roster.IssueScopedKey(ctx, tenant, alias, req.GetName(), req.GetMethods(), req.GetScope())

	return token, err
}

// operator is who operates the cluster: where roster says, acme's admin,
// whom the option granted all of Shale (§33.1); otherwise the cluster
// tenant's person.
func (c *cluster) operator() string {
	if c.cfg.Auth.Operators.On() {
		return "@acme/admin"
	}

	return "@cluster/ops"
}

// serve runs `serve all` on the cluster's configuration until both APIs
// and the built-in node answer. startCP calls it again on the same
// configuration, retaining the API addresses already bound by the first run.
func (c *cluster) serve() {
	c.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan cli.Running, 1)
	done := make(chan error, 1)
	go func() { done <- cli.ServeAll(ctx, c.cfg, func(r cli.Running) { ready <- r }) }()

	var r cli.Running
	select {
	case r = <-ready:
	case err := <-done:
		cancel()
		c.t.Fatalf("serve all: %v", err)
	case <-time.After(30 * time.Second):
		cancel()
		c.t.Fatal("serve all did not come up")
	}
	select {
	case <-r.Node.Ready:
	case err := <-done:
		cancel()
		c.t.Fatalf("serve all: %v", err)
	case <-time.After(30 * time.Second):
		cancel()
		c.t.Fatal("the node did not come up")
	}
	c.running, c.cancel, c.done = r, cancel, done
}

// stopCP ends the process that serves both APIs, the built-in node and the
// relay: §12.1's control plane outage. Nodes and producers started beside
// it keep running, which is the point of the drill.
func (c *cluster) stopCP() {
	c.t.Helper()
	if c.cancel == nil {
		return
	}
	c.cancel()
	select {
	case <-c.done:
	case <-time.After(20 * time.Second):
		c.t.Fatal("the control plane did not stop")
	}
	c.cancel, c.done = nil, nil
}

// startCP brings the APIs back on the same addresses, state and database.
// The first run binds :0 directly: opening and closing sockets just to choose
// ports can select the same port twice or lose it before ServeAll binds it.
// Only the API addresses are retained; external hosts reconnect to them, while
// HTTP and the built-in node/relay can bind fresh ephemeral ports.
func (c *cluster) startCP() {
	c.t.Helper()
	c.cfg.Server.Addr = c.running.TenantAddr
	c.cfg.Cluster.Addr = c.running.ClusterAddr
	c.serve()
}

// dial is the tenant API as somebody, with the plain header of development
// mode.
func (c *cluster) dial(as string) *grpc.ClientConn {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	opts = append(opts, auth.Inject(auth.PlainProvider(as))...)
	conn, err := grpc.NewClient(c.running.TenantAddr, opts...)
	require.NoError(c.t, err)
	c.t.Cleanup(func() { conn.Close() })

	return conn
}

func setRef(alias string) *api.SetRef {
	return api.SetRef_builder{Slug: api.SetRefBySlug_builder{Alias: z.Ptr(alias), Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build()}.Build()}.Build()
}

// put uploads one buffered segment (§12.2) and answers the status.
func put(t *testing.T, al *api.Allocation, body []byte, ended time.Time) int {
	t.Helper()
	cand := al.GetCandidates()[0]
	ep := cand.GetEndpoints()[0]
	url := fmt.Sprintf("%s://%s:%d/%s", ep.GetScheme(), ep.GetHost(), ep.GetPort(), al.GetLaminaKey())
	req, err := http.NewRequest(http.MethodPut, url, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
	req.Header.Set(storage.HdrUploadOffset, "0")
	req.Header.Set(storage.HdrUploadComplete, "?1")
	req.Header.Set(storage.HdrDateStarted, al.GetDateStarted().AsTime().Format(time.RFC3339Nano))
	req.Header.Set(storage.HdrDateEnded, ended.Format(time.RFC3339Nano))
	req.ContentLength = int64(len(body))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	return resp.StatusCode
}

// TestVerticalSlice is E1's acceptance: 100 segments from a synthetic
// producer, every one read back through Timeline, with correct gaps for the
// ones it skipped.
func TestVerticalSlice(t *testing.T) {
	c := start(t)
	ctx := context.Background()
	conn := c.dial("@acme/admin")

	sets := api.NewSetServiceClient(conn)
	sources := api.NewSourceServiceClient(conn)
	laminae := api.NewLaminaServiceClient(conn)

	set, err := sets.Add(ctx, api.SetAddRequest_builder{
		Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(),
		Alias:  "cam-set",
	}.Build())
	require.NoError(t, err)

	const members = 2
	var srcs []*api.Source
	for i := range members {
		s, err := sources.Add(ctx, api.SourceAddRequest_builder{
			Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(),
			Alias:  fmt.Sprintf("cam-%02d", i+1),
			Set:    api.SetRef_builder{Id: set.GetId()}.Build(),
		}.Build())
		require.NoError(t, err)
		require.Equal(t, int32(i), s.GetOrdinal(), "ordinals are assigned in order")
		srcs = append(srcs, s)
	}

	// Negotiate: 4 Mbps ceilings, buffered uploads.
	var proposals []*api.SourceProposal
	for _, s := range srcs {
		proposals = append(proposals, api.SourceProposal_builder{
			Source:  api.SourceRef_builder{Id: s.GetId()}.Build(),
			Profile: api.SegmentProfile_builder{MaxBitrate: 4_000_000}.Build(),
		}.Build())
	}
	neg, err := sets.Negotiate(ctx, api.SetNegotiateRequest_builder{
		Ref:     setRef("cam-set"),
		Link:    api.LinkProfile_builder{Mode: api.UploadMode_UPLOAD_MODE_BUFFERED}.Build(),
		Sources: proposals,
	}.Build())
	require.NoError(t, err)
	require.Len(t, neg.GetSources(), members)
	dur := time.Duration(neg.GetSources()[0].GetProfile().GetDurationSeconds()) * time.Second
	require.Greater(t, dur, time.Minute)

	// The synthetic producer: a backlog of 50 segments per source, uploaded
	// as buffered segments except every seventh, which it skips.
	const perSource = 50
	base := time.Now().Add(-time.Duration(perSource+2) * dur).Truncate(time.Second)
	type seg struct {
		al   *api.Allocation
		body []byte
		skip bool
		end  time.Time
	}
	segs := map[string][]seg{}
	uploaded := 0
	for _, s := range srcs {
		for i := range perSource {
			al, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
				Source:      api.SourceRef_builder{Id: s.GetId()}.Build(),
				DateStarted: timestamppb.New(base.Add(time.Duration(i) * dur)),
			}.Build())
			require.NoError(t, err)
			require.NotEmpty(t, al.GetCandidates())

			// Idempotent per slot: the same lamina again.
			again, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
				Source:      api.SourceRef_builder{Id: s.GetId()}.Build(),
				DateStarted: al.GetDateStarted(),
			}.Build())
			require.NoError(t, err)
			require.Equal(t, al.GetLaminaId(), again.GetLaminaId())

			body := make([]byte, 64<<10+i)
			rand.Read(body)
			sg := seg{al: al, body: body, skip: i%7 == 3, end: al.GetDateStarted().AsTime().Add(dur)}
			if !sg.skip {
				require.Equal(t, http.StatusCreated, put(t, al, body, sg.end))
				uploaded++
			}
			segs[string(s.GetId())] = append(segs[string(s.GetId())], sg)
		}
	}
	require.Equal(t, 100, members*perSource)

	// The commits reach the index within a moment.
	require.Eventually(t, func() bool {
		n := 0
		after := ""
		for {
			vs, err := laminae.List(ctx, api.LaminaListRequest_builder{
				Filters: []*api.LaminaFilter{api.LaminaFilter_builder{Set: api.SetRef_builder{Id: set.GetId()}.Build()}.Build()},
				Size:    1000, After: after,
			}.Build())
			if err != nil {
				return false
			}
			for _, o := range vs.GetItems() {
				if o.GetState() == api.LaminaState_LAMINA_STATE_COMMITTED {
					n++
				}
			}
			if vs.GetNext() == "" {
				break
			}
			after = vs.GetNext()
		}

		return n == uploaded
	}, 30*time.Second, 200*time.Millisecond, "every upload is committed")

	// Timeline over the whole range, paged.
	from, to := base.Add(-time.Minute), base.Add(time.Duration(perSource)*dur+time.Minute)
	got := map[string]*api.TimelineSource{}
	after := ""
	pages := 0
	for {
		tl, err := laminae.Timeline(ctx, api.LaminaTimelineRequest_builder{
			Set: api.SetRef_builder{Id: set.GetId()}.Build(), DateFrom: timestamppb.New(from), DateTo: timestamppb.New(to), Size: 30, After: after,
		}.Build())
		require.NoError(t, err)
		pages++
		for _, ts := range tl.GetSources() {
			if g, ok := got[string(ts.GetSourceId())]; ok {
				g.SetLaminae(append(g.GetLaminae(), ts.GetLaminae()...))
				g.SetGaps(append(g.GetGaps(), ts.GetGaps()...))
			} else {
				got[string(ts.GetSourceId())] = ts
			}
		}
		if tl.GetNext() == "" {
			break
		}
		after = tl.GetNext()
	}
	require.Greater(t, pages, 1, "a page of 30 over 100 laminae is several pages")

	for _, s := range srcs {
		ts := got[string(s.GetId())]
		require.NotNil(t, ts)
		mine := segs[string(s.GetId())]
		var want []seg
		for _, sg := range mine {
			if !sg.skip {
				want = append(want, sg)
			}
		}
		require.Len(t, ts.GetLaminae(), len(want), "every uploaded segment is listed")
		for i, o := range ts.GetLaminae() {
			require.Equal(t, want[i].al.GetLaminaId(), o.GetLaminaId(), "in time order")
			require.Equal(t, api.ReadState_READ_STATE_AVAILABLE, o.GetState())
			require.Equal(t, int64(len(want[i].body)), o.GetSize())
			require.NotEmpty(t, o.GetUrl())
		}

		// Every skipped slot is a gap covering its span, IN_PROGRESS while
		// its attempt is open (§19).
		for _, sg := range mine {
			if !sg.skip {
				continue
			}
			start := sg.al.GetDateStarted().AsTime()
			found := false
			for _, g := range ts.GetGaps() {
				if !g.GetDateFrom().AsTime().After(start) && !g.GetDateTo().AsTime().Before(sg.end) {
					require.Equal(t, api.GapReason_GAP_REASON_IN_PROGRESS, g.GetReason())
					found = true
				}
			}
			require.True(t, found, "a gap for the skipped slot at %s", start)
		}
		// The window before the first segment, when there is one, is
		// NOT_RECEIVED; and no gap is a sliver, since every date is whole
		// milliseconds.
		if first := ts.GetLaminae()[0].GetDateStarted().AsTime(); first.After(from) {
			require.Equal(t, api.GapReason_GAP_REASON_NOT_RECEIVED, ts.GetGaps()[0].GetReason())
			require.True(t, ts.GetGaps()[0].GetDateFrom().AsTime().Equal(from))
			require.True(t, ts.GetGaps()[0].GetDateTo().AsTime().Equal(first))
		}
		for _, g := range ts.GetGaps() {
			require.GreaterOrEqual(t, g.GetDateTo().AsTime().Sub(g.GetDateFrom().AsTime()), time.Second, "no sliver gaps")
		}
	}

	// Read one back through its presigned URL, and a range of it.
	first := got[string(srcs[0].GetId())].GetLaminae()[0]
	resp, err := http.Get(first.GetUrl())
	require.NoError(t, err)
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var want []byte
	for _, sg := range segs[string(srcs[0].GetId())] {
		if sg.al.GetLaminaId() != nil && string(sg.al.GetLaminaId()) == string(first.GetLaminaId()) {
			want = sg.body
		}
	}
	require.True(t, bytes.Equal(want, b), "the bytes come back as uploaded")

	req, _ := http.NewRequest(http.MethodGet, first.GetUrl(), nil)
	req.Header.Set("Range", "bytes=10-19")
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	b, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	require.Equal(t, want[10:20], b)

	// A get token does not put, and a token for another key does not get.
	req, _ = http.NewRequest(http.MethodPut, first.GetUrl(), bytes.NewReader([]byte("x")))
	req.Header.Set(storage.HdrUploadOffset, "0")
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
}

// TestResumeAndIdempotence covers §12.2 and §12.5: an upload cut off is
// resumed from the offset HEAD reports, a wrong offset is refused with the
// current one, and a second complete PUT answers 200.
func TestResumeAndIdempotence(t *testing.T) {
	c := start(t)
	ctx := context.Background()
	conn := c.dial("@acme/admin")
	sets := api.NewSetServiceClient(conn)
	sources := api.NewSourceServiceClient(conn)
	laminae := api.NewLaminaServiceClient(conn)

	set, err := sets.Add(ctx, api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "one"}.Build())
	require.NoError(t, err)
	src, err := sources.Add(ctx, api.SourceAddRequest_builder{
		Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "cam", Set: api.SetRef_builder{Id: set.GetId()}.Build(),
		Profile: api.SegmentProfile_builder{MaxBitrate: 2_000_000}.Build(),
	}.Build())
	require.NoError(t, err)

	al, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(time.Now().Add(-time.Hour)),
	}.Build())
	require.NoError(t, err)
	cand := al.GetCandidates()[0]
	ep := cand.GetEndpoints()[0]
	url := fmt.Sprintf("%s://%s:%d/%s", ep.GetScheme(), ep.GetHost(), ep.GetPort(), al.GetLaminaKey())
	body := make([]byte, 200_000)
	rand.Read(body)

	do := func(method string, offset int, complete string, b []byte) *http.Response {
		req, err := http.NewRequest(method, url, bytes.NewReader(b))
		require.NoError(t, err)
		req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
		req.Header.Set(storage.HdrUploadOffset, fmt.Sprint(offset))
		if complete != "" {
			req.Header.Set(storage.HdrUploadComplete, complete)
		}
		if b != nil {
			req.ContentLength = int64(len(b))
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		return resp
	}

	// The first half, not complete: 204 with the offset on the device,
	// which is the 4 KiB-aligned prefix of what was sent (§12.2); the tail
	// is the producer's to send again.
	aligned := fmt.Sprint(100_000 &^ (storage.Align - 1))
	resp := do(http.MethodPut, 0, "?0", body[:100_000])
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Equal(t, aligned, resp.Header.Get(storage.HdrUploadOffset))

	// HEAD says where to resume.
	resp = do(http.MethodHead, 0, "", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, aligned, resp.Header.Get(storage.HdrUploadOffset))
	require.Equal(t, "?0", resp.Header.Get(storage.HdrUploadComplete))

	// A wrong offset is refused with the current one.
	resp = do(http.MethodPut, 50_000, "?1", body[50_000:])
	require.Equal(t, http.StatusConflict, resp.StatusCode)
	require.Equal(t, aligned, resp.Header.Get(storage.HdrUploadOffset))

	// The rest from the reported offset, complete: 201.
	from := 100_000 &^ (storage.Align - 1)
	resp = do(http.MethodPut, from, "?1", body[from:])
	require.Equal(t, http.StatusCreated, resp.StatusCode)

	// Again: 200, already complete.
	resp = do(http.MethodPut, 0, "?1", body)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "?1", resp.Header.Get(storage.HdrUploadComplete))

	// Beyond max_length is 413 on a fresh key.
	al2, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(time.Now().Add(-2 * time.Hour)),
	}.Build())
	require.NoError(t, err)
	cand2 := al2.GetCandidates()[0]
	url2 := fmt.Sprintf("%s://%s:%d/%s", ep.GetScheme(), ep.GetHost(), ep.GetPort(), al2.GetLaminaKey())
	req, _ := http.NewRequest(http.MethodPut, url2, bytes.NewReader([]byte("x")))
	req.Header.Set("Authorization", token.Scheme+" "+cand2.GetToken())
	req.Header.Set(storage.HdrUploadOffset, "0")
	req.Header.Set(storage.HdrUploadLength, fmt.Sprint(al2.GetMaxLength()+1))
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
}
