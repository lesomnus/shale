// Package k8s_test runs against the cluster two-disks.sh makes, and is
// skipped without one.
package k8s_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/token"
)

// TestTwoDisksRollingUpgrade is #129's acceptance (§22.2, §34.5) on two
// labeled nodes of two disks each.
//
//   - Two disks, two sinks: each node has two sinks on two devices, and
//     placement puts laminae on all four.
//   - A rolling upgrade to another image, under reads and uploads: at no
//     moment are laminae of both nodes unreadable, every segment is stored,
//     an upload the restart came in the middle of goes on from its offset,
//     and afterwards every lamina is read back whole.
//   - The sinks come back as themselves: the same rows of the same nodes and
//     devices, attached, none added; and after a restart with nothing being
//     written, each sink's scan finds exactly the laminae the index has there.
//   - A node the control plane has not heard since its restart holds the
//     update.
func TestTwoDisksRollingUpgrade(t *testing.T) {
	c := connect(t)
	ctx := c.ctx

	// ---- two disks, two sinks.
	var before inventory
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		v, err := c.inventory()
		require.NoError(t, err)
		require.Len(t, v.nodes, 2)
		require.Len(t, v.sinks, 4)
		before = v
	}, time.Minute, time.Second, "two nodes with two sinks each")
	perNode, devices := map[string]int{}, map[string]bool{}
	for id, s := range before.sinks {
		require.Equal(t, api.SinkAttachment_SINK_ATTACHMENT_ATTACHED, s.attachment, "sink %s", id)
		require.Empty(t, s.shares, "sink %s", id)
		perNode[s.node]++
		devices[s.device] = true
		t.Logf("sink %s: node %s, %s, device %s", id, s.node, s.path, before.devices[s.device])
	}
	require.Len(t, perNode, 2)
	for n, k := range perNode {
		require.Equal(t, 2, k, "sinks of node %s", n)
	}
	require.Len(t, devices, 4, "a device for each disk")
	require.Len(t, before.devices, 4)

	c.setUp()
	const slots = 8
	for range slots {
		for _, src := range c.sources {
			require.NoError(t, c.store(src))
		}
	}
	baseline := c.awaitStored()
	on := bySink(baseline)
	t.Logf("%d laminae: %v", len(baseline), on)
	require.Len(t, on, 4, "placement spread them over both disks of both nodes")
	c.readAll(baseline)

	// ---- an image upgrade, under reads and uploads, with an upload on each
	// node that began before it.
	held := []*heldUpload{}
	for n := range perNode {
		held = append(held, c.hold(n))
	}
	stopWriting := c.keepStoring()
	c.roll(baseline, before, "set", "image", "ds/shale-storage", "storage="+c.nextImage)
	for _, h := range held {
		c.finish(h)
	}
	k := stopWriting()
	t.Logf("%d laminae stored during the upgrade", k)
	require.NotZero(t, k)
	for _, p := range c.pods() {
		require.Equal(t, c.nextImage, p.image, "pod %s", p.name)
	}
	c.same(before)
	all := c.awaitStored()
	require.Len(t, all, len(baseline)+k+len(held))
	c.readAll(all)

	// ---- and a restart with nothing being written: what the scan of each
	// sink finds is what the index has there, to the lamina.
	c.roll(all, before, "rollout", "restart", "ds/shale-storage")
	c.same(before)
	want := bySink(all)
	scans := c.scans()
	require.Len(t, scans, 4)
	for id := range before.sinks {
		require.Equal(t, scan{complete: want[id]}, scans[id], "the scan of sink %s", id)
	}
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		v, err := c.inventory()
		require.NoError(t, err)
		for id, s := range v.sinks {
			require.EqualValues(t, want[id], s.laminae, "what the node reports of sink %s", id)
		}
	}, time.Minute, time.Second)
	all = c.awaitStored()
	c.readAll(all)

	c.waitsForTheControlPlane(all, before)
	require.NoError(t, ctx.Err())
}

// waitsForTheControlPlane restarts the nodes with the cluster API away: the
// update stops at the first of them, whose port is open but whom the CP has
// not heard, and leaves the other alone until the API is back. A probe of the
// port alone would take both, one after the other.
func (c *cluster) waitsForTheControlPlane(vs map[string]lamina, inv inventory) {
	c.t.Helper()
	c.kubectl("scale", "deploy/shale-cluster", "--replicas=0")
	c.kubectl("wait", "--for=delete", "pod", "-l", "app=shale-cluster", "--timeout=60s")
	old := c.pods()
	c.kubectl("rollout", "restart", "ds/shale-storage")
	var fresh string
	require.Eventually(c.t, func() bool {
		for _, l := range strings.Fields(c.kubectl("get", "pods", "-l", "app=shale-storage", "--field-selector=status.phase=Running", "-o",
			`jsonpath={.items[*].metadata.name}`)) {
			if !slices.ContainsFunc(old, func(p pod) bool { return p.name == l }) {
				fresh = l
			}
		}

		return fresh != ""
	}, time.Minute, 200*time.Millisecond, "the first node restarts")
	// It serves, on the certificate and the keys it kept (§12.1): every
	// lamina of both nodes is there for who holds its URL, and stays there
	// for several times what the probe takes to pass.
	require.Eventually(c.t, func() bool {
		for _, l := range vs {
			if c.read(l) != nil {
				return false
			}
		}

		return true
	}, 30*time.Second, 200*time.Millisecond, "the restarted node serves without the control plane")
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		c.readAll(vs)
	}
	now := c.pods()
	kept := slices.DeleteFunc(slices.Clone(old), func(p pod) bool { return !slices.Contains(now, p) })
	require.Len(c.t, kept, 1, "one node was restarted, and the other waits for it")
	require.Equal(c.t, "false", c.kubectl("get", "pod", fresh, "-o", "jsonpath={.status.containerStatuses[0].ready}"))
	c.t.Logf("without a control plane the update waits at %s", fresh)

	c.kubectl("scale", "deploy/shale-cluster", "--replicas=2")
	c.kubectl("rollout", "status", "deploy/shale-cluster", "--timeout=120s")
	c.kubectl("rollout", "status", "ds/shale-storage", "--timeout=120s")
	require.NotContains(c.t, c.pods(), kept[0], "the update went on")
	c.operate()
	c.same(inv)
	c.readAll(c.awaitStored())
}

// ---- the cluster ---------------------------------------------------------

type cluster struct {
	t         *testing.T
	ctx       context.Context
	nextImage string
	http      *http.Client
	// dial signs in to a service at its sign-in listener, and answers its
	// gRPC; host is a cluster node's address, for the NodePorts.
	dial func(service, tenant, web, addr string) *grpc.ClientConn
	host string

	nodes    api.NodeServiceClient
	sinks    api.SinkServiceClient
	devices  api.DeviceServiceClient
	sets     api.SetServiceClient
	srcs     api.SourceServiceClient
	laminae  api.LaminaServiceClient
	set      *api.SetRef
	sources  []*api.Source
	from     time.Time
	duration time.Duration

	mu sync.Mutex
	// slot is the next segment of each source, and sums what was stored, by
	// lamina.
	slot map[string]int
	sums map[string][32]byte
}

func (c *cluster) kubectl(args ...string) string {
	c.t.Helper()
	out, err := exec.CommandContext(c.ctx, "kubectl", append([]string{"-n", "shale"}, args...)...).Output()
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		c.t.Fatalf("kubectl %s: %v: %s", strings.Join(args, " "), err, ee.Stderr)
	}
	require.NoError(c.t, err)

	return strings.TrimSpace(string(out))
}

// connect signs in to both APIs as the README has a person do: the tenant
// API on its NodePort, and the cluster API's gRPC, which has none, through a
// port-forward.
func connect(t *testing.T) *cluster {
	roster, next := os.Getenv("SHALE_K8S_ROSTER"), os.Getenv("SHALE_K8S_NEXT_IMAGE")
	if roster == "" || next == "" {
		t.Skip("no cluster: run deploy/k8s/test/two-disks.sh")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 14*time.Minute)
	t.Cleanup(cancel)
	c := &cluster{t: t, ctx: ctx, nextImage: next, slot: map[string]int{}, sums: map[string][32]byte{}}

	ca, err := base64.StdEncoding.DecodeString(c.kubectl("get", "secret", "shale-control", "-o", `jsonpath={.data.ca\.crt}`))
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(ca))
	// The nodes are dialed as their laminae's URLs name them, on a new
	// connection each time, as another reader would be.
	c.http = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}, DisableKeepAlives: true}}

	c.host = c.kubectl("get", "nodes", "-l", "node-role.kubernetes.io/control-plane", "-o", `jsonpath={.items[0].status.addresses[?(@.type=="InternalIP")].address}`)
	c.dial = func(service, tenant, web, addr string) *grpc.ClientConn {
		cfg := &tls.Config{RootCAs: pool, ServerName: service + ".shale.svc"}
		pw, err := os.ReadFile(filepath.Join(roster, tenant+".pw"))
		require.NoError(t, err)
		body, _ := json.Marshal(map[string]string{"tenant": tenant, "alias": "admin", "password": strings.TrimSpace(string(pw))})
		hc := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}
		resp, err := hc.Post("https://"+web+"/session", "application/json", bytes.NewReader(body))
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Less(t, resp.StatusCode, 300, "sign-in at %s", service)
		require.NotEmpty(t, resp.Cookies())
		cookie := resp.Cookies()[0].Name + "=" + resp.Cookies()[0].Value

		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)),
			grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				return invoke(metadata.AppendToOutgoingContext(ctx, "cookie", cookie), method, req, reply, cc, opts...)
			}))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })

		return conn
	}
	c.operate()
	admin := c.dial("shale-control", "acme", c.host+":30402", c.host+":30400")
	c.sets, c.srcs, c.laminae = api.NewSetServiceClient(admin), api.NewSourceServiceClient(admin), api.NewLaminaServiceClient(admin)

	return c
}

// operate reaches the cluster API as its operator: again after its pods were
// replaced, since a port-forward is to one of them.
func (c *cluster) operate() {
	ops := c.dial("shale-cluster", "cluster", c.host+":30403", c.forward("svc/shale-cluster", "7401"))
	c.nodes, c.sinks, c.devices = api.NewNodeServiceClient(ops), api.NewSinkServiceClient(ops), api.NewDeviceServiceClient(ops)
}

// forward is a port-forward for the length of the test, at the address it
// answers.
func (c *cluster) forward(to, port string) string {
	cmd := exec.CommandContext(c.ctx, "kubectl", "-n", "shale", "port-forward", to, ":"+port)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	require.NoError(c.t, err)
	require.NoError(c.t, cmd.Start())
	c.t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	line, err := bufio.NewReader(out).ReadString('\n')
	require.NoError(c.t, err)
	m := regexp.MustCompile(`from (127\.0\.0\.1:\d+)`).FindStringSubmatch(line)
	require.NotNil(c.t, m, "%q", line)

	return m[1]
}

type pod struct{ name, image, node string }

func (c *cluster) pods() []pod {
	var vs []pod
	for _, l := range strings.Split(c.kubectl("get", "pods", "-l", "app=shale-storage", "-o",
		`jsonpath={range .items[*]}{.metadata.name} {.spec.containers[0].image} {.spec.nodeName}{"\n"}{end}`), "\n") {
		if f := strings.Fields(l); len(f) == 3 {
			vs = append(vs, pod{f[0], f[1], f[2]})
		}
	}
	require.Len(c.t, vs, 2, "a pod on each labeled node")

	return vs
}

type scan struct{ complete, open, damaged int }

// scans are what the nodes' logs say their startup scans found, by sink.
func (c *cluster) scans() map[string]scan {
	vs := map[string]scan{}
	field := func(l, k string) string {
		m := regexp.MustCompile(`\b` + k + `=(\S+)`).FindStringSubmatch(l)
		require.NotNil(c.t, m, "%s in %q", k, l)

		return m[1]
	}
	for _, p := range c.pods() {
		for _, l := range strings.Split(c.kubectl("logs", p.name), "\n") {
			if !strings.Contains(l, "scan done") {
				continue
			}
			var s scan
			for k, v := range map[string]*int{"complete": &s.complete, "open": &s.open, "damaged": &s.damaged} {
				_, err := fmt.Sscan(field(l, k), v)
				require.NoError(c.t, err)
			}
			vs[field(l, "sink")] = s
		}
	}

	return vs
}

// ---- what the control plane has ------------------------------------------

type sinkRow struct {
	node, device, path string
	attachment         api.SinkAttachment
	laminae            int64
	shares             string
}

// inventory is every row of the hosts' side: nodes, sinks, and devices by
// their hardware identity.
type inventory struct {
	nodes   map[string]string // state and hardware identity
	sinks   map[string]sinkRow
	devices map[string]string
}

func (c *cluster) inventory() (inventory, error) {
	v := inventory{nodes: map[string]string{}, sinks: map[string]sinkRow{}, devices: map[string]string{}}
	ns, err := c.nodes.List(c.ctx, api.NodeListRequest_builder{}.Build())
	if err != nil {
		return v, err
	}
	for _, n := range ns.GetItems() {
		v.nodes[idOf(n.GetId())] = n.GetState().String() + " " + n.GetHardwareId()
	}
	ds, err := c.devices.List(c.ctx, api.DeviceListRequest_builder{}.Build())
	if err != nil {
		return v, err
	}
	for _, d := range ds.GetItems() {
		v.devices[idOf(d.GetId())] = d.GetHardwareId()
	}
	ss, err := c.sinks.List(c.ctx, api.SinkListRequest_builder{}.Build())
	if err != nil {
		return v, err
	}
	for _, s := range ss.GetItems() {
		r := sinkRow{
			node: idOf(s.GetNode().GetId()), device: idOf(s.GetDevice().GetId()), path: s.GetPath(),
			attachment: s.GetAttachment(), laminae: s.GetLaminae(),
		}
		for _, w := range s.GetWarnings() {
			if strings.Contains(w, "share") {
				r.shares = w
			}
		}
		v.sinks[idOf(s.GetId())] = r
	}

	return v, nil
}

// same is that the rows are those there were: every node, device and sink as
// it was, attached where it was, and none beside them.
func (c *cluster) same(before inventory) {
	c.t.Helper()
	now, err := c.inventory()
	require.NoError(c.t, err)
	for _, v := range []inventory{before, now} {
		for id, s := range v.sinks {
			s.laminae = 0
			v.sinks[id] = s
		}
	}
	require.Equal(c.t, before, now)
}

// ---- laminae -------------------------------------------------------------

// setUp makes a set of four sources, one for each sink: the set's spread
// puts its members on different ones (§11).
func (c *cluster) setUp() {
	acme := api.TenantRef_builder{Alias: z.Ptr("acme")}.Build()
	set, err := c.sets.Add(c.ctx, api.SetAddRequest_builder{Tenant: acme, Alias: "line"}.Build())
	require.NoError(c.t, err)
	ref := api.SetRef_builder{Id: set.GetId()}.Build()
	c.set = ref
	var proposals []*api.SourceProposal
	for i := range 4 {
		src, err := c.srcs.Add(c.ctx, api.SourceAddRequest_builder{Tenant: acme, Alias: fmt.Sprintf("cam-%d", i), Set: ref}.Build())
		require.NoError(c.t, err)
		c.sources = append(c.sources, src)
		proposals = append(proposals, api.SourceProposal_builder{
			Source: api.SourceRef_builder{Id: src.GetId()}.Build(), Profile: api.SegmentProfile_builder{MaxBitrate: 4_000_000}.Build(),
		}.Build())
	}
	neg, err := c.sets.Negotiate(c.ctx, api.SetNegotiateRequest_builder{
		Ref: ref, Link: api.LinkProfile_builder{Mode: api.UploadMode_UPLOAD_MODE_BUFFERED}.Build(), Sources: proposals,
	}.Build())
	require.NoError(c.t, err)
	c.duration = time.Duration(neg.GetSources()[0].GetProfile().GetDurationSeconds()) * time.Second
	c.from = time.Now().Add(-1000 * c.duration).Truncate(time.Second)
}

// allocate is the source's next segment.
func (c *cluster) allocate(src *api.Source) (*api.Allocation, error) {
	c.mu.Lock()
	slot := c.slot[string(src.GetId())]
	c.slot[string(src.GetId())]++
	c.mu.Unlock()

	return c.laminae.Allocate(c.ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(c.from.Add(time.Duration(slot) * c.duration)),
	}.Build())
}

func (c *cluster) stored(al *api.Allocation, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sums[idOf(al.GetLaminaId())] = sha256.Sum256(body)
}

// request is a request of the upload contract (§35.6) to a candidate.
func (c *cluster) request(method string, al *api.Allocation, cand *api.Candidate, offset int, complete string, body []byte) (*http.Response, error) {
	ep := cand.GetEndpoints()[0]
	req, err := http.NewRequestWithContext(c.ctx, method, fmt.Sprintf("%s://%s:%d/%s", ep.GetScheme(), ep.GetHost(), ep.GetPort(), cand.GetLaminaKey()), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	started := al.GetDateStarted().AsTime()
	req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
	if method == http.MethodPut {
		req.Header.Set(storage.HdrUploadOffset, fmt.Sprint(offset))
		req.Header.Set(storage.HdrUploadComplete, complete)
		req.Header.Set(storage.HdrDateStarted, started.Format(time.RFC3339Nano))
		req.Header.Set(storage.HdrDateEnded, started.Add(c.duration).Format(time.RFC3339Nano))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	return resp, nil
}

// store uploads the source's next segment as a producer does: to the first
// candidate that takes it (§13).
func (c *cluster) store(src *api.Source) error {
	al, err := c.allocate(src)
	if err != nil {
		return err
	}
	body := make([]byte, 100_000)
	rand.Read(body)
	var errs []error
	for _, cand := range al.GetCandidates() {
		resp, err := c.request(http.MethodPut, al, cand, 0, "?1", body)
		if err == nil && resp.StatusCode == http.StatusCreated {
			c.stored(al, body)
			return nil
		}
		if err == nil {
			err = errors.New(resp.Status)
		}
		errs = append(errs, err)
	}

	return fmt.Errorf("no candidate took the segment: %w", errors.Join(errs...))
}

// keepStoring stores a segment five times a second until it is stopped, and
// answers how many it did.
func (c *cluster) keepStoring() (stop func() int) {
	ctx, cancel := context.WithCancel(c.ctx)
	done := make(chan struct{})
	n := 0
	var failed error
	go func() {
		defer close(done)
		for i := 0; ctx.Err() == nil && failed == nil; i++ {
			if failed = c.store(c.sources[i%len(c.sources)]); failed == nil {
				n++
			}
			time.Sleep(200 * time.Millisecond)
		}
	}()

	return func() int {
		c.t.Helper()
		cancel()
		<-done
		require.NoError(c.t, failed, "after %d segments", n)

		return n
	}
}

// heldUpload is an upload half of which is on a node.
type heldUpload struct {
	node string
	al   *api.Allocation
	cand *api.Candidate
	body []byte
}

const half = 256 << 10

// hold uploads half a segment to the node.
func (c *cluster) hold(node string) *heldUpload {
	for range 10 {
		for _, src := range c.sources {
			al, err := c.allocate(src)
			require.NoError(c.t, err)
			for _, cand := range al.GetCandidates() {
				if idOf(cand.GetNodeId()) != node {
					continue
				}
				h := &heldUpload{node: node, al: al, cand: cand, body: make([]byte, half+100_000)}
				rand.Read(h.body)
				resp, err := c.request(http.MethodPut, al, cand, 0, "?0", h.body[:half])
				require.NoError(c.t, err)
				require.Equal(c.t, http.StatusNoContent, resp.StatusCode)

				return h
			}
		}
	}
	c.t.Fatalf("node %s is no candidate", node)

	return nil
}

// finish asks where the upload stands and sends the rest.
func (c *cluster) finish(h *heldUpload) {
	c.t.Helper()
	resp, err := c.request(http.MethodHead, h.al, h.cand, 0, "", nil)
	require.NoError(c.t, err)
	require.Equal(c.t, fmt.Sprint(half), resp.Header.Get(storage.HdrUploadOffset), "node %s has what it answered for before it was stopped", h.node)
	resp, err = c.request(http.MethodPut, h.al, h.cand, half, "?1", h.body[half:])
	require.NoError(c.t, err)
	require.Equal(c.t, http.StatusCreated, resp.StatusCode)
	c.stored(h.al, h.body)
}

type lamina struct{ id, sink, url string }

// timeline is the laminae a reader is given now, each at its URL.
func (c *cluster) timeline() (map[string]lamina, error) {
	vs := map[string]lamina{}
	after := ""
	for {
		tl, err := c.laminae.Timeline(c.ctx, api.LaminaTimelineRequest_builder{
			Set: c.set, DateFrom: timestamppb.New(c.from), DateTo: timestamppb.Now(), Size: 500, After: after,
		}.Build())
		if err != nil {
			return nil, err
		}
		for _, s := range tl.GetSources() {
			for _, o := range s.GetLaminae() {
				id := idOf(o.GetLaminaId())
				if _, dup := vs[id]; dup {
					return nil, fmt.Errorf("lamina %s twice", id)
				}
				if o.GetState() == api.ReadState_READ_STATE_AVAILABLE {
					vs[id] = lamina{id, idOf(o.GetSinkId()), o.GetUrl()}
				}
			}
		}
		if after = tl.GetNext(); after == "" {
			return vs, nil
		}
	}
}

// awaitStored waits until the timeline has what was stored, and that alone.
func (c *cluster) awaitStored() map[string]lamina {
	c.t.Helper()
	var vs map[string]lamina
	require.EventuallyWithT(c.t, func(t *assert.CollectT) {
		var err error
		vs, err = c.timeline()
		require.NoError(t, err)
		require.ElementsMatch(t, slices.Collect(maps.Keys(c.sums)), slices.Collect(maps.Keys(vs)))
	}, time.Minute, 500*time.Millisecond, "every lamina stored is on the timeline")

	return vs
}

func (c *cluster) read(l lamina) error {
	resp, err := c.http.Get(l.url)
	if err != nil {
		// Without the URL, which has the token in it.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}

		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	c.mu.Lock()
	want := c.sums[l.id]
	c.mu.Unlock()
	if sha256.Sum256(b) != want {
		return fmt.Errorf("lamina %s is not what was stored", l.id)
	}

	return nil
}

func (c *cluster) readAll(vs map[string]lamina) {
	c.t.Helper()
	for _, l := range vs {
		require.NoError(c.t, c.read(l))
	}
}

// ---- the rolling update --------------------------------------------------

// roll runs the kubectl command, which changes the DaemonSet, and reads the
// laminae of each sink over and over until the update is through and a pass
// after it. What it holds the update to is §34.5: laminae are unreadable on
// one node at a time, the one being restarted.
func (c *cluster) roll(vs map[string]lamina, inv inventory, args ...string) {
	c.t.Helper()
	type outage struct {
		first, last time.Time
		reads, bad  int
		why         string
	}
	var mu sync.Mutex
	outages := map[string]*outage{}
	for _, s := range inv.sinks {
		outages[s.node] = &outage{}
	}

	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	var wg sync.WaitGroup
	for id, s := range inv.sinks {
		o := outages[s.node]
		wg.Go(func() {
			for ctx.Err() == nil {
				// As a reader comes: what the CP says is there, then the node.
				began := time.Now()
				now, err := c.timeline()
				if err != nil {
					c.t.Errorf("timeline: %v", err)
					return
				}
				for lid, l := range vs {
					if l.sink != id {
						continue
					}
					err := errors.New("unavailable, the control plane says")
					if l, ok := now[lid]; ok {
						began = time.Now()
						err = c.read(l)
					}
					mu.Lock()
					o.reads++
					if err != nil {
						if o.bad == 0 {
							o.first, o.why = began, err.Error()
						}
						o.bad, o.last = o.bad+1, time.Now()
					}
					mu.Unlock()
				}
				time.Sleep(50 * time.Millisecond)
			}
		})
	}

	started := time.Now()
	old := c.pods()
	c.kubectl(args...)
	c.kubectl("rollout", "status", "ds/shale-storage", "--timeout=300s")
	took := time.Since(started)
	// The update being through is the word that every node is back: from
	// here on nothing may be missing.
	settled := time.Now()
	time.Sleep(3 * time.Second)
	cancel()
	wg.Wait()

	now := c.pods()
	for _, p := range old {
		require.NotContains(c.t, now, p, "the pod was replaced")
	}
	var down []*outage
	for id, o := range outages {
		c.t.Logf("kubectl %s: node %s: %d of %d reads failed, over %s from %s in: %s", args[0], id, o.bad, o.reads,
			o.last.Sub(o.first).Round(time.Millisecond), o.first.Sub(started).Round(time.Millisecond), o.why)
		require.NotZero(c.t, o.bad, "node %s was restarted under the reads, which did not notice", id)
		require.Greater(c.t, o.reads, o.bad)
		require.True(c.t, o.last.Before(settled), "node %s was unreadable after the update was through", id)
		down = append(down, o)
	}
	c.t.Logf("kubectl %s: through in %s", args[0], took.Round(time.Millisecond))
	require.Len(c.t, down, 2)
	slices.SortFunc(down, func(a, b *outage) int { return a.first.Compare(b.first) })
	require.True(c.t, down[0].last.Before(down[1].first), "one node was unreadable until %s, the other from %s: both at once",
		down[0].last.Sub(started), down[1].first.Sub(started))
}

// ---- small things --------------------------------------------------------

func idOf(b []byte) string {
	id, err := pdid.From(b)
	if err != nil {
		return ""
	}

	return id.String()
}

func bySink(vs map[string]lamina) map[string]int {
	n := map[string]int{}
	for _, l := range vs {
		n[l.sink]++
	}

	return n
}
