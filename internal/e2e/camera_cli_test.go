package e2e_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cli"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/pki"
)

// The commands of docs/camera-policy.md, "Enrolling a camera through an
// edge", in its order, with no other client than the command line's.
func TestCameraEnrollmentFromTheCommandLine(t *testing.T) {
	x := require.New(t)
	c := cameraControlCluster(t)
	ctx := t.Context()
	const password = "Cli-enrollment-secret-1"
	var everything strings.Builder // whatever any command printed
	try := func(args ...string) (string, error) {
		var out, errs bytes.Buffer
		cmd := cli.Cmd(&cmd.Config{})
		cmd.Writer, cmd.ErrWriter = &out, &errs
		err := cmd.Run(ctx, append([]string{"--addr", "http://" + c.running.TenantAddr, "--as", "@acme/admin"}, args...))
		everything.WriteString(out.String() + errs.String())
		if err != nil {
			everything.WriteString(err.Error())
		}
		return out.String(), err
	}
	run := func(args ...string) map[string]any {
		t.Helper()
		out, err := try(args...)
		require.NoError(t, err, "%v", args)
		v := map[string]any{}
		require.NoError(t, json.Unmarshal([]byte(out), &v), "%v: %s", args, out)
		return v
	}
	id := func(v map[string]any) string { return v["id"].(string) }
	file := func(name, text string, mode os.FileMode) string {
		path := filepath.Join(t.TempDir(), name)
		x.NoError(os.WriteFile(path, []byte(text), mode))
		return path
	}
	host := func(name string) *api.HostJoin {
		key, err := pki.NewHostKey()
		x.NoError(err)
		csr, err := key.CSR(name)
		x.NoError(err)
		return api.HostJoin_builder{HardwareId: name, Hostname: name, Csr: csr, KeyFingerprint: key.Fingerprint()}.Build()
	}

	// The edge's two machines join, and wait.
	anonymous := plainConn(t, c.running.TenantAddr)
	joined, err := api.NewProducerServiceClient(anonymous).Join(ctx, api.ProducerJoinRequest_builder{Tenant: "acme", Host: host("lobby-producer")}.Build())
	x.NoError(err)
	producer := credentialID(t, joined.GetAnswer().GetId())
	waiting, err := api.NewCameraWorkerServiceClient(anonymous).Join(ctx, api.CameraWorkerJoinRequest_builder{Tenant: "acme", Host: host("lobby-worker")}.Build())
	x.NoError(err)
	worker := credentialID(t, waiting.GetAnswer().GetId())
	out, err := try("camera-worker", "pending")
	x.NoError(err)
	x.Contains(out, worker)

	run("site", "add", "-o", "json", "@acme/hq")
	run("set", "add", "-o", "json", "@acme/lobby", `{"site":"@acme/hq"}`)
	run("producer", "adopt", "-o", "json", producer, `{"set":"@acme/lobby","alias":"lobby-producer"}`)
	run("camera-worker", "adopt", "-o", "json", worker, `{"site":"@acme/hq","alias":"lobby-worker"}`)

	_, err = try("camera-network", "configure", "--cidr", "192.0.2.0/24")
	x.ErrorContains(err, "--tenant")
	network := run("camera-network", "configure", "--tenant", "@acme", "--site", "@acme/hq", "--alias", "lobby-lan", "--name", "Lobby", "--cidr", "192.0.2.0/24", "--multicast", "--interface", "eth1")
	changed := run("camera-network", "configure", "--name", "Lobby cameras", "--cidr", "192.0.2.0/24", "--cidr", "198.51.100.0/24", id(network))
	x.Equal(id(network), id(changed))
	x.Equal("Lobby cameras", changed["name"])
	x.Len(changed["cidrs"], 2)
	x.Equal("lobby-lan", changed["alias"], "what no flag names stays")
	x.Equal(true, changed["multicast"])
	x.Equal("eth1", changed["interfaceHint"])
	changed = run("camera-network", "configure", "--multicast=false", id(network))
	x.NotEqual(true, changed["multicast"])
	x.Len(changed["cidrs"], 2)

	device := run("camera-device", "claim", "--key", "SN-1", "--name", "Front door", "--endpoint", "http://192.0.2.10/onvif/device_service", id(network))
	x.Equal(id(device), id(run("camera-device", "claim", "--key", "SN-1", id(network))))

	device = run("camera-device", "observe", "-o", "json", id(device), `{"expectedVersion":"`+device["dateUpdated"].(string)+`","endpoints":[{"uri":"http://192.0.2.11/onvif/device_service"}]}`)

	account := file("account.json", `{"username":"admin","password":"`+password+`"}`, 0600)
	other := file("other.json", `{"username":"admin","password":"another"}`, 0600)
	importing := []string{"camera-credential", "import", "--purpose", "management", "--access", "administrator", "--key", "front-door-1", "--material-file"}
	_, err = try(append(importing, file("open.json", `{"username":"admin","password":"`+password+`"}`, 0644), id(device))...)
	x.ErrorContains(err, "private regular file")
	imported := run(append(importing, account, id(device))...)
	x.Equal(imported["credential"], run(append(importing, account, id(device))...)["credential"], "the same import answers the same version")
	text, err := json.Marshal(imported)
	x.NoError(err)
	reference := file("reference.json", string(text), 0644)
	out, err = try("camera-credential", "verify", "--material-file", account, reference)
	x.NoError(err)
	x.Equal("match\n", out)
	_, err = try("camera-credential", "verify", "--material-file", other, string(text))
	x.ErrorContains(err, "no match")
	_, err = try("camera-credential", "import", "--purpose", "management", "--access", "administrator", "--key", "front-door-2", "--material-file", other, id(device))
	x.Error(err, "an account is replaced only by naming it")
	replaced := run("camera-credential", "import", "--purpose", "management", "--access", "administrator", "--key", "front-door-2", "--material-file", other, "--expected-current", reference, id(device))
	x.NotEqual(imported["credential"], replaced["credential"])

	assignment := run("camera-assignment", "assign", "--network", id(network), "--producer", "@acme/lobby-producer")
	assignment = run("camera-assignment", "assign", "--worker", "@acme/lobby-worker", "--slot", "lobby", id(assignment))
	x.Equal(worker, assignment["workerId"])
	x.Equal("lobby", assignment["workerSlot"])

	binding := run("camera-binding", "bind", "--key", "lobby/front-door", "--alias", "front-door", "--name", "Front door", id(assignment), id(device))
	x.Equal("front-door", binding["sourceAlias"])
	_, err = try("camera-binding", "set-collect", id(binding), "on")
	x.Equal(codes.FailedPrecondition, status.Code(err), "nothing was published yet: %v", err)
	run("camera-binding", "set-collect", id(binding), "off")

	tenant := network["tenant"].(map[string]any)["id"].(string)
	preset := run("camera-preset", "publish", "--file", file("preset.yaml", presetFor(tenant), 0600))
	policy := run("camera-policy", "create", "-o", "json", `{"network":{"id":"`+id(network)+`"},"preset":{"id":"`+id(preset)+`"},"policyKey":"lobby","revision":"1","name":"Lobby","enrollment":{"maxDevices":2}}`)
	latest := run("camera-network", "get", "-o", "json", id(network), `{"select":{"all":true}}`)
	run("camera-policy", "activate", "-o", "json", id(policy), `{"expectedNetworkVersion":"`+latest["dateUpdated"].(string)+`"}`)
	job := run("camera-policy", "enroll", "-o", "json", `{"binding":{"id":"`+id(binding)+`"},"policy":{"id":"`+id(policy)+`"},"requestKey":"front-door-1"}`)
	seen := run("camera-job", "get", "-o", "json", id(job), `{"select":{"all":true}}`)
	inputs := seen["inputs"].(map[string]any)
	// A job pins a version of its own, of the imported account.
	out, err = try("camera-credential", "verify", "--material-file", other, mustJSON(t, inputs["managementCredential"]))
	x.NoError(err)
	x.Equal("match\n", out)
	out, err = try("camera-credential", "verify", "--material-file", other, mustJSON(t, inputs["streamingCredential"]))
	x.NoError(err)
	x.Equal("match\n", out)

	snapshot := run("camera-assignment", "snapshot", "-o", "json", id(assignment))
	x.Equal(id(assignment), id(snapshot["assignment"].(map[string]any)))

	// The replacement of the edge's producer.
	joined, err = api.NewProducerServiceClient(anonymous).Join(ctx, api.ProducerJoinRequest_builder{Tenant: "acme", Host: host("lobby-producer-2")}.Build())
	x.NoError(err)
	next := credentialID(t, joined.GetAnswer().GetId())
	handed := run("camera-assignment", "handover", id(assignment), next)
	x.Equal(next, handed["producer"].(map[string]any)["id"])
	x.Nil(handed["workerId"], "the worker is to be assigned again")

	run("camera-credential", "revoke", "-o", "json", `{"credential":`+mustJSON(t, replaced["credential"])+`}`)
	_, err = try("camera-credential", "verify", "--material-file", other, mustJSON(t, replaced["credential"]))
	x.Equal(codes.PermissionDenied, status.Code(err))

	x.NotContains(everything.String(), password)
	x.NotContains(everything.String(), "another\"")
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func presetFor(tenant string) string {
	return "id: lobby\nrevision: v1\nrules:\n  - id: default\n    scope: {tenant_id: " + tenant + "}\n    settings:\n      video: {codec: h264, width: 1920, height: 1080}\n    required: [video.codec]\n"
}

// A set's first assignment makes it camera-managed for good, so one that has
// sources no camera is bound to is refused until the caller says it knows.
func TestCameraAssignmentAcknowledgesUnmanagedSources(t *testing.T) {
	x := require.New(t)
	c := cameraControlCluster(t)
	ctx := t.Context()
	admin := c.dial("@acme/admin")
	run := func(args ...string) error {
		cmd := cli.Cmd(&cmd.Config{})
		cmd.Writer, cmd.ErrWriter = &bytes.Buffer{}, &bytes.Buffer{}
		return cmd.Run(ctx, append([]string{"--addr", "http://" + c.running.TenantAddr, "--as", "@acme/admin"}, args...))
	}
	network := credentialID(t, cameraNetwork(t, admin, "lan", nil).GetId())
	x.NoError(run("set", "add", "@acme/yard"))
	set, err := api.NewSetServiceClient(admin).Get(ctx, api.SetGetRequest_builder{Ref: api.SetRef_builder{Slug: api.SetRefBySlug_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: z.Ptr("yard")}.Build()}.Build()}.Build())
	x.NoError(err)
	key, err := pki.NewHostKey()
	x.NoError(err)
	csr, err := key.CSR("yard")
	x.NoError(err)
	joined, err := api.NewProducerServiceClient(plainConn(t, c.running.TenantAddr)).Join(ctx, api.ProducerJoinRequest_builder{Tenant: "acme", Host: api.HostJoin_builder{HardwareId: "yard", Hostname: "yard", Csr: csr, KeyFingerprint: key.Fingerprint()}.Build()}.Build())
	x.NoError(err)
	producer := credentialID(t, joined.GetAnswer().GetId())
	x.NoError(run("producer", "adopt", producer, `{"set":{"id":"`+credentialID(t, set.GetId())+`"}}`))
	source, err := api.NewSourceServiceClient(admin).Add(ctx, api.SourceAddRequest_builder{Set: api.SetRef_builder{Id: set.GetId()}.Build(), Alias: "demo-0"}.Build())
	x.NoError(err)

	negotiate := func() error {
		_, err := api.NewSetServiceClient(c.dial(producer)).Negotiate(ctx, api.SetNegotiateRequest_builder{Ref: api.SetRef_builder{Id: set.GetId()}.Build()}.Build())
		return err
	}
	assign := []string{"camera-assignment", "assign", "--network", network, "--producer", producer}
	err = run(assign...)
	x.Equal(codes.FailedPrecondition, status.Code(err), "%v", err)
	x.ErrorContains(err, "demo-0")
	x.ErrorContains(err, "acknowledge_unmanaged_sources")
	x.NoError(negotiate(), "a refused assignment leaves the set as it was")

	x.NoError(run("camera-assignment", "assign", "--network", network, "--producer", producer, "--acknowledge-unmanaged-sources"))
	x.Equal(codes.FailedPrecondition, status.Code(negotiate()))
	x.NoError(run(assign...), "the assignment that is there is answered without asking again")

	// The set stays managed without them.
	_, err = api.NewSourceServiceClient(admin).Erase(ctx, api.SourceRef_builder{Id: source.GetId()}.Build())
	x.NoError(err)
	x.Equal(codes.FailedPrecondition, status.Code(negotiate()))
}
