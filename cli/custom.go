package cli

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/arg"

	"github.com/lesomnus/payday/pdcmd"

	"github.com/lesomnus/shale/api"

	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/server/core"
)

// custom are the operations that mean something (§32), mounted beside the
// generated verbs: each takes a REF where the request names a row, and the
// rest of the request as protojson. `lamina reschedule` is not here: its
// request has a `ref` and also names rows without one, so it is mounted by
// hand with an optional REF (lamina.go).
var custom = map[string]string{
	"camera-assignment/snapshot": "shale.CameraAssignmentService.Snapshot",
	"camera-credential/revoke":   "shale.CameraCredentialService.Revoke",

	"camera-preset/create":      "shale.CameraPresetService.Create",
	"camera-policy/create":      "shale.CameraPolicyService.Create",
	"camera-policy/activate":    "shale.CameraPolicyService.Activate",
	"camera-policy/enroll":      "shale.CameraPolicyService.Enroll",
	"camera-policy/approve-tls": "shale.CameraPolicyService.ApproveTLS",
	"camera-device/observe":     "shale.CameraDeviceService.Observe",
	"camera-job/cancel":         "shale.CameraJobService.Cancel",
	"camera-job/resume":         "shale.CameraJobService.Resume",
	"camera-worker/adopt":       "shale.CameraWorkerService.Adopt",
	"camera-worker/revoke":      "shale.CameraWorkerService.Revoke",
	"node/adopt":                "shale.NodeService.Adopt",
	"node/resolve":              "shale.NodeService.Resolve",
	"relay/adopt":               "shale.RelayService.Adopt",
	"relay/assign":              "shale.RelayService.Assign",
	"satellite/adopt":           "shale.SatelliteService.Adopt",
	"satellite/assign":          "shale.SatelliteService.Assign",
	"producer/adopt":            "shale.ProducerService.Adopt",
	"reader/adopt":              "shale.ReaderService.Adopt",
	"set/negotiate":             "shale.SetService.Negotiate",
	"set/allocate":              "shale.SetService.Allocate",
	"set/live":                  "shale.SetService.Live",
	"source/live":               "shale.SourceService.Live",
	"lamina/allocate":           "shale.LaminaService.Allocate",
	"lamina/reallocate":         "shale.LaminaService.Reallocate",
	"lamina/renew":              "shale.LaminaService.Renew",
	"lamina/report-attempt":     "shale.LaminaService.ReportAttempt",
	"lamina/report-failure":     "shale.LaminaService.ReportFailure",
	"lamina/timeline":           "shale.LaminaService.Timeline",
	"lamina/export":             "shale.LaminaService.Export",
	"sink/adopt":                "shale.SinkService.Adopt",
	"sink/retire":               "shale.SinkService.Retire",
	"sink/reconcile":            "shale.SinkService.Reconcile",
	"sink/gc":                   "shale.SinkService.Gc",
	"gc/run":                    "shale.SinkService.Gc",
	"device/quarantine":         "shale.DeviceService.Quarantine",
	"device/release":            "shale.DeviceService.Release",
	"device/retire":             "shale.DeviceService.Retire",
	"device/declare-dead":       "shale.DeviceService.DeclareDead",
	"device/locate":             "shale.DeviceService.Locate",
	"signing-key/rotate":        "shale.SigningKeyService.Rotate",
	"ca/rotate":                 "shale.CertificateAuthorityService.Rotate",
	"ca/status":                 "shale.CertificateAuthorityService.Status",
	"placement-policy/activate": "shale.PlacementPolicyService.Activate",
	"upload-policy/activate":    "shale.UploadPolicyService.Activate",
	"address-policy/activate":   "shale.AddressPolicyService.Activate",
}

// groups are the command groups of §32 that no entity generates, with
// their one-line help.
var groups = map[string]string{
	"gc": "GC on demand: `gc run <sink>` runs a round through the node",
}

// addIndexCommands mounts `index rebuild [<sink>]` (§29): every attached
// sink, or one, reconciled from the beginning by the leader.
func addIndexCommands(t *pdcmd.Tree, c *cmd.Config) {
	t.Add("index", &xli.Command{Brief: "the metadata index, a cache of what the sinks hold"})
	t.Add("index/rebuild", &xli.Command{
		Name:  "rebuild",
		Brief: "reconcile every sink, or one, from the beginning",
		Args: arg.Args{
			&arg.String{Name: "SINK", Brief: "one sink, by id or @alias; every sink when absent", Optional: true},
		},
		Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
			conn, done, err := (&connector{c: c, cluster: true}).Connect(ctx)
			if err != nil {
				return err
			}
			defer done()
			req := api.SinkReconcileRequest_builder{Full: true}
			if v, ok := arg.Get[string](self, "SINK"); ok && v != "" {
				ref, err := pdcmd.RefParser{}.Parse(v)
				if err != nil {
					return err
				}
				r := &api.SinkRef{}
				if err := ref.Fill(r.ProtoReflect()); err != nil {
					return err
				}
				req.Ref = r
			}
			resp, err := api.NewSinkServiceClient(conn).Reconcile(ctx, req.Build())
			if err != nil {
				return err
			}
			self.Printf("reconciling %d sink(s) from the beginning; watch the leader's log for `reconciled`\n", resp.GetSinks())

			return nil
		}),
	})
}

func gib(n int64) string { return fmt.Sprintf("%.1f GiB", float64(n)/(1<<30)) }

func addCustom(t *pdcmd.Tree, c *cmd.Config, cluster bool) {
	for path, method := range custom {
		group := path[:strings.IndexByte(path, '/')]
		if clusterGroups[group] != cluster {
			continue
		}
		u, err := t.Unary(method)
		if err != nil {
			continue
		}
		if t.Command(group) == nil {
			t.Add(group, &xli.Command{Brief: groups[group]})
		}
		h := verbs[path]
		u.Brief, u.Synop, u.Examples = h.brief, h.long, h.example
		if fields := requestFields(method); fields != "" {
			u.Synop += "\n\n    REQ takes:" + fields
		}
		t.Add(path, u)
	}
	if cluster {
		t.After("gc/run", waitForGc)
	}
}

// gcWait is how long `gc run` waits for the round it asked for; none in a
// test whose API runs no round.
var gcWait = 2 * time.Minute

// waitForGc follows a round `gc run` asked for to its end, and says on
// stderr what became of it: the call only puts the request on the sink's
// row, where the leader finds it, and answers the row as it was.
func waitForGc(ctx context.Context, call pdcmd.Call) {
	before, ok := call.Answered.(*api.Sink)
	if !ok || gcWait <= 0 {
		return
	}
	fmt.Fprintf(os.Stderr, "gc: asked for a round on %s; waiting for the leader\n", before.GetAlias())
	ctx, cancel := context.WithTimeout(ctx, gcWait)
	defer cancel()
	sinks := api.NewSinkServiceClient(call.Conn)
	for {
		select {
		case <-ctx.Done():
			fmt.Fprintf(os.Stderr, "gc: not run yet; `shale sink get @%s` shows the label %s empty once it has\n", before.GetAlias(), core.LabelGc)
			return
		case <-time.After(time.Second):
		}
		v, err := sinks.Get(ctx, api.SinkGetRequest_builder{Ref: api.SinkRef_builder{Id: before.GetId()}.Build()}.Build())
		if err != nil {
			if ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "gc: %v\n", err)
				return
			}
			continue
		}
		if v.GetLabels()[core.LabelGc] != "" {
			continue
		}
		fmt.Fprintf(os.Stderr, "gc: the round on %s is done; free %s, %s before it (as the node last reported)\n",
			v.GetAlias(), gib(v.GetFree()), gib(before.GetFree()))
		return
	}
}
