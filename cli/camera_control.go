package cli

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/arg"
	"github.com/lesomnus/xli/flg"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/lesomnus/payday/pdcmd"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/camera/credential/material"
	"github.com/lesomnus/shale/cmd"
)

// addCameraControlCommands mounts what an operator enrolls a camera through
// an edge with (docs/camera-policy.md, "Enrolling a camera through an edge").
// They are written by hand because their requests name several rows, or the
// version of the row they change, or carry a password.
func addCameraControlCommands(t *pdcmd.Tree, c *cmd.Config) {
	// The control plane refuses the general writes of every camera entity
	// (server/core/gatepolicy.go, closedToEveryone).
	for g := range tenantGroups {
		if !strings.HasPrefix(g, "camera-") {
			continue
		}
		for _, verb := range []string{"add", "patch", "erase"} {
			if t.Command(g+"/"+verb) != nil {
				t.Drop(g + "/" + verb)
			}
		}
	}

	to := &connector{c: c}
	t.Add("camera-network/configure", cameraNetworkConfigureCommand(to))
	t.Add("camera-device/claim", cameraDeviceClaimCommand(to))
	t.Add("camera-assignment/assign", cameraAssignmentAssignCommand(to))
	t.Add("camera-assignment/handover", cameraAssignmentHandoverCommand(to))
	t.Add("camera-binding/bind", cameraBindingBindCommand(to))
	t.Add("camera-binding/set-collect", cameraBindingSetCollectCommand(to))
	t.Add("camera-credential/import", cameraCredentialImportCommand(to))
	t.Add("camera-credential/verify", cameraCredentialVerifyCommand(to))
}

func outputFlag() flg.Flag {
	return &flg.String{Name: "output", Alias: 'o', Brief: "json (default) or protojson"}
}

// cameraCall runs one call and prints its answer. The format is read first,
// so that a misspelled one is refused before anything is written.
func cameraCall(to pdcmd.Connector, call func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error)) xli.Handler {
	return xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
		printer := pdcmd.Json
		switch v, _ := flg.Find[string](self, "output"); v {
		case "", "json":
		case "protojson":
			printer = pdcmd.ProtoJson
		default:
			return errors.New("--output must be json or protojson")
		}
		conn, done, err := to.Connect(ctx)
		if err != nil {
			return err
		}
		if done != nil {
			defer done()
		}
		v, err := call(ctx, self, conn)
		if err != nil {
			return err
		}
		return printer.Print(self, v)
	})
}

func cameraNetworkConfigureCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "configure",
		Brief: "make a camera network, or change what the flags name of an existing one",
		Flags: flg.Flags{
			&flg.String{Name: "tenant", Brief: "the tenant of a new network, by id or @alias"},
			&flg.String{Name: "site", Brief: "the site of a new network, by id or @tenant/alias; the site of the set it will serve"},
			&flg.String{Name: "alias", Brief: "the network's alias"},
			&flg.String{Name: "name", Brief: "the network's display name"},
			&flg.Strings{Name: "cidr", Brief: "a prefix cameras may be in; repeat for more"},
			&flg.Strings{Name: "seed", Brief: "a camera endpoint to look at beside discovery; repeat for more"},
			&flg.Switch{Name: "multicast", Brief: "discover cameras by multicast (--multicast=false stops it)"},
			&flg.String{Name: "interface", Brief: "the worker's interface on this network"},
			outputFlag(),
		},
		Args: arg.Args{
			&arg.String{Name: "NETWORK", Brief: "the network to change, by id; a new one when absent", Optional: true},
		},
		Handler: cameraCall(to, func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error) {
			networks := api.NewCameraNetworkServiceClient(conn)
			req := &api.CameraNetworkConfigureRequest{}
			tenant, _ := flg.Find[string](self, "tenant")
			site, _ := flg.Find[string](self, "site")
			if v, ok := arg.Get[string](self, "NETWORK"); ok && v != "" {
				if tenant != "" || site != "" {
					return nil, errors.New("a network's tenant and site do not change")
				}
				ref := &api.CameraNetworkRef{}
				if err := fillRef(ref, v, "shale.CameraNetwork"); err != nil {
					return nil, fmt.Errorf("NETWORK: %w", err)
				}
				// The request states the whole network, so what no flag names
				// is sent as it is.
				old, err := networks.Get(ctx, api.CameraNetworkGetRequest_builder{Ref: ref}.Build())
				if err != nil {
					return nil, err
				}
				req = api.CameraNetworkConfigureRequest_builder{
					Ref: api.CameraNetworkRef_builder{Id: old.GetId()}.Build(), ExpectedVersion: old.GetDateUpdated(),
					Alias: old.GetAlias(), Name: old.GetName(), Cidrs: old.GetCidrs(), Seeds: old.GetSeeds(),
					Multicast: old.GetMulticast(), InterfaceHint: old.GetInterfaceHint(),
				}.Build()
			} else {
				if tenant == "" {
					return nil, errors.New("--tenant is required for a new network")
				}
				ref := &api.TenantRef{}
				if err := fillRef(ref, tenant, "shale.Tenant"); err != nil {
					return nil, fmt.Errorf("--tenant: %w", err)
				}
				req.SetTenant(ref)
				if site != "" {
					ref := &api.SiteRef{}
					if err := fillRef(ref, site, "shale.Site"); err != nil {
						return nil, fmt.Errorf("--site: %w", err)
					}
					req.SetSite(ref)
				}
			}
			if v, ok := flg.Find[string](self, "alias"); ok {
				req.SetAlias(v)
			}
			if v, ok := flg.Find[string](self, "name"); ok {
				req.SetName(v)
			}
			if v, ok := flg.Find[[]string](self, "cidr"); ok {
				req.SetCidrs(v)
			}
			if v, ok := flg.Find[[]string](self, "seed"); ok {
				req.SetSeeds(v)
			}
			if v, ok := flg.Find[bool](self, "multicast"); ok {
				req.SetMulticast(v)
			}
			if v, ok := flg.Find[string](self, "interface"); ok {
				req.SetInterfaceHint(v)
			}
			return networks.Configure(ctx, req)
		}),
	}
}

func cameraDeviceClaimCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "claim",
		Brief: "put a camera into a network's inventory; a key already there answers the camera it names, unchanged",
		Flags: flg.Flags{
			&flg.String{Name: "key", Brief: "what names this camera for good: a serial, a MAC or an asset tag, never its address", Required: true},
			&flg.String{Name: "name", Brief: "the camera's display name"},
			&flg.Strings{Name: "endpoint", Brief: "where the camera answers, such as http://192.0.2.10/onvif/device_service; repeat for more"},
			outputFlag(),
		},
		Args: arg.Args{
			&arg.String{Name: "NETWORK", Brief: "the camera network, by id"},
		},
		Handler: cameraCall(to, func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error) {
			network := &api.CameraNetworkRef{}
			if err := fillArg(self, network, "NETWORK", "shale.CameraNetwork"); err != nil {
				return nil, err
			}
			key, _ := flg.Find[string](self, "key")
			name, _ := flg.Find[string](self, "name")
			uris, _ := flg.Find[[]string](self, "endpoint")
			var endpoints []*api.CameraObservedEndpoint
			for _, uri := range uris {
				endpoints = append(endpoints, api.CameraObservedEndpoint_builder{Uri: uri, Provenance: "operator"}.Build())
			}
			return api.NewCameraDeviceServiceClient(conn).Claim(ctx, api.CameraDeviceClaimRequest_builder{
				Network: network, DeviceKey: key, Name: name, Endpoints: endpoints,
			}.Build())
		}),
	}
}

func cameraAssignmentAssignCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "assign",
		Brief: "give a producer's set the cameras of a network, which makes the set camera-managed for good; or change an assignment's worker",
		Flags: flg.Flags{
			&flg.String{Name: "network", Brief: "the camera network of a new assignment, by id"},
			&flg.String{Name: "producer", Brief: "the adopted producer of a new assignment, by id or @tenant/alias; its set is the one assigned"},
			&flg.String{Name: "worker", Brief: "the adopted camera worker that runs its jobs, by id or @tenant/alias"},
			&flg.String{Name: "slot", Brief: "a label for where the worker runs (default)"},
			&flg.Switch{Name: "acknowledge-unmanaged-sources", Brief: "assign although the set has sources no camera is bound to, which then stop recording"},
			outputFlag(),
		},
		Args: arg.Args{
			&arg.String{Name: "ASSIGNMENT", Brief: "the assignment to change, by id; a new one when absent", Optional: true},
		},
		Handler: cameraCall(to, func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error) {
			assignments := api.NewCameraAssignmentServiceClient(conn)
			req := &api.CameraAssignmentAssignRequest{}
			network, _ := flg.Find[string](self, "network")
			producer, _ := flg.Find[string](self, "producer")
			if v, ok := arg.Get[string](self, "ASSIGNMENT"); ok && v != "" {
				if network != "" || producer != "" {
					return nil, errors.New("an assignment's network does not change, and its producer changes by `camera-assignment handover`")
				}
				ref := &api.CameraAssignmentRef{}
				if err := fillRef(ref, v, "shale.CameraAssignment"); err != nil {
					return nil, fmt.Errorf("ASSIGNMENT: %w", err)
				}
				old, err := assignments.Get(ctx, api.CameraAssignmentGetRequest_builder{Ref: ref}.Build())
				if err != nil {
					return nil, err
				}
				req = api.CameraAssignmentAssignRequest_builder{
					Ref: api.CameraAssignmentRef_builder{Id: old.GetId()}.Build(), ExpectedVersion: old.GetDateUpdated(),
					Network:    api.CameraNetworkRef_builder{Id: old.GetNetwork().GetId()}.Build(),
					Producer:   api.ProducerRef_builder{Id: old.GetProducer().GetId()}.Build(),
					WorkerSlot: old.GetWorkerSlot(), WorkerId: old.GetWorkerId(),
				}.Build()
			} else {
				if network == "" || producer == "" {
					return nil, errors.New("--network and --producer are required for a new assignment")
				}
				n, p := &api.CameraNetworkRef{}, &api.ProducerRef{}
				if err := fillRef(n, network, "shale.CameraNetwork"); err != nil {
					return nil, fmt.Errorf("--network: %w", err)
				}
				if err := fillRef(p, producer, "shale.Producer"); err != nil {
					return nil, fmt.Errorf("--producer: %w", err)
				}
				ack, _ := flg.Find[bool](self, "acknowledge-unmanaged-sources")
				req.SetNetwork(n)
				req.SetProducer(p)
				req.SetWorkerSlot("default")
				req.SetAcknowledgeUnmanagedSources(ack)
			}
			if v, ok := flg.Find[string](self, "slot"); ok {
				req.SetWorkerSlot(v)
			}
			if v, _ := flg.Find[string](self, "worker"); v != "" {
				ref := &api.CameraWorkerRef{}
				if err := fillRef(ref, v, "shale.CameraWorker"); err != nil {
					return nil, fmt.Errorf("--worker: %w", err)
				}
				w, err := api.NewCameraWorkerServiceClient(conn).Get(ctx, api.CameraWorkerGetRequest_builder{Ref: ref}.Build())
				if err != nil {
					return nil, fmt.Errorf("--worker: %w", err)
				}
				req.SetWorkerId(w.GetId())
			}
			return assignments.Assign(ctx, req)
		}),
	}
}

func cameraAssignmentHandoverCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "handover",
		Brief: "replace an assignment's producer by one waiting for adoption; the old one is erased and the worker is to be assigned again",
		Flags: flg.Flags{outputFlag()},
		Args: arg.Args{
			&arg.String{Name: "ASSIGNMENT", Brief: "the assignment, by id"},
			&arg.String{Name: "PRODUCER", Brief: "the pending producer that takes over, by id or @tenant/alias"},
		},
		Handler: cameraCall(to, func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error) {
			ref, next := &api.CameraAssignmentRef{}, &api.ProducerRef{}
			if err := fillArg(self, ref, "ASSIGNMENT", "shale.CameraAssignment"); err != nil {
				return nil, err
			}
			if err := fillArg(self, next, "PRODUCER", "shale.Producer"); err != nil {
				return nil, err
			}
			assignments := api.NewCameraAssignmentServiceClient(conn)
			old, err := assignments.Get(ctx, api.CameraAssignmentGetRequest_builder{Ref: ref}.Build())
			if err != nil {
				return nil, err
			}
			return assignments.Handover(ctx, api.CameraAssignmentHandoverRequest_builder{
				Ref: api.CameraAssignmentRef_builder{Id: old.GetId()}.Build(), Replacement: next,
				ExpectedVersion: old.GetDateUpdated(), ExpectedGeneration: old.GetGeneration(),
			}.Build())
		}),
	}
}

func cameraBindingBindCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "bind",
		Brief: "bind a claimed camera to a source of the assignment's set, a new one unless --source names one",
		Flags: flg.Flags{
			&flg.String{Name: "key", Brief: "what names this role in the tenant for good, such as lobby/front-door", Required: true},
			&flg.String{Name: "alias", Brief: "the new source's alias; made from the key when absent"},
			&flg.String{Name: "name", Brief: "the new source's display name"},
			&flg.String{Name: "source", Brief: "a source of the set to go on with, by id or @tenant/alias"},
			outputFlag(),
		},
		Args: arg.Args{
			&arg.String{Name: "ASSIGNMENT", Brief: "the assignment, by id"},
			&arg.String{Name: "DEVICE", Brief: "the claimed camera, by id"},
		},
		Handler: cameraCall(to, func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error) {
			assignment, device := &api.CameraAssignmentRef{}, &api.CameraDeviceRef{}
			if err := fillArg(self, assignment, "ASSIGNMENT", "shale.CameraAssignment"); err != nil {
				return nil, err
			}
			if err := fillArg(self, device, "DEVICE", "shale.CameraDevice"); err != nil {
				return nil, err
			}
			key, _ := flg.Find[string](self, "key")
			alias, _ := flg.Find[string](self, "alias")
			name, _ := flg.Find[string](self, "name")
			req := api.CameraBindingBindRequest_builder{Assignment: assignment, Device: device, LogicalKey: key, SourceAlias: alias, Name: name}.Build()
			if v, _ := flg.Find[string](self, "source"); v != "" {
				ref := &api.SourceRef{}
				if err := fillRef(ref, v, "shale.Source"); err != nil {
					return nil, fmt.Errorf("--source: %w", err)
				}
				req.SetSource(ref)
			}
			return api.NewCameraBindingServiceClient(conn).Bind(ctx, req)
		}),
	}
}

func cameraBindingSetCollectCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "set-collect",
		Brief: "record a bound camera, or stop: `off` also cancels its unfinished jobs",
		Flags: flg.Flags{outputFlag()},
		Args: arg.Args{
			&arg.String{Name: "BINDING", Brief: "the binding, by id"},
			&arg.Choice{Name: "COLLECT", Brief: "on or off", Parser: arg.ChoiceParser{"on", "off"}},
		},
		Handler: cameraCall(to, func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error) {
			ref := &api.CameraBindingRef{}
			if err := fillArg(self, ref, "BINDING", "shale.CameraBinding"); err != nil {
				return nil, err
			}
			collect, _ := arg.Get[string](self, "COLLECT")
			bindings := api.NewCameraBindingServiceClient(conn)
			old, err := bindings.Get(ctx, api.CameraBindingGetRequest_builder{Ref: ref}.Build())
			if err != nil {
				return nil, err
			}
			return bindings.SetCollect(ctx, api.CameraBindingSetCollectRequest_builder{
				Ref: api.CameraBindingRef_builder{Id: old.GetId()}.Build(), ExpectedVersion: old.GetDateUpdated(), Collect: collect == "on",
			}.Build())
		}),
	}
}

const materialFileBrief = `the account, {"username":...,"password":...}, in a file only its owner may read; '-' reads stdin`

func cameraCredentialImportCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "import",
		Brief: "store a camera's account in the control plane and print only its reference",
		Flags: flg.Flags{
			&flg.String{Name: "purpose", Brief: "initial_admin, management or streaming", Required: true},
			&flg.String{Name: "key", Brief: "what names this import: the same key and account answer the same version", Required: true},
			&flg.String{Name: "material-file", Brief: materialFileBrief, Required: true},
			&flg.String{Name: "access", Brief: "what the account may do: read, configure or administrator; the least its purpose needs when absent"},
			&flg.String{Name: "binding", Brief: "keep the account for one binding of the camera, by id"},
			&flg.String{Name: "expected-current", Brief: "the reference this account replaces, as printed or a file that holds it; required to replace one"},
			outputFlag(),
		},
		Args: arg.Args{
			&arg.String{Name: "DEVICE", Brief: "the claimed camera, by id"},
		},
		Handler: cameraCall(to, func(ctx context.Context, self *xli.Command, conn pdcmd.Conn) (proto.Message, error) {
			device := &api.CameraDeviceRef{}
			if err := fillArg(self, device, "DEVICE", "shale.CameraDevice"); err != nil {
				return nil, err
			}
			purpose, _ := flg.Find[string](self, "purpose")
			key, _ := flg.Find[string](self, "key")
			access, _ := flg.Find[string](self, "access")
			req := api.CameraCredentialImportRequest_builder{Device: device, Purpose: purpose, IntentKey: key, Access: access}.Build()
			if v, _ := flg.Find[string](self, "binding"); v != "" {
				ref := &api.CameraBindingRef{}
				if err := fillRef(ref, v, "shale.CameraBinding"); err != nil {
					return nil, fmt.Errorf("--binding: %w", err)
				}
				req.SetBinding(ref)
			}
			if v, _ := flg.Find[string](self, "expected-current"); v != "" {
				ref, err := readCredentialReference(v)
				if err != nil {
					return nil, fmt.Errorf("--expected-current: %w", err)
				}
				req.SetExpectedCurrent(ref)
			}
			path, _ := flg.Find[string](self, "material-file")
			account, err := readCameraMaterial(self, path)
			if err != nil {
				return nil, err
			}
			m, err := material.New(account.Username, account.Password)
			if err != nil {
				return nil, errors.New("credential material needs a username and a password")
			}
			raw, err := m.MarshalBinary()
			if err != nil {
				return nil, err
			}
			defer clear(raw)
			req.SetMaterial(raw)
			return api.NewCameraCredentialServiceClient(conn).Import(ctx, req)
		}),
	}
}

func cameraCredentialVerifyCommand(to pdcmd.Connector) *xli.Command {
	return &xli.Command{
		Name:  "verify",
		Brief: "say whether the control plane holds the account a private file holds; prints neither (an operator's, as Resolve is)",
		Flags: flg.Flags{
			&flg.String{Name: "material-file", Brief: materialFileBrief, Required: true},
		},
		Args: arg.Args{
			&arg.String{Name: "REFERENCE", Brief: "the reference `import` printed, or a file that holds it"},
		},
		Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
			v, _ := arg.Get[string](self, "REFERENCE")
			ref, err := readCredentialReference(v)
			if err != nil {
				return fmt.Errorf("REFERENCE: %w", err)
			}
			path, _ := flg.Find[string](self, "material-file")
			want, err := readCameraMaterial(self, path)
			if err != nil {
				return err
			}
			conn, done, err := to.Connect(ctx)
			if err != nil {
				return err
			}
			if done != nil {
				defer done()
			}
			lease, err := api.NewCameraCredentialServiceClient(conn).Resolve(ctx, api.CameraCredentialResolveRequest_builder{Credential: ref}.Build())
			if err != nil {
				return err
			}
			defer clear(lease.GetMaterial())
			m, err := material.Parse(lease.GetMaterial())
			if err != nil {
				return errors.New("the control plane answered no readable account")
			}
			return m.Use(ctx, func(got camera.CredentialMaterial) error {
				user := subtle.ConstantTimeCompare([]byte(got.Username), []byte(want.Username))
				password := subtle.ConstantTimeCompare([]byte(got.Password), []byte(want.Password))
				if user&password != 1 {
					return errors.New("no match: the control plane holds another account")
				}
				fmt.Fprintln(self, "match")
				return nil
			})
		}),
	}
}

// fillArg reads the argument called name into the reference dst.
func fillArg(self *xli.Command, dst proto.Message, name, entity string) error {
	v, _ := arg.Get[string](self, name)
	if err := fillRef(dst, v, entity); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

// readCredentialReference reads a credential's reference, on its own or as
// `camera-credential import` prints it, from JSON or from a file of it.
func readCredentialReference(v string) (*api.CameraCredentialReference, error) {
	b := []byte(v)
	if !strings.HasPrefix(strings.TrimSpace(v), "{") {
		var err error
		if b, err = os.ReadFile(v); err != nil {
			return nil, err
		}
	}
	var prepared struct {
		Credential json.RawMessage `json:"credential"`
	}
	if json.Unmarshal(b, &prepared) == nil && len(prepared.Credential) != 0 {
		b = prepared.Credential
	}
	ref := &api.CameraCredentialReference{}
	// What the file holds is not said: it may be the wrong one.
	if protojson.Unmarshal(b, ref) != nil || ref.GetId() == "" || ref.GetVersion() == "" {
		return nil, errors.New("not a credential reference")
	}
	return ref, nil
}

type cameraMaterial struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// readCameraMaterial reads a camera's account from a private file, or from
// stdin when path is `-`. No error says what was read.
func readCameraMaterial(stdin io.Reader, path string) (cameraMaterial, error) {
	if path == "" {
		return cameraMaterial{}, errors.New("--material-file is required")
	}
	input := stdin
	if path != "-" {
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 64<<10 {
			return cameraMaterial{}, errors.New("credential material requires a private regular file")
		}
		file, err := os.Open(path)
		if err != nil {
			return cameraMaterial{}, errors.New("cannot open credential material")
		}
		defer file.Close()
		input = file
	}
	var v cameraMaterial
	decoder := json.NewDecoder(io.LimitReader(input, 64<<10))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&v) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return cameraMaterial{}, errors.New("invalid credential material")
	}
	return v, nil
}
