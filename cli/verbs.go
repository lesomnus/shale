package cli

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// verbHelp is what `--help` says of a custom verb: the line beside its name,
// what it does, and a command line that uses it. The fields its request
// takes are not written here; they are read off the schema (requestFields).
type verbHelp struct {
	brief, long, example string
}

// verbs is the help of every verb of `custom`, by the same path. A verb
// with none is a test's failure (TestEveryCustomVerbHasHelp), and so is an
// example the command line does not take (docs_test.go).
var verbs = map[string]verbHelp{
	"camera-assignment/snapshot": {"what a producer is told to record", "The cameras of an assignment as its producer is given them, and their revision.",
		`shale camera-assignment snapshot <assignment>`},
	"camera-credential/revoke": {"revoke one version of a camera's credential", "No machine is handed the version again. The camera's own account is not changed.",
		`shale camera-credential revoke - < front-door-ref.json`},
	"camera-preset/create": {"write a revision of a preset, in full", "`shale camera-preset publish` does this from a YAML file.",
		`shale camera-preset create - < preset.json`},
	"camera-policy/create": {"write a revision of a network's enrollment policy", "The policy is in force once it is activated.",
		`shale camera-policy create - < camera-policy.json`},
	"camera-policy/activate": {"put a policy in force on its network", "expected_network_version is the network's date_updated as last read; a network that changed since is refused.",
		`shale camera-policy activate <policy> '{"expected_network_version":"2026-11-09T12:00:00Z"}'`},
	"camera-policy/enroll": {"make the job that sets a camera up by a policy", "Asking again with another request_key makes a new job for the same camera.",
		`shale camera-policy enroll '{"binding":{"id":"<binding>"},"policy":{"id":"<policy>"},"request_key":"front-door-1"}'`},
	"camera-policy/approve-tls": {"accept the key a camera's job stopped on", "Writes a policy revision with that key, activates it, and makes a job that continues.",
		`shale camera-policy approve-tls <job> '{"spki_sha256":"sha256:<key>","expected_network_version":"2026-11-09T12:00:00Z"}'`},
	"camera-device/observe": {"record what a camera was seen to be", "expected_version is the device's date_updated as last read.",
		`shale camera-device observe <device> '{"expected_version":"2026-11-09T12:00:00Z","identity":{"authenticated":true,"manufacturer":"Acme","serial":"0001"}}'`},
	"camera-job/cancel": {"end an unfinished camera job", "The camera's binding and its recording stay as they are.",
		`shale camera-job cancel <job>`},
	"camera-job/resume": {"offer a parked or waiting camera job to its worker again", "Its failures are forgotten; its inputs and its checkpoint are kept.",
		`shale camera-job resume <job>`},
	"camera-worker/adopt": {"accept a camera worker that asked to join", "Check the key fingerprint against the one in the worker's log first (§33.4).",
		`shale camera-worker adopt @acme/<alias> '{"site":"@acme/<site>"}'`},
	"camera-worker/revoke": {"end a camera worker's membership", "expected_version is the worker's date_updated as last read.",
		`shale camera-worker revoke @acme/<alias> '{"expected_version":"2026-11-09T12:00:00Z"}'`},

	"node/adopt": {"accept a storage node that asked to join", "Check the key fingerprint against the one in the node's log first (§33.4). `shale node pending` lists who is waiting.",
		`shale node adopt @<alias>`},
	"node/resolve": {"the addresses a caller would be given for a node", "What the active address policy answers (§34.10). `from` is the caller's address, this connection's when absent.",
		`shale node resolve @<alias> '{"from":"192.0.2.10"}'`},
	"relay/adopt": {"accept a relay that asked to join", "Check the key fingerprint against the one in the relay's log first (§33.4).",
		`shale relay adopt @<alias>`},
	"relay/assign": {"move a producer to a relay", "The producer stays there while the relay is up (§39.2).",
		`shale relay assign @<alias> '{"producer":{"id":"<producer>"}}'`},
	"satellite/adopt": {"accept a satellite that asked to join", "Check the key fingerprint against the one in the satellite's log first (§33.4).",
		`shale satellite adopt @<alias>`},
	"satellite/assign": {"move a producer to a satellite", "The producer stays there while the satellite is up (§41.2).",
		`shale satellite assign @<alias> '{"producer":{"id":"<producer>"}}'`},
	"producer/adopt": {"accept a producer that asked to join, for a set", "The set is what its cameras are recorded into. Check the key fingerprint against the one in the producer's log first (§33.4).",
		`shale producer adopt @acme/<alias> '{"set":"@acme/<set>"}'`},
	"reader/adopt": {"accept a reader that asked to join", "`sites` is what it may read; with none, the whole tenant.",
		`shale reader adopt @acme/<alias> '{"sites":["@acme/<site>"]}'`},

	"set/negotiate": {"agree what the sources of a set may upload", "What a producer calls: a proposed profile in, the agreed one and what was adjusted out (§12.6).",
		`shale set negotiate @acme/<set> '{"preview":true}'`},
	"set/allocate": {"allocate the next laminae of every source of a set", "What a producer calls: places and upload tokens, up to the horizon (§12.1).",
		`shale set allocate @acme/<set> '{"horizon_seconds":60}'`},
	"set/live": {"the live endpoints and view tokens of a set", "One for each source (§39.4). `shale live <set>` watches with them.",
		`shale set live @acme/<set>`},
	"source/live": {"the live endpoint and view token of a source", "See §39.4.",
		`shale source live @acme/<source>`},
	"lamina/allocate": {"allocate one lamina for a segment of a source", "What a producer calls. Asked twice for one segment, it answers the same lamina (§12.1).",
		`shale lamina allocate '{"source":"@acme/<source>"}'`},
	"lamina/reallocate": {"another place for a lamina whose upload failed", "What a producer calls (§13).",
		`shale lamina reallocate <lamina>`},
	"lamina/renew": {"a fresh token for an upload under way", "What a producer calls (§12.1).",
		`shale lamina renew <lamina> '{"attempt":{"id":"<attempt>"}}'`},
	"lamina/report-attempt": {"say one attempt at a lamina failed", "What a producer calls; it counts toward the device's health, and the lamina stays PENDING (§13, §27).",
		`shale lamina report-attempt <lamina> '{"attempt":{"id":"<attempt>"},"failure_reason":"connection reset"}'`},
	"lamina/report-failure": {"give a lamina up: it becomes LOST", "What a producer calls when no place took it (§13).",
		`shale lamina report-failure <lamina> '{"reason":"every candidate refused"}'`},
	"lamina/timeline": {"what is stored of a set or a source over a time, and the gaps", "Names exactly one of set and source. A page at a time: `next` of one answer is `after` of the next request (§17, §19).",
		`shale lamina timeline '{"set":"@acme/<set>","date_from":"2026-10-01T00:00:00Z","date_to":"2026-10-01T01:00:00Z","size":50}'`},
	"lamina/export": {"a short-lived URL that downloads a source's recording as one MP4", "Off unless the deployment sets `export.enabled` (docs/mp4-export.md).",
		`shale lamina export '{"source":"@acme/<source>","date_from":"2026-10-01T00:00:00Z","date_to":"2026-10-01T00:10:00Z"}'`},

	"sink/adopt": {"attach a sink to the node it was moved to", "For a device pulled from one node and put in another (§28.3). `shale sink pending` lists them.",
		`shale sink adopt @<sink> '{"node":"@<node>"}'`},
	"sink/retire": {"write no more to a sink", "What it holds is read until it expires (§28.4).",
		`shale sink retire @<sink>`},
	"sink/reconcile": {"compare a sink with the index", "The leader asks the node what it holds; `full` begins from the start rather than from the last commit known (§29).",
		`shale sink reconcile @<sink> '{"full":true}'`},
	"sink/gc": {"ask for a GC round on a sink", "The leader runs it through the node (§21). `shale gc run` also waits for it.",
		`shale sink gc @<sink>`},
	"gc/run": {"run a GC round on a sink, and wait for it", "The leader runs it through the node (§21). What was proposed, deleted and reclaimed is in the leader's log, as `gc round`.",
		`shale gc run @<sink>`},
	"device/quarantine": {"write no more to a device until it is released", "What it holds is still read (§27).",
		`shale device quarantine @<device> '{"reason":"clicking"}'`},
	"device/release": {"put a quarantined device back, on probation", "After a cable was reseated, say (§27).",
		`shale device release @<device> '{"reason":"cable reseated"}'`},
	"device/retire": {"never write to a device again", "What it holds is read until it expires (§27).",
		`shale device retire @<device> '{"reason":"end of life"}'`},
	"device/declare-dead": {"give a device up: every lamina on it becomes LOST", "Not undone. For a device that will not be read again; one that is only away is left as it is, and its laminae read as unavailable (§28.2).",
		`shale device declare-dead @<device> '{"reason":"the volume goes back"}'`},
	"device/locate": {"light a device's bay LED", "So that the right one is pulled; `off` puts it out (§27).",
		`shale device locate @<device> '{"off":true}'`},

	"signing-key/rotate": {"replace the key access tokens are signed with", "The new key signs once every live node holds it. `immediate` retires the old one at once, for a key that leaked (§33.3).",
		`shale signing-key rotate '{"immediate":true}'`},
	"ca/rotate": {"begin a rollover to a new CA", "It goes on by itself; `shale ca status` says where it is (§33.5).",
		`shale ca rotate`},
	"ca/status": {"where a CA rollover is, and the hosts it waits for", "With the bundle and its hash, which a host's ca_hash names (§33.5).",
		`shale ca status`},
	"placement-policy/activate": {"put a placement policy in force", "One is active at a time (§11).",
		`shale placement-policy activate @<policy>`},
	"upload-policy/activate": {"put an upload policy in force", "One is active at a time (§12.6).",
		`shale upload-policy activate @<policy>`},
	"address-policy/activate": {"put an address policy in force", "It takes effect once every live node holds a certificate for its new names (§34.10).",
		`shale address-policy activate @<policy>`},
}

// requestFields lists what the REQ of a method takes, `ref` aside, which is
// the command's own argument: one field to a line, with what it holds.
func requestFields(method string) string {
	i := strings.LastIndexByte(method, '.')
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(method[:i]))
	if err != nil {
		return ""
	}
	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return ""
	}
	md := sd.Methods().ByName(protoreflect.Name(method[i+1:]))
	if md == nil {
		return ""
	}
	fs := md.Input().Fields()
	wide := 0
	for i := range fs.Len() {
		wide = max(wide, len(fs.Get(i).Name()))
	}
	var b strings.Builder
	for i := range fs.Len() {
		if f := fs.Get(i); f.Name() != "ref" {
			fmt.Fprintf(&b, "\n      %-*s  %s", wide, f.Name(), fieldKind(f))
		}
	}

	return b.String()
}

func fieldKind(f protoreflect.FieldDescriptor) string {
	var v string
	switch f.Kind() {
	case protoreflect.MessageKind:
		name := string(f.Message().Name())
		switch {
		case f.Message().FullName() == "google.protobuf.Timestamp":
			v = "a time, RFC 3339"
		case strings.HasSuffix(name, "Ref"):
			v = article(strings.TrimSuffix(name, "Ref"))
			switch by := f.Message().Fields(); {
			case tenanted(f.Message()):
				v += `: "@tenant/alias", or {"id":"<id>"}`
			case by.ByName("alias") != nil:
				v += `: "@alias", or {"id":"<id>"}`
			default:
				v += `: {"id":"<id>"}`
			}
		default:
			v = article(name) + " object"
		}
	case protoreflect.EnumKind:
		var vs []string
		for i := range f.Enum().Values().Len() {
			if e := f.Enum().Values().Get(i); e.Number() != 0 {
				vs = append(vs, string(e.Name()))
			}
		}
		v = "one of " + strings.Join(vs, ", ")
	case protoreflect.BoolKind:
		v = "true or false"
	case protoreflect.StringKind:
		v = "text"
	case protoreflect.BytesKind:
		v = "bytes, base64"
	default:
		v = "a number"
	}
	if f.IsList() {
		v = "a list, each " + v
	}

	return v
}

func article(noun string) string {
	if noun != "" && strings.ContainsRune("AEIOU", rune(noun[0])) {
		return "an " + noun
	}

	return "a " + noun
}

// tenanted says whether a reference names a row within a tenant.
func tenanted(m protoreflect.MessageDescriptor) bool {
	f := m.Fields().ByName("slug")

	return f != nil && f.Message() != nil && f.Message().Fields().ByName("tenant") != nil
}
