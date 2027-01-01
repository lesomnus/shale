package core

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/gate"
	"github.com/lesomnus/payday/pdid"
	"github.com/protobuf-orm/ent/dialect/sql"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/predicate"
	"github.com/lesomnus/shale/internal/ent/reader"
	"github.com/lesomnus/shale/internal/ent/site"
	"github.com/lesomnus/shale/internal/ent/sitemember"
	"github.com/lesomnus/shale/internal/identity"
)

// The two surfaces' policies (§35.2). payday supplies the wall; what each
// kind of caller may do on each surface is Shale's to say, and it is said
// here rather than in a configuration file.

// clusterServices are served on the cluster API only. No flag mounts them
// into `shale serve control`.
var clusterServices = []string{
	"/shale.NodeService/", "/shale.RelayService/", "/shale.SatelliteService/", "/shale.DeviceService/", "/shale.SinkService/",
	"/shale.SigningKeyService/", "/shale.PlacementPolicyService/", "/shale.UploadPolicyService/",
	"/shale.AddressPolicyService/", "/shale.TenantService/", "/shale.OutboxService/",
	"/shale.CertificateAuthorityService/",
}

// tenantServices are the tenant API.
var tenantServices = []string{
	"/shale.SetService/", "/shale.SourceService/", "/shale.LaminaService/", "/shale.AttemptService/",
	"/shale.SiteService/", "/shale.SiteMemberService/", "/shale.ProducerService/", "/shale.ReaderService/",
	"/shale.HolderService/", "/shale.AuditService/", "/shale.DelegationService/",
	"/shale.CameraNetworkService/", "/shale.CameraDeviceService/", "/shale.CameraAssignmentService/",
	"/shale.CameraBindingService/", "/shale.CameraJobService/", "/shale.CameraWorkerService/",
	"/shale.CameraPresetService/", "/shale.CameraPolicyService/",
	"/shale.CameraCredentialService/", "/shale.CameraCredentialVersionService/",
	"/shale.ReachService/",
}

// IsClusterService says whether a method belongs to the cluster surface.
func IsClusterService(method string) bool {
	for _, p := range clusterServices {
		if strings.HasPrefix(method, p) {
			return true
		}
	}

	return false
}

// IsTenantService says whether a method belongs to the tenant surface.
func IsTenantService(method string) bool {
	for _, p := range tenantServices {
		if strings.HasPrefix(method, p) {
			return true
		}
	}

	return false
}

// Public are the methods served without a credential: health, reflection,
// and every host's Join (§35.2).
func Public(method string) bool {
	switch method {
	case api.ProducerService_Join_FullMethodName, api.ReaderService_Join_FullMethodName, api.CameraWorkerService_Join_FullMethodName,
		api.NodeService_Join_FullMethodName, api.RelayService_Join_FullMethodName, api.SatelliteService_Join_FullMethodName:
		return true
	}

	return strings.HasPrefix(method, "/grpc.health.v1.Health/") || strings.HasPrefix(method, "/grpc.reflection.")
}

// hostOnly are the calls a host's agent alone makes: Join, which asks for
// no credential, the certificate, and what the core layer takes from an
// actor of that kind and from nobody else.
var hostOnly = map[string]bool{
	api.ProducerService_Join_FullMethodName: true, api.ProducerService_RenewCertificate_FullMethodName: true,
	api.ProducerService_Heartbeat_FullMethodName: true, api.ProducerService_Relay_FullMethodName: true,
	api.ReaderService_Join_FullMethodName: true, api.ReaderService_RenewCertificate_FullMethodName: true,
	api.ReaderService_Heartbeat_FullMethodName:  true,
	api.CameraWorkerService_Join_FullMethodName: true, api.CameraWorkerService_RenewCertificate_FullMethodName: true,
	api.CameraWorkerService_Heartbeat_FullMethodName: true, api.CameraWorkerService_Poll_FullMethodName: true,
	api.CameraWorkerService_CheckJob_FullMethodName: true, api.CameraWorkerService_ObserveJob_FullMethodName: true,
	api.NodeService_Join_FullMethodName: true, api.NodeService_RenewCertificate_FullMethodName: true,
	api.NodeService_Heartbeat_FullMethodName: true, api.NodeService_PushEvents_FullMethodName: true,
	api.SinkService_ProposeGc_FullMethodName: true,
	api.RelayService_Join_FullMethodName:     true, api.RelayService_RenewCertificate_FullMethodName: true,
	api.RelayService_Heartbeat_FullMethodName: true,
	api.SatelliteService_Join_FullMethodName:  true, api.SatelliteService_RenewCertificate_FullMethodName: true,
	api.SatelliteService_Heartbeat_FullMethodName: true, api.SatelliteService_Route_FullMethodName: true,
	api.SatelliteService_Accept_FullMethodName: true,
}

// HostOnly says whether a method is a host's agent's and nobody else's: the
// listeners a browser uses do not serve it (§35.2).
func HostOnly(method string) bool { return hostOnly[method] }

func denied(method, why string) error {
	return status.Errorf(codes.PermissionDenied, "%s: %s", method, why)
}

// closedToEveryone are generated verbs no caller may use on either
// surface: rows the system writes (§35.3). An operator holding all of Shale
// on the cluster API is no exception: what a general write would set there
// is a state nothing else agrees with just the same.
//
// No entity has an Apply (each names the verbs it has, in `proto/shale/`), so
// none is listed: a patch document would be a general write past every rule
// below, and an AddressPolicy's TSIG secret stored as written (§34.10).
func closedToEveryone(m string) bool {
	// Camera authority rows change only through validated, fenced operations.
	if strings.HasPrefix(m, "/shale.Camera") {
		for _, verb := range []string{"/Add", "/Patch", "/Erase"} {
			if strings.HasSuffix(m, verb) {
				return true
			}
		}
	}
	switch {
	case strings.HasPrefix(m, "/shale.LaminaService/"):
		return strings.HasSuffix(m, "/Add") || strings.HasSuffix(m, "/Patch") || strings.HasSuffix(m, "/Erase")
	case strings.HasPrefix(m, "/shale.AttemptService/"):
		return strings.HasSuffix(m, "/Add") || strings.HasSuffix(m, "/Patch") || strings.HasSuffix(m, "/Erase")
	case strings.HasPrefix(m, "/shale.ReaderService/"),
		strings.HasPrefix(m, "/shale.NodeService/"), strings.HasPrefix(m, "/shale.DeviceService/"),
		strings.HasPrefix(m, "/shale.SinkService/"), strings.HasPrefix(m, "/shale.SigningKeyService/"):
		// Hosts, devices, sinks, and keys are written by the system and by
		// the custom verbs of §32 (adopt, quarantine, retire, rotate, ...);
		// a general write could set a state nothing else agrees with. Keys
		// are made by Rotate.
		return strings.HasSuffix(m, "/Add") || strings.HasSuffix(m, "/Patch")
	case strings.HasPrefix(m, "/shale.CertificateAuthorityService/"):
		// The CA set changes by Rotate and the leader's steps alone (§33.5):
		// a CA written, patched or erased by hand is a bundle no host holds.
		return strings.HasSuffix(m, "/Add") || strings.HasSuffix(m, "/Patch") || strings.HasSuffix(m, "/Erase")
	case strings.HasPrefix(m, "/shale.ProducerService/"):
		// `producer patch` is the admin's, for the name, the labels and the
		// live policy (§39.3); the core layer refuses the rest of the row.
		return strings.HasSuffix(m, "/Add")
	case strings.HasPrefix(m, "/shale.RelayService/"):
		// `relay patch` is the operator's, for labels (§39.2).
		return strings.HasSuffix(m, "/Add")
	case strings.HasPrefix(m, "/shale.SatelliteService/"):
		// `satellite patch` is the operator's, for labels and the
		// relay_selector (§41.2); the core layer refuses the rest of the
		// row. A satellite row is made by its own Join.
		return strings.HasSuffix(m, "/Add")
	}

	return false
}

// Operators says what a person may change (§33.1), by what roster grants
// them: `identity.Operators` is the one a deployment runs, which asks
// `HolderService.Reaches`. An answer it could not get is an error, and an
// error is no.
type Operators interface {
	// May says whether holder of tenant may call method there.
	May(ctx context.Context, tenant, holder pdid.Id, method string) (bool, error)
	// MayOperate says whether holder may call method on the cluster API:
	// a person of the operators' tenant, granted it there.
	MayOperate(ctx context.Context, tenant, holder pdid.Id, method string) (bool, error)
	// Administers says whether holder of tenant holds all of Shale there,
	// which is what sees every site.
	Administers(ctx context.Context, tenant, holder pdid.Id) (bool, error)
}

// Company says whether a person is of the company, whom a site of kind
// COMPANY shows its cameras (§33.1): roster's answer (identity.Company),
// or, with no identity store, NoCompany, which is nobody, so a COMPANY site
// is seen by the people it names and by whoever sees every site. An answer
// it could not get is an error, and an error is no.
type Company interface {
	// Of says whether holder of tenant is of the company.
	Of(ctx context.Context, tenant, holder pdid.Id) (bool, error)
}

// NoCompany is a Company of nobody.
type NoCompany struct{}

func (NoCompany) Of(context.Context, pdid.Id, pdid.Id) (bool, error) { return false, nil }

// granted asks, failing closed: a lookup that failed is a refusal that
// says so, as Unavailable, so a caller retries rather than concluding it
// lost the right.
func granted(ctx context.Context, may func(context.Context, pdid.Id, pdid.Id, string) (bool, error), c gate.Call) error {
	ok, err := may(ctx, c.Tenant, c.Actor, c.Action)
	if err != nil {
		return status.Errorf(codes.Unavailable, "%s: cannot tell what roster grants you right now: %v", c.Action, err)
	}
	if !ok {
		return denied(c.Action, "roster grants you nothing that covers this; a role of Shale's at roster naming it, bound to you or to a group of Shale's you are in, does")
	}

	return nil
}

// TenantPolicy is the tenant API: people see their tenant; a producer or a
// reader sees its tenant and only the calls it needs.
//
// With Operators, a person calls the basics -- the reads and views about
// cameras and sites (basics) -- and the rest as far as roster grants them,
// the hosts' reads among it; with Reads too, the basics are as far as
// roster grants them as well. Without Operators, the
// rule before it: a person may do anything inside their tenant, but for
// what hands somebody a secret (May).
//
// DelegationService is an app's (§33.8): its six entries are served to
// nobody with a credential the interceptor knows, and its generated verbs
// to nobody at all.
type TenantPolicy struct {
	Operators Operators
	Reads     bool
}

var producerMay = map[string]bool{
	// The custom Snapshot rechecks current Producer/Set ownership. This does
	// not grant generated inventory Get/List/Watch or Worker job operations.
	api.CameraAssignmentService_Snapshot_FullMethodName:    true,
	api.CameraAssignmentService_Application_FullMethodName: true,
	api.CameraAssignmentService_BeginApply_FullMethodName:  true,
	api.CameraAssignmentService_Applied_FullMethodName:     true,
	api.CameraAssignmentService_ReportMedia_FullMethodName: true,
	api.SetService_Get_FullMethodName:                      true, api.SetService_List_FullMethodName: true,
	api.CameraCredentialService_Resolve_FullMethodName: true,
	api.SetService_Negotiate_FullMethodName:            true, api.SetService_Allocate_FullMethodName: true,
	api.SourceService_Get_FullMethodName: true, api.SourceService_List_FullMethodName: true,
	api.SourceService_Add_FullMethodName: true,
	api.LaminaService_Get_FullMethodName: true, api.LaminaService_Allocate_FullMethodName: true,
	api.LaminaService_Reallocate_FullMethodName: true, api.LaminaService_Renew_FullMethodName: true,
	api.LaminaService_ReportAttempt_FullMethodName: true, api.LaminaService_ReportFailure_FullMethodName: true,
	api.LaminaService_Skip_FullMethodName:  true,
	api.AttemptService_Get_FullMethodName:  true,
	api.ProducerService_Get_FullMethodName: true, api.ProducerService_Heartbeat_FullMethodName: true,
	api.ProducerService_Relay_FullMethodName: true, api.ProducerService_RenewCertificate_FullMethodName: true,
}

// A worker uses only bounded assignment/job operations. Generic Source/Lamina
// reads and tenant-wide camera CRUD never become worker capabilities.
var cameraWorkerMay = map[string]bool{
	api.CameraCredentialService_Resolve_FullMethodName:      true,
	api.CameraWorkerService_Heartbeat_FullMethodName:        true,
	api.CameraWorkerService_RenewCertificate_FullMethodName: true,
	api.CameraWorkerService_Poll_FullMethodName:             true,
	api.CameraWorkerService_CheckJob_FullMethodName:         true,
	api.CameraWorkerService_ObserveJob_FullMethodName:       true,
	api.CameraJobService_Claim_FullMethodName:               true,
	api.CameraJobService_Report_FullMethodName:              true,
	api.CameraJobService_Publish_FullMethodName:             true,
	api.CameraPresetService_ResolveForJob_FullMethodName:    true,
	api.CameraPolicyService_Observe_FullMethodName:          true,
	api.CameraPolicyService_TrustFactoryTLS_FullMethodName:  true,
	api.CameraPolicyService_VerifyTransport_FullMethodName:  true,
	api.CameraPolicyService_ObserveClock_FullMethodName:     true,
}

var readerMay = map[string]bool{
	api.SetService_Get_FullMethodName: true, api.SetService_List_FullMethodName: true, api.SetService_Live_FullMethodName: true,
	api.SourceService_Get_FullMethodName: true, api.SourceService_List_FullMethodName: true, api.SourceService_Live_FullMethodName: true,
	api.LaminaService_Get_FullMethodName: true, api.LaminaService_List_FullMethodName: true, api.LaminaService_Timeline_FullMethodName: true,
	api.LaminaService_Export_FullMethodName: true,
	api.SiteService_Get_FullMethodName:      true, api.SiteService_List_FullMethodName: true,
	api.ReaderService_Get_FullMethodName: true, api.ReaderService_Heartbeat_FullMethodName: true,
	api.ReaderService_RenewCertificate_FullMethodName: true,
}

// personMay is the reads behind the console's pages (§33.1): sets,
// cameras, live, the laminae and their timeline (which is playback and
// export), sites, producers and readers, attempts -- and the Watch that
// keeps each current. Not people, site membership, the trail, a password,
// or any write.
//
// It is the whole of what the console reads, which a hand-made viewer's
// role at roster names and the docs list, and what ListKeys says of a
// person's holds as their reads. It is not what the gate lets everybody
// call: that is basics, which leaves the hosts out.
var personMay = map[string]bool{
	api.SetService_Get_FullMethodName:         true,
	api.SetService_List_FullMethodName:        true,
	api.SetService_Watch_FullMethodName:       true,
	api.SetService_Live_FullMethodName:        true,
	api.SourceService_Get_FullMethodName:      true,
	api.SourceService_List_FullMethodName:     true,
	api.SourceService_Watch_FullMethodName:    true,
	api.SourceService_Live_FullMethodName:     true,
	api.LaminaService_Get_FullMethodName:      true,
	api.LaminaService_List_FullMethodName:     true,
	api.LaminaService_Watch_FullMethodName:    true,
	api.LaminaService_Timeline_FullMethodName: true,
	api.LaminaService_Export_FullMethodName:   true,
	api.AttemptService_Get_FullMethodName:     true,
	api.AttemptService_List_FullMethodName:    true,
	api.SiteService_Get_FullMethodName:        true,
	api.SiteService_List_FullMethodName:       true,
	api.SiteService_Watch_FullMethodName:      true,
	api.ProducerService_Get_FullMethodName:    true,
	api.ProducerService_List_FullMethodName:   true,
	api.ProducerService_Watch_FullMethodName:  true,
	api.ReaderService_Get_FullMethodName:      true,
	api.ReaderService_List_FullMethodName:     true,
	api.ReaderService_Watch_FullMethodName:    true,
}

// basics is what everybody who signs in holds where roster says what
// people may change and reads are everybody's (§33.1,
// `auth.operators.reads: everybody`): the reads and views that are about
// cameras and sites -- sets, sources and laminae, their live view,
// timeline and export, upload attempts, and the sites. It is keyScopeMay,
// what a list of cameras confines, and the three reads of SiteService.
//
// The gate lets every person call these with no role, and Shale writes
// the same list down at roster as a role of its own that everybody holds
// through a group of its own (identity.Basics), so that what the gate lets
// everybody do is what roster knows everybody holds, and a token can be
// given it.
//
// The hosts' reads are not among them, though the console reads them
// (personMay): a producer's and a reader's rows carry the host's hardware
// id, hostname, the address it joined from and its certificate, and a
// reader's rows are not narrowed by site at all, so they are an operator's
// to hand out, a role of Shale's naming them, as any other call is. A host
// service is never added here (TestBasicsAreCamerasAndSites).
var basics = func() map[string]bool {
	out := map[string]bool{
		api.SiteService_Get_FullMethodName:   true,
		api.SiteService_List_FullMethodName:  true,
		api.SiteService_Watch_FullMethodName: true,
	}
	for m := range keyScopeMay {
		out[m] = true
	}

	return out
}()

// Basic says whether a method is one everybody who signs in holds where
// reads are everybody's (basics).
func Basic(method string) bool { return basics[method] }

// BasicMethods is every method everybody who signs in holds where reads
// are everybody's, sorted: the methods of the role Shale writes at roster
// for them (identity.BasicsRole).
func BasicMethods() []string {
	out := make([]string, 0, len(basics))
	for m := range basics {
		out = append(out, m)
	}
	slices.Sort(out)

	return out
}

// ownKeys are a person's keys for Shale, made, listed and ended by the
// person for themselves (§33.1): every person may call them on the tenant
// API whatever roles they hold, and `reads: granted` too, since what they
// are about is the caller's own and nobody else's. A key may call them
// where its methods name them. The cluster API serves none of them: an
// operator ends somebody else's key at roster.
var ownKeys = map[string]bool{
	api.HolderService_BeginKey_FullMethodName: true,
	api.HolderService_PollKey_FullMethodName:  true,
	api.HolderService_ListKeys_FullMethodName: true,
	api.HolderService_EndKey_FullMethodName:   true,
}

// ownReaches is a person's own lists of cameras (Reach, §33.1): every
// person adds, reads, changes and erases their own, whatever roles they
// hold, and nobody else's -- which the scope holds them to (Reaches), as
// the core layer holds what they put in one to what they see. The cluster
// API serves none of it.
func ownReaches(m string) bool { return strings.HasPrefix(m, "/shale.ReachService/") }

// keyScopeMay is what a key that carries a list of cameras may call
// (§33.1, *A key narrowed to some cameras*): the reads and views a list
// confines, each held to it by the scope beside the wall (Reaches) and,
// where a token is signed, by what the scope answers when it is signed.
//
// A key that carries a list is refused everything else, at BeginKey and at
// the door, whatever its methods say: a key said to reach two cameras that
// could erase a third source, read a producer's inventory or change a
// policy would not be narrowed. The scope confines what it can be shown to
// confine, and nothing else is let through on its word.
//
// A method is added here only with a test of its row in §33.1's table of
// paths (TestKeyNarrowedToCameras): the scope covers more entities than
// this offers -- a camera's binding, by its source -- and holds them if the
// table grows, but a path with no test is not offered to a narrowed key.
var keyScopeMay = map[string]bool{
	api.SourceService_Get_FullMethodName:      true,
	api.SourceService_List_FullMethodName:     true,
	api.SourceService_Watch_FullMethodName:    true,
	api.SourceService_Live_FullMethodName:     true,
	api.SetService_Get_FullMethodName:         true,
	api.SetService_List_FullMethodName:        true,
	api.SetService_Watch_FullMethodName:       true,
	api.SetService_Live_FullMethodName:        true,
	api.LaminaService_Get_FullMethodName:      true,
	api.LaminaService_List_FullMethodName:     true,
	api.LaminaService_Watch_FullMethodName:    true,
	api.LaminaService_Timeline_FullMethodName: true,
	api.LaminaService_Export_FullMethodName:   true,
	api.AttemptService_Get_FullMethodName:     true,
	api.AttemptService_List_FullMethodName:    true,
}

// KeyScopeMay says whether a key that carries a list of cameras may call a
// method (keyScopeMay).
func KeyScopeMay(method string) bool { return keyScopeMay[method] }

// KeyScopeMethods is every method a key that carries a list of cameras may
// call, sorted.
func KeyScopeMethods() []string {
	out := make([]string, 0, len(keyScopeMay))
	for m := range keyScopeMay {
		out = append(out, m)
	}
	slices.Sort(out)

	return out
}

// scopedKey says whether a call came with a key that carries a scope.
func scopedKey(ctx context.Context) bool {
	f, ok := frame.From(ctx)

	return ok && f.TokenScope() != ""
}

// OwnKeys says whether a method is one of a person's own keys' (ownKeys).
func OwnKeys(method string) bool { return ownKeys[method] }

// PersonMay says whether a method is one of the console's reads
// (personMay). Everybody is let call the basics of them (Basic).
func PersonMay(method string) bool { return personMay[method] }

func (p TenantPolicy) May(ctx context.Context, c gate.Call) error {
	m := c.Action
	if IsClusterService(m) {
		return denied(m, "not served on the tenant API")
	}
	if scopedKey(ctx) && !keyScopeMay[m] {
		// Whatever the key's methods say: what a list of cameras cannot
		// confine, a key that carries one does not call.
		return denied(m, "this key carries a list of cameras, and such a key calls only the reads and views a list confines: "+
			"sources, sets, laminae and attempts, their live view, timeline and export")
	}
	if closedToEveryone(m) {
		return denied(m, "written by the system, not by a caller")
	}
	if strings.HasPrefix(m, "/shale.DelegationService/") {
		return denied(m, "an app calls this with its exchange token and nothing else (§33.8)")
	}

	switch kindOf(c.Actor) {
	case DomProducer:
		if !producerMay[m] {
			return denied(m, "not something a producer does")
		}
	case DomCameraWorker:
		if !cameraWorkerMay[m] {
			return denied(m, "not something a camera worker does")
		}
	case DomReader:
		if !readerMay[m] {
			return denied(m, "not something a reader does")
		}
	case DomHolder:
		if m == api.HolderService_Me_FullMethodName || ownKeys[m] || ownReaches(m) {
			return nil
		}
		if p.Operators != nil {
			// The basics are everybody's, unless reads are granted too;
			// the rest is what roster grants (§33.1), the hosts' reads
			// among it. The list is basics and not the console's whole
			// (personMay): the same list is what Shale writes at roster
			// as everybody's role, so what passes here with no role is
			// what a token of theirs can be given.
			if basics[m] && !p.Reads {
				return nil
			}

			return granted(ctx, p.Operators.May, c)
		}
		// A person may do the rest, inside their tenant, except what
		// hands somebody a secret (§33.1). Recovering a camera's credential
		// hands the caller its plaintext -- the administrator, management
		// or streaming password of a camera -- and it is an operator's:
		// with nobody named one, nobody has it, whoever they are of the
		// tenant. A camera worker's and a producer's delivery are decided
		// above, by their kind.
		if m == api.CameraCredentialService_Resolve_FullMethodName {
			return denied(m, "recovering a camera's credential is an operator's act, and this deployment names no operators (auth.operators)")
		}
	default:
		return denied(m, "not served to this kind of host")
	}

	return nil
}

func (TenantPolicy) Where(_ context.Context, c gate.Call) (frame.Tenants, error) {
	return frame.Only(c.Tenant), nil
}

// ClusterPolicy is the cluster API: operators see everything; nodes,
// relays and satellites do their own work and nothing more.
//
// Operators are the people of the operators' tenant whom roster grants all
// of Shale there, when Operators is set; the people of ClusterTenant when it
// is not (§33.1). It is all of Shale on every call and not as far as roster
// grants: Where is every tenant here, so a grant of one tenant service
// would be that service in every tenant at once. A narrower grant is used
// on the tenant API, inside the person's own tenant.
//
// What no caller may write on the tenant API is closed here too, and so is
// DelegationService, which is an app's on the tenant API alone (§33.8).
type ClusterPolicy struct {
	ClusterTenant pdid.Id
	Operators     Operators
}

var nodeMay = map[string]bool{
	api.NodeService_Get_FullMethodName: true, api.NodeService_Heartbeat_FullMethodName: true,
	api.NodeService_PushEvents_FullMethodName: true, api.NodeService_RenewCertificate_FullMethodName: true,
	api.NodeService_Resolve_FullMethodName: true,
	api.SinkService_Get_FullMethodName:     true, api.SinkService_List_FullMethodName: true, api.SinkService_ProposeGc_FullMethodName: true,
	api.DeviceService_Get_FullMethodName: true, api.DeviceService_List_FullMethodName: true,
	api.SigningKeyService_Get_FullMethodName: true, api.SigningKeyService_List_FullMethodName: true, api.SigningKeyService_Watch_FullMethodName: true,
}

var relayMay = map[string]bool{
	api.RelayService_Get_FullMethodName: true, api.RelayService_Heartbeat_FullMethodName: true,
	api.RelayService_RenewCertificate_FullMethodName: true,
	api.SigningKeyService_Get_FullMethodName:         true, api.SigningKeyService_List_FullMethodName: true, api.SigningKeyService_Watch_FullMethodName: true,
}

// satelliteMay is what a satellite does on the cluster API (§41): its own
// heartbeat and certificate, the routes to the nodes its producers' tokens
// name, and the key set it verifies those tokens with. Nothing that reads
// a tenant's rows: the producers it serves are in its heartbeat's answer.
//
// Under `retain: accepted` it delivers what it took in a producer's stead
// (§41.9): it records itself as a lamina's holder (Accept), and makes the
// producer's lamina calls, Renew, ReportAttempt, Reallocate, ReportFailure
// and, after a lamina it holds, Allocate. The core layer takes them only for a
// lamina whose set's producer is assigned to the satellite now, and in that
// producer's name.
var satelliteMay = map[string]bool{
	api.SatelliteService_Get_FullMethodName: true, api.SatelliteService_Heartbeat_FullMethodName: true,
	api.SatelliteService_RenewCertificate_FullMethodName: true, api.SatelliteService_Route_FullMethodName: true,
	api.SatelliteService_Accept_FullMethodName: true,
	api.SigningKeyService_Get_FullMethodName:   true, api.SigningKeyService_List_FullMethodName: true, api.SigningKeyService_Watch_FullMethodName: true,
	api.LaminaService_Renew_FullMethodName: true, api.LaminaService_ReportAttempt_FullMethodName: true,
	api.LaminaService_Reallocate_FullMethodName: true, api.LaminaService_ReportFailure_FullMethodName: true,
	api.LaminaService_Allocate_FullMethodName: true,
}

func (p ClusterPolicy) May(ctx context.Context, c gate.Call) error {
	m := c.Action
	if closedToEveryone(m) {
		return denied(m, "written by the system, not by a caller")
	}
	if strings.HasPrefix(m, "/shale.DelegationService/") {
		return denied(m, "an app calls this on the tenant API with its exchange token and nothing else (§33.8)")
	}
	if ownKeys[m] {
		return denied(m, "a person's keys for Shale are their own, on the tenant API; an operator ends somebody else's at roster")
	}
	if ownReaches(m) {
		return denied(m, "a person's lists of cameras are their own, on the tenant API")
	}
	switch kindOf(c.Actor) {
	case DomNode:
		if !nodeMay[m] {
			return denied(m, "not something a node does")
		}
	case DomRelay:
		if !relayMay[m] {
			return denied(m, "not something a relay does")
		}
	case DomSatellite:
		if !satelliteMay[m] {
			return denied(m, "not something a satellite does")
		}
	case DomHolder:
		switch {
		case p.Operators != nil:
			// All of Shale, asked on every call rather than only at sign-in:
			// a grant taken away ends here within the TTL, and a session that
			// came by some other road than the cluster sign-in is still asked.
			ok, err := p.Operators.MayOperate(ctx, c.Tenant, c.Actor, identity.Everything)
			if err != nil {
				return status.Errorf(codes.Unavailable, "%s: cannot tell what roster grants you right now: %v", m, err)
			}
			if !ok {
				return denied(m, "the cluster API serves operators: people of the operators' tenant whom roster grants all of Shale ("+identity.Everything+"), a role of Shale's")
			}
		case p.ClusterTenant.IsZero():
			// No cluster tenant is known here yet: nobody is an operator,
			// rather than everybody (§33.7).
			return denied(m, "the cluster tenant is not known yet; there are no cluster operators until it is")
		case c.Tenant != p.ClusterTenant:
			return denied(m, "the cluster API serves cluster operators")
		}
	default:
		return denied(m, "not served to this kind of host")
	}

	return nil
}

func (ClusterPolicy) Where(_ context.Context, c gate.Call) (frame.Tenants, error) {
	return frame.Everything, nil
}

// Sites answers which sites a caller may see (§33.1), and is the one place
// a person's are decided.
//
// A person sees every site who sees every site: where roster says what
// people may change (`auth.operators`), whoever it grants all of Shale, and
// nobody by their row's all_sites; where it does not, whoever's row has
// all_sites. Anybody else sees the sites said EVERYBODY, the sites said
// COMPANY if they are of the company (Company), and the sites whose
// SiteMember rows name them, whatever those say.
//
// A reader with all_sites sees every site, otherwise its SiteMember rows; a
// camera worker its adopted site; a producer its set's site, or every site
// when it has none, read at each call and never kept; a node, a relay or a satellite every site. A row with
// no site (a set, a source, a lamina, a producer) matches no site, so only
// whoever sees every site sees it.
//
// An answer is kept for sitesTTL per caller and not forgotten when a site
// or a membership is written: a site's kind changed, a membership added or
// taken away, a grant of roster's, is seen within it (and Administers'
// own remembering), as it is for the person's session, their keys and the
// delegations made in their name alike, which share one entry. Ten
// seconds is enough: what it holds back is an administrator's change, not
// the person's, so somebody who loses a site reads it for ten seconds more
// at the most, as they could the moment before; and a page's every read
// does not ask the database again.
type Sites struct {
	d *Deps
	// Operators, where roster says what people may change.
	Operators Operators

	mu    sync.Mutex
	cache map[pdid.Id]sitesEntry
}

type sitesEntry struct {
	at  time.Time
	all bool
	ids []pdid.Id
}

const sitesTTL = 10 * time.Second

// NewSites makes the membership lookup.
func NewSites(d *Deps) *Sites {
	return &Sites{d: d, cache: map[pdid.Id]sitesEntry{}}
}

// ent and own read through the transaction the call is in, if it is in one,
// as Core's do: the wall asks for a caller's sites at every read, those
// inside a transaction too, and a read through the pool there takes a
// second connection while the first is held. SQLite's memdb (the sandbox's)
// refuses it outright, and a pool with none left waits for itself.
func (s *Sites) ent(ctx context.Context) *ent.Client {
	if v, ok := ctx.Value(txKey{}).(txBound); ok {
		return v.ent
	}

	return s.d.Ent
}

func (s *Sites) own(ctx context.Context) api.Server {
	if v, ok := ctx.Value(txKey{}).(txBound); ok {
		return v.own
	}

	return s.d.Own
}

// Of is the frame.Sets payday's Grouped scope reads.
func (s *Sites) Of(ctx context.Context) (vs []uuid.UUID, all bool, err error) {
	f, ok := frame.From(ctx)
	if !ok {
		return nil, false, status.Error(codes.Unauthenticated, "no frame")
	}
	now := s.d.now()

	s.mu.Lock()
	e, ok := s.cache[f.Actor]
	s.mu.Unlock()
	if ok && now.Sub(e.at) < sitesTTL {
		return uuidsOf(e.ids, pdid.Id.Uuid), e.all, nil
	}

	e = sitesEntry{at: now}
	switch kindOf(f.Actor) {
	case DomHolder:
		all, err := s.everySite(ctx, f)
		if err != nil {
			return nil, false, err
		}
		if all {
			e.all = true
			break
		}
		if e.ids, err = s.ofPerson(ctx, f); err != nil {
			return nil, false, err
		}
	case DomCameraWorker:
		// The site approved at adoption is the maximum scope; assignments narrow it
		// further inside each execution RPC. An unassigned worker has no all-sites flag.
		// Read each time and not kept, as a producer's: a set placed in a
		// site moves the worker of its cameras with it (Place).
		w, err := s.own(ctx).CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: api.CameraWorkerRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, false, err
		}
		if len(w.GetSite().GetId()) > 0 {
			return []uuid.UUID{mustId(w.GetSite().GetId()).Uuid()}, false, nil
		}

		return nil, false, nil
	case DomReader:
		// A reader is a host and nobody: a site's kind says which people see
		// it, and a reader sees the sites it is a member of and no more.
		r, err := s.ent(ctx).Reader.Query().Where(reader.IdEQ(f.Actor.Uuid())).Only(ctx)
		if err != nil {
			return nil, false, err
		}
		if r.AllSites {
			e.all = true
			break
		}
		ms, err := s.ent(ctx).SiteMember.Query().Where(sitemember.ReaderIdEQ(f.Actor.Uuid())).All(ctx)
		if err != nil {
			return nil, false, err
		}
		for _, m := range ms {
			e.ids = append(e.ids, pdid.Id(m.SiteId))
		}
	case DomProducer:
		// Read each time and not kept: a set placed in a site moves its
		// producer with it (Place), and a producer told its old site for
		// ten seconds, on every control plane that kept it, would be
		// refused its own set while it records. One read by key a call.
		p, err := s.own(ctx).Producer().Get(ctx, api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, false, err
		}
		if len(p.GetSite().GetId()) == 0 {
			return nil, true, nil
		}

		return []uuid.UUID{mustId(p.GetSite().GetId()).Uuid()}, false, nil
	default:
		e.all = true
	}

	// What a transaction read may be what it wrote and then takes back.
	if _, in := ctx.Value(txKey{}).(txBound); !in {
		s.mu.Lock()
		s.cache[f.Actor] = e
		s.mu.Unlock()
	}

	return uuidsOf(e.ids, pdid.Id.Uuid), e.all, nil
}

// everySite says whether a person sees every site: where roster says what
// people may change, whoever it grants all of Shale (a failed lookup is
// no, as everywhere), and nobody by their row; where it does not, whoever's
// row has all_sites, from the frame or else read.
func (s *Sites) everySite(ctx context.Context, f *frame.Frame) (bool, error) {
	return everySite(ctx, s.Operators, s.own(ctx), f)
}

// ofPerson is the sites of a person who does not see every site: the
// tenant's sites said EVERYBODY, those said COMPANY if they are of the
// company, and those they are a member of. An erased site gives nobody
// anything by its kind; a membership counts as it always has.
//
// Two queries, and roster only when it can matter: the EVERYBODY sites and
// the memberships, then the COMPANY sites not among them. Only when there
// is one is Company asked -- so a tenant with no site said COMPANY never
// asks roster about anybody's address, and neither does a person who sees
// every COMPANY site by a membership. Both read the sites' identifiers
// only; what the wall shows is still these and no more.
func (s *Sites) ofPerson(ctx context.Context, f *frame.Frame) ([]pdid.Id, error) {
	ids, err := s.ent(ctx).Site.Query().Where(
		site.TenantIdEQ(f.Tenant.Uuid()),
		site.Or(
			site.And(site.DateErasedIsNil(), site.VisibilityEQ(int32(api.SiteVisibility_SITE_VISIBILITY_EVERYBODY))),
			memberOf(f.Actor.Uuid()),
		),
	).Ids(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]pdid.Id, 0, len(ids))
	for _, id := range ids {
		out = append(out, pdid.Id(id))
	}
	if s.d.Company == nil {
		return out, nil
	}

	company, err := s.ent(ctx).Site.Query().Where(
		site.TenantIdEQ(f.Tenant.Uuid()),
		site.DateErasedIsNil(),
		site.VisibilityEQ(int32(api.SiteVisibility_SITE_VISIBILITY_COMPANY)),
	).Ids(ctx)
	if err != nil {
		return nil, err
	}
	company = slices.DeleteFunc(company, func(id uuid.UUID) bool { return slices.Contains(ids, id) })
	if len(company) == 0 {
		return out, nil
	}
	// A failed lookup is no, as everywhere.
	if is, err := s.d.Company.Of(ctx, f.Tenant, f.Actor); !is || err != nil {
		return out, nil
	}
	for _, id := range company {
		out = append(out, pdid.Id(id))
	}

	return out, nil
}

// memberOf is the sites a SiteMember row names holder in.
func memberOf(holder uuid.UUID) predicate.Site {
	return predicate.Site(func(q *sql.Selector) {
		t := sql.Table(sitemember.Table)
		q.Where(sql.In(q.C(site.FieldId), sql.Select(t.C(sitemember.FieldSiteId)).From(t).Where(sql.EQ(t.C(sitemember.FieldHolderId), holder))))
	})
}
