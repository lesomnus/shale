# Shale — API

## 35. API

The Control Plane speaks **resource-oriented gRPC**, built with
[payday](https://github.com/lesomnus/payday). Storage Nodes speak **HTTP**
(HTTP/1.1, HTTP/2, and HTTP/3 over QUIC) to move lamina bytes, and serve a
small **control API** (gRPC) that only the Control Plane calls
([§35.7](#357-storage-node-control-api)). Relays take streams from
producers over gRPC and serve viewers over WHEP
([§35.8](#358-relay-ingest-and-whep)). Satellites serve a node's upload
paths to producers and forward them to the nodes
([§35.9](#359-satellite-upload-proxy)).

### 35.1 Conventions

Shale follows payday's contract. Each entity is declared once in a schema
proto, and its service, messages, database schema, server, CLI verbs, and
TypeScript client are generated from that declaration.

| Element | Meaning |
|---|---|
| `<E>Service` | one service per entity, with only the verbs the schema declares: `Add`, `Get`, `Patch`, `Erase`, `List`, `Watch` |
| `<E>Ref` | names a row: `oneof { bytes id; <E>RefBySlug slug }` |
| `<E>Select` | the fields a `Get` answers with |
| `List` | `filters` (refs) + `size` + `after`; the answer carries `next`. The cursor names the last row read, so rows added meanwhile are neither skipped nor repeated |
| `Watch` | the first message is a snapshot; after that each message is the **current state** of a changed row, never a delta. An absent value means the row left the caller's view |
| `Patch` | optimistic locking on `date_updated`; skipping the check requires `date_updated_force` |
| `Erase` | answers `erased: bool`; "already gone", "never existed", and "not yours" are one answer |
| Custom RPCs | operations that mean something are their own RPCs, added to the entity's service in an overlay (`*_svc.ext.proto`), not expressed as a `Patch` |
| Errors | gRPC status; invalid input carries field paths in `google.rpc.BadRequest` |
| Several writes at once | an RPC of shale's own that names the act and writes them in one transaction (e.g. `CameraBindingService.Bind`, a binding and its source); payday has no batch |

**Identifiers** are payday's UUIDv8: time-ordered, with one **domain byte**
naming the entity kind, so a reference of the wrong kind is refused at the
edge. A `lamina_id` is therefore also a creation timestamp.

**Slugs** are the names people write: `@TENANT/ALIAS#DOMAIN`. In a
single-organization deployment the tenant is implied by the caller, so
`cam-03#source` is enough ([§7](02-data-model.md#7-source-set-zone-epoch)).

**Rate limits.** Every RPC is counted per caller: per actor for hosts and
people, and per tenant on top of that (`rpc_rate`,
[§36.1](13-configuration.md#361-configuration-reference)). A caller over its
rate is answered `RESOURCE_EXHAUSTED` with a retry delay.

**General writes.** Each entity names the generated verbs it has
(`rpc` in its `(orm.message)`, `proto/shale/`): the ones something of
Shale's calls or serves, and no more. No entity has an `Apply`, the
patch document, since nothing here writes with one. Shale serves `Patch`
for the rows [§32](09-operations.md#32-cli--processes) says people and
operators edit (a set's retention and placement, a source, a site, a
person, a tenant's share, a relay's labels, a producer's live policy, the
policies) and keeps it closed for what the system writes (laminae,
attempts) and for readers, nodes, devices, sinks, and keys, whose states
move only through their own verbs; a producer's or a relay's `Patch`
takes the fields a person owns and refuses the rest of the row. An entity
nothing erases has no `Erase` (the camera rows but a worker, a device, a
sink, a key, the policies, a delegation); a site membership, which is
made and taken away, has no `Patch`, and a camera preset or policy, a
revision written once, neither.

### 35.2 Two API surfaces

The Control Plane serves two gRPC surfaces from **separate entry points**,
following payday's advice that a path able to see every tenant must not exist
in the public server at all
([§34.1](11-deployment.md#341-one-binary-one-command-per-role)).

| Surface | Entry point | Callers | Tenant wall | Exposure |
|---|---|---|---|---|
| **Tenant API** | `shale serve control` | producers, readers, people, tenant admins | **on**: a caller sees only its own tenant | may face the internet |
| **Cluster API** | `shale serve cluster` | Storage Nodes, relays, satellites, cluster operators | spans all tenants; writes global entities | **internal network only** |

Who may call what on each surface is `server/core/gatepolicy.go`, and it is
code rather than configuration, with one switch
([§33.1](10-security.md#331-trust-model)):

| Caller | Tenant API | Cluster API |
|---|---|---|
| producer, reader | the calls of its own work | — |
| node, relay, satellite | — | the calls of its own work |
| person, operators a **tenant** (default) | everything in their tenant but what the system writes; a password only by one who sees every site | the people of `control.cluster_tenant`: everything but what the system writes |
| person, roster says (`auth.operators`) | the reads behind the console (`Get`/`List`/`Watch` of sets, sources, laminae, sites, producers, readers; `Get`/`List` of attempts; `Set.Live`, `Source.Live`, `Lamina.Timeline`), and every other call a pattern roster grants them covers, but what the system writes | the people of the tenant `auth.operators` names whom roster grants all of Shale (`/shale.*/*`) there: everything but what the system writes. A narrower grant is nothing here, since every call here spans tenants |

What the system writes is the same on both surfaces: laminae and attempts,
the generated `Add` of every host, device, sink and key, and
`Patch` of nodes, readers, devices, sinks and keys, which change by the
custom verbs of §32 alone (a key by `Rotate`), and every write of a CA,
which `Rotate` and the leader make alone ([§33.5](10-security.md#335-tls)). `DelegationService` is
mounted on the tenant API only ([§33.8](10-security.md#338-viewing-on-a-persons-behalf)).

A grant roster cannot be asked about is refused with `UNAVAILABLE`, never
allowed.

No flag mounts cluster services into `shale serve control`. A single-machine
`shale serve all` serves both, on separate listeners, with the cluster
listener on localhost by default.

A host joins through the surface it will use afterwards: a Storage Node
through the cluster API, a producer or a reader through the tenant API
([§33.4](10-security.md#334-joining-and-adoption)). `Join` is the one call on
each surface that is made without a credential.

Each surface has a second listener, for browsers (`server.http`,
`cluster.http`), which a deployment may open to wherever its people are.
What a host's agent alone calls -- `Join`, `Heartbeat`, `RenewCertificate`
and the rest of its own work -- is refused there with `PERMISSION_DENIED`,
in every protocol the listener speaks: a host dials the API's own listener.

### 35.3 Entities

| Entity | Tenancy | Domain | Generated verbs | Surface |
|---|---|---|---|---|
| `Tenant` (payday) | is the tenant | 1 | Add, Get, List, Erase | cluster |
| `Holder` (payday) | tenant | 2 | Add, Get, Patch, List, Erase | tenant |
| `Set` | tenant | 7 | Add, Get, Patch, Erase, List, Watch | tenant |
| `Source` | tenant | 8 | Add, Get, Patch, Erase, List, Watch | tenant |
| `Lamina` | tenant | 9 | Get, List, Watch | tenant (all tenants on cluster) |
| `Attempt` | tenant | 10 | Get, List | tenant |
| `Site` | tenant | 19 | Add, Get, Patch, Erase, List, Watch | tenant |
| `SiteMember` | tenant | 20 | Add, List, Erase | tenant |
| `Producer` | tenant | 22 | Get, Patch, List, Erase, Watch | tenant |
| `Reader` | tenant | 23 | Get, Patch, List, Erase, Watch | tenant |
| `Delegation` | tenant | 25 | none served: written by `DelegationService`'s own verbs | tenant |
| `Reach` | tenant | 44 | Add, Get, Patch, Erase, List: each person their own ([§33.1](10-security.md#331-trust-model)) | tenant |
| `Node` | **global** | 12 | Get, Patch, List, Erase, Watch | cluster |
| `Relay` | **global** | 24 | Get, Patch, List, Erase, Watch | cluster |
| `Satellite` | **global** | 43 | Get, Patch, List, Erase, Watch | cluster |
| `Device` | **global** | 13 | Get, List, Watch | cluster |
| `Sink` | **global** | 14 | Get, List, Watch | cluster |
| `SigningKey` | **global** | 15 | List, Watch | cluster |
| `PlacementPolicy` | **global** | 16 | Add, Get, List | cluster |
| `UploadPolicy` | **global** | 18 | Add, Get, List | cluster |
| `AddressPolicy` | **global** | 21 | Add, Get, List | cluster |
| `CertificateAuthority` (`ca`) | **global** | 42 | Get, List, Watch | cluster |

Domains 11 and 17 were enrollment tokens and join tokens. They are retired:
hosts are adopted instead ([§33.4](10-security.md#334-joining-and-adoption),
[§36.3](13-configuration.md#363-rejected-alternatives)). A retired domain is
never reused.

- **Tenant-owned** is payday's default. Every entity outside the wall says
  `global: {}` explicitly, and a search for it lists exactly the ten above.
  Storage is physically shared, so the infrastructure that holds it belongs to
  the cluster, not to any tenant.
- **Holders are people**: tenant admins, cluster operators, and console users.
  They sign in ([§33.1](10-security.md#331-trust-model)). payday's audit trail
  names a Holder or a host as the actor of every write.
- **Hosts are entities of their own.** A `Producer` and a `Reader` belong to a
  tenant; a `Node`, a `Relay` and a `Satellite` are global. A host row is created by the
  host's own `Join` and made usable by an operator's `Adopt`; there is no
  generated `Add`. Each carries its hardware identity and its certificate
  ([§33.4](10-security.md#334-joining-and-adoption)).
- **Field 3 is `site`**, payday's second permission axis
  ([§7](02-data-model.md#7-source-set-zone-epoch)). `Set` declares it,
  nullable and immutable. `Source`, `Lamina`, `Attempt`, and `Producer` carry
  a copy, because payday narrows each row by its own field 3. Immutable is
  the generated contract's: `SetService/Place` is the one road that rewrites
  a set's site and its copies, below the generated layer, in one
  transaction. A reader may see
  several sites, so its sites are `SiteMember` rows, or all of them
  (`all_sites`) when it was adopted with none. A person sees the sites a
  site's `visibility` and its `SiteMember` rows give them, or every site
  when they see every site ([§33.1](10-security.md#331-trust-model)). A row
  in no site is in none of anybody's sites: only a caller that sees all of
  them reads a set of no site and its sources and laminae.
- **Erasure.** A `Set` or `Source` is soft-erased (`date_erased`): its cameras
  stop being allocated for, and their recorded laminae stay readable until
  retention removes them. A host is soft-erased too, and an erased host's
  certificate is refused from then on ([§33.4](10-security.md#334-joining-and-adoption)).
  A `lamina` is never erased through the API. GC moves it to `DELETED`
  ([§21](06-retention-gc.md#21-lazy-gc)), and the row is pruned later
  ([§20.4](06-retention-gc.md#204-row-retention)).
- **Generated `Patch` stays closed on `Lamina`, `Attempt`, and the global
  entities**, and on the state and identity fields of hosts. State there
  changes only through the custom RPCs below, each of which means one thing.
  `Patch` on a producer, a relay or a satellite changes its alias, name, and labels,
  a producer's live policy ([§39.3](16-relay.md#393-from-the-producer)) and a
  satellite's `relay_selector` ([§41.2](18-satellite.md#412-assignment));
  the rest of a host's row is refused.

Key fields, beyond payday's `id`, `tenant`, `alias`, and `date_*`:

```text
Tenant           capacity_share (overlay on payday's Tenant, §21.4)
Site             name, description, relay_selector (labels, §39.2),
                 satellite_selector (labels, §41.2), visibility (members |
                 company | everybody; unspecified is members, §7)
SiteMember       site, and one of holder | reader
Set              site, epoch, set_spread, retention (expire, delete), checksum,
                 max_bitrate_total (optional cap, §12.6), auto_raise (§38.5),
                 agreed link profile (mode, timeouts, horizon), profile_version
Source           set, ordinal (assigned by Add, immutable), zone,
                 content_type and live_capable (what its producer proposed,
                 §38.9, §39.3),
                 agreed segment profile (max_bitrate, segment duration,
                 keyframe interval), observed rate (recent, expected;
                 derived, §12.6), seconds at the cap and episodes, the
                 suggestion, the last automatic raise and the limit that
                 holds one back (§38.5)
Producer         set, site (copied from the set), hardware_id, hostname,
                 interfaces, network (the address to reach it at and the one
                 the CP sees it at; every host has them, §34.10),
                 state (pending | adopted | erased), certificate serial,
                 date_adopted, date_seen, relay (assigned, §39.2),
                 live (always | on_demand, §39.3), satellite (assigned,
                 §41.2), the path its uploads take (status.upload, §41.5),
                 unfed (why its satellite does not feed its relay, §41.8),
                 relay_pinned (an operator chose the relay, §39.2)
Reader           hardware_id, hostname, interfaces, network (§34.10), state,
                 certificate serial,
                 date_adopted, date_seen; sites through SiteMember
Delegation       holder (the person), app (its holder at roster), client_id,
                 secret_hash, live, recordings, sets, sources,
                 date_recordings_from/to, date_ended, date_revoked, date_used
                 (§33.8)
Reach            name, holder (its person), cameras (sites, sources): a
                 person's own list of cameras, which a key may carry
                 (§33.1)
Lamina           source, set, sink, lamina_key, date_started, date_ended, size,
                 site, state, incomplete, date_expired, date_deleted,
                 dates_synced (§20.3), placement_version, date_committed
Attempt          lamina, sink, node, state, failure_reason
Node             alias, hardware_id, hostname, state, reported interfaces and
                 IPs, certificate serial, last heartbeat, known key IDs,
                 CA bundle hash
Relay            alias, labels, hardware_id, hostname, state, reported
                 interfaces and IPs, certificate serial, last heartbeat,
                 attached producers, active sources, viewers, egress (§39)
Satellite        alias, labels, relay_selector (labels, §41.2),
                 hardware_id, hostname, state, reported interfaces and
                 IPs, upload address, certificate serial,
                 last heartbeat, known key IDs, CA bundle hash, the
                 in-flight pool and its budget, uploads, producers,
                 forwarded bytes, refusals, the producers it does not feed
                 and why (status.unfed, §41.8) (§41)
Device           node, hardware ID, slot, health, SMART summary, failure score,
                 quarantine (state, date, reason, history)
Sink             node, device, path, capacity, free, pressure, capabilities,
                 attachment (attached | pending adoption, §28.3)
PlacementPolicy  version, parameters, active
AddressPolicy    version, resolver, resolver parameters, network rules,
                 trusted proxies, active; for `dns`, the server, zone and
                 TSIG key (its secret sealed, never answered with) and the
                 leader's upkeep of the records (dns_sync)
UploadPolicy     version, bounds and defaults of every negotiated value, active
```

### 35.4 Tenant API: custom RPCs

```proto
service SetService {
  // Proposed upload profile in, agreed profile and adjustments out (§12.6).
  // The answer also carries the producer's relay assignment (§39.2), and
  // its satellite assignment when it asks for one (`satellite`, §41.2).
  rpc Negotiate(SetNegotiateRequest) returns (SetNegotiateResponse);
  // Allocations for every member of the set, up to a horizon (§12.1).
  rpc Allocate(SetAllocateRequest) returns (SetAllocateResponse);
  // Live viewing: per member, the relay's endpoints, a view token, and the
  // WHEP URL (§39.4).
  rpc Live(SetLiveRequest) returns (SetLiveResponse);
  // Puts a set that exists into a site, or moves it to another (§7): the
  // set, its sources, their laminae and attempts and its producer, and for
  // a set whose cameras Shale manages its camera network with everything
  // of it, in one transaction, answered with the set as it is now, the
  // site it was in, and how many rows of each kind moved. `dry_run` counts
  // and writes nothing, and says in `refused` what would be refused and
  // why; a set already there is answered and nothing is written. Whoever
  // sees every site may; no site (INVALID_ARGUMENT), another tenant's
  // (NOT_FOUND), an erased one and a camera row shared with what does not
  // move (FAILED_PRECONDITION) are refused, and so is anybody else
  // (PERMISSION_DENIED).
  rpc Place(SetPlaceRequest) returns (SetPlaceResponse);
}

service SourceService {
  // The same for one source.
  rpc Live(SourceLiveRequest) returns (SourceLiveResponse);
}

service LaminaService {
  // One allocation for one segment of one source. Idempotent per
  // (source, expected date_started): asking twice answers the same lamina.
  // A segment that begins after the slot's stored lamina ended, or after
  // the lamina named in `after`, is the slot's next segment and gets an
  // lamina of its own (§12.1, §15). So is one that begins seconds after the
  // slot's PENDING lamina, unless `lamina` names that one as the segment's.
  rpc Allocate(LaminaAllocateRequest) returns (Allocation);
  // The next candidate after a failed attempt (§13).
  rpc Reallocate(LaminaReallocateRequest) returns (Allocation);
  // A fresh token for an attempt still in progress on the same target (§12.1).
  // With `take_back`, the lamina is also the producer's to upload and no
  // satellite's (§41.9).
  rpc Renew(LaminaRenewRequest) returns (Allocation);
  // One attempt failed, with a reason; feeds health (§13, §27). The lamina
  // stays PENDING.
  rpc ReportAttempt(LaminaReportAttemptRequest) returns (Attempt);
  // The producer gives up on a lamina; it becomes LOST (§13).
  rpc ReportFailure(LaminaReportFailureRequest) returns (Lamina);
  // Changes date_expired and/or date_deleted, for one lamina or in bulk by
  // set or source and a time range; a reason is required and audited. In
  // bulk it works in pages and stops short of its deadline, answering how
  // many remain for the next call (§20.3).
  rpc Reschedule(LaminaRescheduleRequest) returns (LaminaRescheduleResponse);
  // Laminae and gaps over a time range, with read tokens; paged (§17, §19).
  rpc Timeline(LaminaTimelineRequest) returns (LaminaTimelineResponse);
  // One source/range as a short-lived native MP4 attachment URL.
  rpc Export(LaminaExportRequest) returns (LaminaExportResponse);
}

service ProducerService {
  // Called without a credential by a host on its first run, and polled until
  // an admin adopts it: hardware identity, hostname, and CSR in; certificate
  // and CA bundle out once adopted (§33.4).
  rpc Join(ProducerJoinRequest) returns (ProducerJoinResponse);
  // A tenant admin accepts a pending producer and assigns its set.
  rpc Adopt(ProducerAdoptRequest) returns (Producer);
  // Called over mTLS before the certificate expires (§33.5).
  rpc RenewCertificate(ProducerRenewCertificateRequest) returns (ProducerRenewCertificateResponse);
  // Input state per source and host load, every producer_heartbeat_interval
  // (§38.6), and the path its uploads take (`upload`, §41.5). The answer
  // carries the current relay assignment (§39.2), and the satellite
  // assignment of a producer whose `upload.via` asks for one (§41.2).
  rpc Heartbeat(ProducerHeartbeatRequest) returns (ProducerHeartbeatResponse);
  // The current relay assignment and a fresh publish token, on demand:
  // called the moment the producer's relay stream breaks (§39.2).
  rpc Relay(ProducerRelayRequest) returns (ProducerRelayResponse);
}

service ReaderService {
  rpc Join(ReaderJoinRequest) returns (ReaderJoinResponse);                  // as above
  // With its sites; none is the whole tenant. Adopting one already adopted,
  // a known host with a new key, keeps its sites unless it names others.
  rpc Adopt(ReaderAdoptRequest) returns (Reader);
  rpc RenewCertificate(ReaderRenewCertificateRequest) returns (ReaderRenewCertificateResponse);
  // Every reader.heartbeat_interval; the answer may ask for renewal (§33.4).
  rpc Heartbeat(ReaderHeartbeatRequest) returns (ReaderHeartbeatResponse);
}
```

- `Allocation` carries `lamina_id`, the target sink, and the **ranked
  candidates**. Each candidate has its own `attempt_id`, the node's
  **endpoints** as the active address resolver gives them
  ([§34.10](11-deployment.md#3410-node-addresses)), and its own **access
  token**, so a producer can move to the next candidate without a round trip
  ([§13](04-write-path.md#13-retry-and-reallocation)).
- `LaminaTimelineRequest` names a set or a source and a time range, with
  `size` (at most `timeline_page`, default 1,000 laminae) and `after`.
  `LaminaTimelineResponse` lists, per source, the laminae of the page with
  their states and read tokens, the gaps with their reasons
  (`NOT_RECEIVED`, `IN_PROGRESS`, `DARK`, `LOST`, `DELETED`, `UNAVAILABLE`), and
  `next`.
- `LaminaService.Watch` keeps the laminae a console drew current: a watch
  names rows, so it carries a commit, a skip, a loss of a row already on the
  screen, and never a row that was not there when it opened. Segments
  arriving come from reading the list again ([§40.2](17-console.md#402-how-a-page-stays-current)).
  Watch requires filters, so no caller watches the whole table.
- `Holder` has no custom RPCs. People sign in through payday
  ([§33.1](10-security.md#331-trust-model)).
- `DelegationService` is an app's, viewing on a person's behalf
  ([§33.8](10-security.md#338-viewing-on-a-persons-behalf)). Its six
  verbs take the app's exchange token from roster as `authorization:
  Bearer rd_…` and nothing else: no session, no certificate, and its
  generated verbs are served to nobody. `Live`, `Timeline` and `Catalog`
  are also the permission methods a tenant binds to the app's holder at
  roster; `Export` goes with `Timeline`. `Catalog` is `SetService.List`
  and `SourceService.List` for the person, narrowed to the handle, as a
  catalogue shows them: a set's id, alias, name, labels and site (id,
  alias, name, `visibility`), and its cameras' id, alias, name, ordinal,
  content type and labels in ordinal order -- nothing of a host. It is
  paged by `SetService.List`'s cursor, `size` (20, at most 100) and order
  (`date_created`, then `id`); with `set` it is that set or an empty
  answer, never `NOT_FOUND`.

```proto
service DelegationService {
  // The person's access token for Shale's API and the app's exchange
  // token, bound; answers a handle, until date_ended.
  rpc Start(DelegationStartRequest) returns (DelegationStartResponse);
  // SetService.Live or SourceService.Live for the person, within the
  // handle; asking again is the renewal.
  rpc Live(DelegationLiveRequest) returns (SetLiveResponse);
  // LaminaService.Timeline for the person, within the handle.
  rpc Timeline(DelegationTimelineRequest) returns (LaminaTimelineResponse);
  // Native MP4 download within the same delegated recording permission.
  rpc Export(DelegationExportRequest) returns (LaminaExportResponse);
  // The sets the person sees now, with their sites and cameras, paged as
  // SetService.List; with a set, it or nothing. Mints nothing.
  rpc Catalog(DelegationCatalogRequest) returns (DelegationCatalogResponse);
  // Ends a handle.
  rpc Revoke(DelegationRevokeRequest) returns (DelegationRevokeResponse);
}
```

### 35.5 Cluster API: custom RPCs

```proto
service NodeService {
  // Hardware identity, hostname, interfaces, sinks, and CSR in; polled until
  // adopted; node_id, certificate, CA bundle, and key set out (§33.4).
  rpc Join(NodeJoinRequest) returns (NodeJoinResponse);
  // An operator accepts a pending node.
  rpc Adopt(NodeAdoptRequest) returns (Node);
  rpc RenewCertificate(NodeRenewCertificateRequest) returns (NodeRenewCertificateResponse);
  // Health, capacity, and pressure of the node, its devices, and its sinks (§27).
  rpc Heartbeat(NodeHeartbeatRequest) returns (NodeHeartbeatResponse);
  // LaminaStored, LaminaDeleted, and LaminaMissing events, batched; applied
  // idempotently (§34.9).
  rpc PushEvents(NodePushEventsRequest) returns (NodePushEventsResponse);
  // What the active address resolver would hand out, for a given caller (§34.10).
  rpc Resolve(NodeResolveRequest) returns (NodeResolveResponse);
}

service SinkService {
  rpc ProposeGc(SinkProposeGcRequest) returns (SinkProposeGcResponse);   // §21.2
  rpc Adopt(SinkAdoptRequest) returns (Sink);                            // attach a moved sink (§28.3)
  rpc Retire(SinkRetireRequest) returns (Sink);
}

service RelayService {
  rpc Join(RelayJoinRequest) returns (RelayJoinResponse);                // as NodeService.Join (§33.4)
  rpc Adopt(RelayAdoptRequest) returns (Relay);
  rpc RenewCertificate(RelayRenewCertificateRequest) returns (RelayRenewCertificateResponse);
  // Attached producers, active sources, viewers, egress, load (§39.2).
  rpc Heartbeat(RelayHeartbeatRequest) returns (RelayHeartbeatResponse);
  // An operator moves a producer to a relay; the assignment stays sticky.
  rpc Assign(RelayAssignRequest) returns (Relay);
}

service SatelliteService {
  rpc Join(SatelliteJoinRequest) returns (SatelliteJoinResponse);        // as NodeService.Join (§33.4)
  rpc Adopt(SatelliteAdoptRequest) returns (Satellite);
  rpc RenewCertificate(SatelliteRenewCertificateRequest) returns (SatelliteRenewCertificateResponse);
  // The in-flight pool and its budget, uploads, forwarded bytes, refusals,
  // load, key IDs in; the producers assigned to it, each with its
  // certificate serial, out: the only callers it serves (§41.2, §41.3).
  rpc Heartbeat(SatelliteHeartbeatRequest) returns (SatelliteHeartbeatResponse);
  // A node's data plane as the address resolver gives it for the
  // satellite's network, and until when: where it forwards a token for
  // that node, and nowhere else (§41.3).
  rpc Route(SatelliteRouteRequest) returns (SatelliteRouteResponse);
  // An operator moves a producer to a satellite; the assignment stays sticky.
  rpc Assign(SatelliteAssignRequest) returns (Satellite);
  // The satellite is about to take a lamina's bytes under retain: accepted:
  // the lamina records it as their holder. Only for a PENDING lamina of a
  // producer assigned to it (§41.9). With `release`, no more: it asked, was
  // not answered, and took nothing.
  rpc Accept(SatelliteAcceptRequest) returns (SatelliteAcceptResponse);
}

// A satellite also calls LaminaService.Renew, ReportAttempt, Reallocate,
// ReportFailure and, after a lamina it holds, Allocate on the cluster API, in the name of a producer assigned to
// it, for that producer's laminae alone (§41.9).

service DeviceService {
  rpc Quarantine(DeviceQuarantineRequest) returns (Device);               // §27
  rpc Release(DeviceReleaseRequest) returns (Device);
  rpc Retire(DeviceRetireRequest) returns (Device);
  rpc DeclareDead(DeviceDeclareDeadRequest) returns (Device);            // laminae → LOST
  rpc Locate(DeviceLocateRequest) returns (Device);                      // bay LED on/off
}

service SigningKeyService {
  rpc Rotate(SigningKeyRotateRequest) returns (SigningKey);               // §33.3
}

service CertificateAuthorityService {
  // Begin a CA rollover now; the leader takes it from there (§33.5).
  rpc Rotate(CertificateAuthorityRotateRequest) returns (CertificateAuthority);
  // The phase, the CAs, the bundle and its hash, and the live hosts the
  // rollover's next step waits for.
  rpc Status(CertificateAuthorityStatusRequest) returns (CertificateAuthorityStatusResponse);
}

service PlacementPolicyService {
  rpc Activate(PlacementPolicyActivateRequest) returns (PlacementPolicy); // §11
}

service UploadPolicyService {
  rpc Activate(UploadPolicyActivateRequest) returns (UploadPolicy);       // §12.6
}

service AddressPolicyService {
  rpc Activate(AddressPolicyActivateRequest) returns (AddressPolicy);     // §34.10
}
```

- Nodes, relays and satellites **poll** `SigningKey` every 30 s; a
  rotation waits for every live node and satellite, which verify put
  tokens, to report the new key before it signs
  ([§33.3](10-security.md#333-signing-keys-and-rotation)).
- Every host's heartbeat carries the hash of the CA bundle it holds, and
  its answer's `renew_certificate` is set during a CA rollover for a host
  whose bundle, or whose certificate's CA, is not the current one; the
  renewal answer carries the bundle ([§33.5](10-security.md#335-tls)).
- Consoles watch `Node`, `Device`, `Sink`, `Producer`, and `Reader` rows for
  live state, and read the lists again for what arrives, hosts waiting to
  be adopted above all ([§40](17-console.md#40-console)).
- Operator actions with an effect on a node (`Quarantine`, `Retire`,
  `Locate`, GC on demand) are carried out by the CP through the node's
  control API ([§35.7](#357-storage-node-control-api)).

### 35.6 Storage Node: HTTP data plane

```text
PUT    /laminae/{lamina_key}   Upload-Offset, Upload-Complete, Upload-Length
                               or Shale-Size-Hint, Shale-Date-Started,
                               Shale-Date-Ended; resumable, may be chunked
GET    /laminae/{lamina_key}   Range supported
HEAD   /laminae/{lamina_key}   upload offset and completeness, or lamina metadata
```

| Response | Meaning |
|---|---|
| `201` | upload complete and durable (commit) |
| `204 Upload-Offset` | request accepted; every byte below the offset is written to the device |
| `200` | the upload was already complete; `Shale-Incomplete: ?1` if the node finalized it from an abandoned live upload ([§15](04-write-path.md#15-partial-laminae)) |
| `409 Upload-Offset` | the request's offset does not match the node's; resume from the offset given |
| `410` | this sink cannot store the upload, and a retry would not change that, or not soon: no room, no writes taken now (a `CRITICAL` sink, or one the CP told so), a device error, its disk gone. Store it elsewhere ([§13](04-write-path.md#immediate-reallocation)) |
| `413` | the upload would exceed the token's `max_length`; the node finalizes what it has ([§12.5](04-write-path.md#125-idempotent-uploads)) |
| `503 Retry-After` | the sink or the caller is at its upload limit, or the upload was interrupted; on a `GET` or `HEAD`, the file cannot be read now, which is not `404`: the node does not know it to be gone |

- Served over HTTP/1.1, HTTP/2, and **HTTP/3 (QUIC)**, with the same paths,
  headers, and semantics. HTTP/3 helps producers on lossy or wireless links:
  one lost packet does not stall other streams, and a connection survives a
  change of network.
- Every request carries a CP-signed access token, in
  `Authorization: Shale <token>` or a `token=` query parameter
  ([§33.2](10-security.md#332-access-tokens)). A put token also authorizes
  `HEAD` on its key, and so does a get token. Nodes and any proxy in front of
  them must not log the query string.
- There is no `DELETE`. Nodes delete what the CP approves or orders
  ([§21.2](06-retention-gc.md#212-protocol),
  [§35.7](#357-storage-node-control-api)), and their own housekeeping
  (abandoned buffered uploads, damaged files), which they report
  ([§34.9](11-deployment.md#349-events-and-directives)).
- Nodes also serve health and metrics endpoints, and nothing else over HTTP.
  `GET /healthz` is 200 while the node serves. `GET /readyz` is 503 until
  the CP has answered a heartbeat of this run and 200 from then on, a CP
  that goes away later included: a rolling upgrade waits on it before the
  next node ([§34.5](11-deployment.md#345-kubernetes)). Neither asks for a
  token.

A `HEAD` on a complete lamina also answers `Shale-Checksum: crc32c=<hex>`
when the set asked for checksums ([§30](09-operations.md#30-integrity)).

A `GET` answers `Shale-Read-Concurrency: <n>`: how many reads the sink's device runs at
once (`device_workers`, [§24](07-storage-node.md#24-device-queue-and-scheduling)), 1 unless the sink says more. A
client reading many ranges of a lamina may keep that many requests in flight;
the CP's MP4 export does, up to four ([§17.5](05-read-path.md#175-native-mp4-exports)).

**HTTP/3.** A node serves it when the operator turns it on,
`storage.http3: on`; it is off by default. Then the node serves it on UDP
at its data port, the number its TCP listener has, with the same handler
and the same TLS at each handshake as over TCP: the certificate chosen by
the name a client asks for, and a client certificate verified against the
bundle the node holds then, the next CA of a rollover included
([§33.5](10-security.md#335-tls)). A producer's HTTP/3 verifies a node
against the bundle it holds at each handshake, as its TCP does.

- **Turning it on moves browsers too.** A browser that reads laminae from
  the node, the console's Playback and Export
  ([§40.5](17-console.md#405-playback)) under an external certificate it
  trusts, follows the `Alt-Svc` by itself and takes those reads to HTTP/3,
  their throughput with them, on QUIC in the node rather than the kernel's
  TCP. The data port needs UDP open from wherever those browsers and
  producers sit; where it is not, a browser falls back to TCP after its
  own attempt. Both are why it is an operator's choice and not what an
  upgrade does.
- Every answer, over TCP and HTTP/3 alike, offers it:
  `Alt-Svc: h3=":<port>"; ma=3600`, on the port the request came to. A
  port mapping in front of the node therefore maps UDP as it maps TCP
  ([§34.5](11-deployment.md#345-kubernetes)). A node that cannot have the
  UDP port serves TCP alone, says so in its log, and offers nothing.
  Development mode is plaintext ([§34.7](11-deployment.md#347-single-machine)),
  and QUIC never is, so there is no HTTP/3 there.
- A client takes it as it chooses. A browser follows the `Alt-Svc` as
  above. A producer takes it only when `producer.http3` says so
  ([§36.1](13-configuration.md#361-configuration-reference)): `off`, the
  default, is TCP as before; `auto` speaks HTTP/3 to a node once one of its
  answers offered it on that port; `on` speaks it to every node from the
  first request. A handshake that does not complete within 5 s (UDP blocked
  on the path, or a node that does not serve it) sends the same request
  over TCP at once, since nothing of it went out. The producer then keeps
  that node on TCP for 5 minutes, doubling while HTTP/3 keeps failing, up
  to an hour, unless TCP fails as well: then the node is away, not its UDP.
  A failure after the handshake is the request's, and is resumed as over
  TCP ([§13](04-write-path.md#13-retry-and-reallocation)). The CP's export
  and the CLI read over TCP.
- The semantics are the same on every version: resumable uploads with
  `Upload-Offset` and the `409`, `413` and `503` above, a live body of no
  announced length that grows while it is sent, its end time as a
  trailer, the idle timeout, and `Range`. Requests are counted by version,
  `shale.node.requests{proto}` ([§31](09-operations.md#31-observability)).
- QUIC's own settings: no 0-RTT, since an upload is not a request to
  replay. The receive windows, which bound what a producer has in flight to
  a node and keeps for retransmission, are 2 MB a stream and 4 MB a
  connection, below quic-go's 6 and 15 MB, which a Raspberry Pi would hold
  in RAM. A connection nothing was heard on for 30 s is gone, a producer
  pings an idle one every 10 s, and a node closes one that has carried no
  request for 90 s. A node that stops refuses new connections first, then
  gives the open ones 5 s, as over TCP. quic-go asks the kernel for 7 MB
  UDP socket buffers and says once in the log when it gets less
  (`net.core.rmem_max`, `wmem_max`): a producer's rates need nothing near
  that, and a busy node may raise them.
- An endpoint's `protocol` is what a client speaks to it: `h2` with
  `https` (a client without HTTP/2 takes HTTP/1.1), and `h1` with the
  plaintext `http` of development mode. HTTP/3 is on the same host and
  port, so the CP names no endpoint apart for it
  ([§34.10](11-deployment.md#3410-node-addresses)).

### 35.7 Storage Node: control API

The Control Plane calls nodes. Each node serves one gRPC service on its
cluster-facing listener, over mTLS, and accepts only a peer whose certificate
chains to the cluster CA and names the Control Plane
([§33.5](10-security.md#335-tls)).

```proto
service NodeControl {
  // Unlink these laminae now. Answers per key: deleted | absent | failed,
  // which is also a key with a writer, or a sink whose disk is not there.
  rpc Delete(NodeDeleteRequest) returns (NodeDeleteResponse);
  // Rewrite date_expired and date_deleted in these laminae' xattrs (§20.3).
  rpc SetDates(NodeSetDatesRequest) returns (NodeSetDatesResponse);
  // Stop or resume accepting uploads on a sink: quarantine, retire, release (§27).
  rpc SetSinkState(NodeSetSinkStateRequest) returns (NodeSetSinkStateResponse);
  // Light or clear a bay LED (§27).
  rpc Locate(NodeLocateRequest) returns (NodeLocateResponse);
  // Run a GC round on a sink now (`shale gc run`).
  rpc Gc(NodeGcRequest) returns (NodeGcResponse);
  // Records of every complete file on a sink newer than `date_since`, streamed,
  // and which of the given DELETING keys are absent (§34.9, §29).
  rpc Reconcile(NodeReconcileRequest) returns (stream NodeReconcileResponse);
  // A new certificate chain for the node's current key (§33.5).
  rpc InstallCertificate(NodeInstallCertificateRequest) returns (NodeInstallCertificateResponse);
}
```

Every call is idempotent, and every directive is **derived from state the
CP already holds**, so nothing is lost when a node is unreachable: the CP
re-sends until the node acknowledges
([§34.9](11-deployment.md#349-events-and-directives)).

### 35.8 Relay: ingest and WHEP

A relay serves two things and nothing else ([§39](16-relay.md#39-relay)).

**Ingest**, one bidirectional gRPC stream per producer, dialed by the
producer:

```proto
service RelayIngest {
  rpc Attach(stream AttachRequest) returns (stream AttachResponse);
}
// AttachRequest:  Hello {publish_token} once, then Data {source, bytes,
//                 date_read, date_sent}, one init segment or one whole fragment,
//                 for every source the relay has started, with when the
//                 producer had it and sent it (§39.3); Reset {source,
//                 capture_epoch, stopped}; and from a satellite, Feed
//                 {sources}: those of its token it feeds now (§41.8)
// AttachResponse: Start {source} | Stop {source} | Welcome {sources}
```

The publish token names the relay, the producer's sources, and its live
policy ([§33.2](10-security.md#332-access-tokens)); the relay starts every
source at once under `always`, and starts and stops them as viewers come
and go under `on_demand` ([§39.3](16-relay.md#393-from-the-producer)). A
satellite attaches the same way, one stream for each producer whose live
it feeds, with a **feed** token in the producer's name that the relay
takes only from the satellite's client certificate; its sources are its
from its `Feed` on, over the producer's own stream
([§39.3](16-relay.md#393-from-the-producer)). Ingest is TLS with the host
certificate; it asks for a client certificate and requires none of a
producer.

**WHEP**, over HTTPS, for viewers:

```text
POST   /whep/{source_id}       Content-Type: application/sdp, body: offer
                               Authorization: Shale <view token>
                               ?timing=1 for timed frames (§39.4)
       → 201  Location: /whep/{session}   body: SDP answer
              Shale-Timing: 1 when the frames are timed
PATCH  /whep/{session}         Authorization: Shale <fresh view token>, no body
       → 204  the session now ends with the fresh token
POST   /whep/{session}/timing  Authorization: Shale <view token>
                               body: {"frames":[{"network","playout","total"}]} (ms)
       → 200  {"received","replied"}: the relay's clock, Unix ms
DELETE /whep/{session}         end the session
GET    /recent/{source_id}     ?since=<seconds>, Authorization: Shale <view token>
       → 200  video/mp4: the recent window as one fragmented MP4, the init
              segment first, from a key fragment; Shale-Recent-Start and
              Shale-Recent-Seconds say where it begins and how long it is (§39.4)
       → 404  nothing kept yet
```

ICE servers are announced in the answer's candidates and, when configured,
as `Link` headers per the WHEP draft. There are no other endpoints besides
health and metrics.

### 35.9 Satellite: upload proxy

A satellite serves the upload half of a node's data plane to the producers
assigned to it, and forwards each request to the node its put token names
([§41.3](18-satellite.md#413-the-upload-proxy)):

```text
PUT    /laminae/{lamina_key}   as on a node (§35.6), with a put token
HEAD   /laminae/{lamina_key}   as on a node, with a put token
GET    /healthz
```

- HTTPS with the satellite's host certificate, HTTP/1.1 and HTTP/2; a
  client certificate is required, and must be that of an adopted producer
  assigned to the satellite, with the serial the CP records. Plaintext, and
  `Shale-Producer: <producer id>` in its place, in development mode only.
- The token is checked as the node would check it, and must have been
  issued to the calling producer. The node is the token's audience, at the
  address `SatelliteService.Route` gives; nothing in the request names it.
- Every answer from the node comes back as the node gave it: status,
  headers (but the hop's own and `Alt-Svc`), body, trailers. The table of
  [§35.6](#356-storage-node-http-data-plane) holds through a satellite.
- `Shale-Live: <offset>` on a live `PUT` hands the satellite the live of
  the request's source from that offset of the lamina on, which the
  satellite feeds the relay with ([§41.8](18-satellite.md#418-live-fan-out)).
  It goes no further than the satellite.
- What the satellite answers itself carries `Shale-Satellite: <reason>`:

| Response | `Shale-Satellite` | Meaning |
|---|---|---|
| `403` | `unassigned` | not a producer this satellite serves: the satellite's refusal, not the node's |
| `401`, `403` | `token` | the token is not one the node would take, or not the caller's |
| `503 Retry-After` | `busy` | the in-flight pool has no room ([§41.4](18-satellite.md#414-memory)), or the retained pool none for more of a segment it holds; as a busy node |
| `502` | `unreachable` | no route to the node, or the node did not answer |
| `404`, `405` | `request` | not an upload path or method |

Under `retain: accepted` ([§41.9](18-satellite.md#419-retain-accepted)) a
producer asks the satellite to take the bytes itself, and the satellite
answers what it holds:

| Header | On | Meaning |
|---|---|---|
| `Shale-Retain: accepted` | request | take the bytes; on a `HEAD`, say what is held |
| `Shale-Handoff: <base64url>` | request, while the satellite holds nothing of the segment | the `Handoff`: the allocation with every candidate's token, and the producer's timeouts |
| `Shale-Accepted: <n>` | answer | the satellite holds the bytes below `n`: with `204`, more is to come; with `202`, it holds the whole segment, which is handed off; with `409`, it stands at `n` |
| `Shale-Pass: <why>` | answer | the node's own answer: the satellite passed the request through rather than took it (`refused`, `full`, `share`, `unrecorded`); the producer keeps its bytes, as under `committed` |

None of them reaches a node, and a node's answer that carried one would
lose it.
