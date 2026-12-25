package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"
	"uuid"

	"github.com/lesomnus/z"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/device"
	"github.com/lesomnus/shale/internal/ent/lamina"
	"github.com/lesomnus/shale/internal/ent/node"
	"github.com/lesomnus/shale/internal/ent/sink"
)

// The leader's traffic toward the nodes (§34.9): every directive is derived
// from state the CP holds, sent when that state says so, retried while a
// node is unreachable, and re-sent in full when its heartbeats resume. A
// directive is therefore never a message that can be lost. Reconciliation
// rides the same loop (§29).

// Labels a row carries while an operator's one-shot request is pending.
const (
	LabelLocate    = "shale.io/locate"
	LabelGc        = "shale.io/gc"
	LabelReconcile = "shale.io/reconcile"
)

const (
	// DefaultDirectivesEvery is how often the state is compared with what
	// the nodes were told.
	DefaultDirectivesEvery = 5 * time.Second
	// DefaultReconcileInterval is how often every sink is reconciled even
	// when nothing happened (§34.9).
	DefaultReconcileInterval = 24 * time.Hour
	// reconcileMargin is subtracted from a sink's last reconciliation when
	// its node is asked for what the CP missed since: for the clocks of the
	// two, and a commit that was not in the node's index yet.
	reconcileMargin = time.Hour
	// resendAfter is how long a Delete waits for its event before it is
	// sent again.
	resendAfter = time.Minute
	// directiveTimeout bounds one call to a node.
	directiveTimeout = 30 * time.Second
	// deletePage is how many keys one Delete or SetDates carries.
	deletePage = 500
	// directiveWorkers is how many nodes are told at once. A node has one
	// worker at most, so this bounds what the directives ask of the database
	// and of the leader; a cluster of more nodes than this takes turns.
	directiveWorkers = 32
)

// Directives is what the leader runs toward the nodes.
type Directives struct {
	d      *Deps
	Every  time.Duration
	Leader func(ctx context.Context) bool
	Log    *slog.Logger

	mu     sync.Mutex
	conns  map[pdid.Id]*nodeConn
	alive  map[pdid.Id]bool
	accept map[pdid.Id]bool
	// sentAt is when a file's Delete was last sent, by sink and key; kept
	// for resendAfter.
	sentAt map[pdid.Id]map[string]time.Time
	// deleting is how far the walk over what a sink has to delete has come.
	deleting map[pdid.Id]deleteWalk
	locate   map[pdid.Id]string
	backoff  map[pdid.Id]time.Time
	fails    map[pdid.Id]int
	// notYet has the directives a node could not carry out just then.
	notYet map[sinkDirective]pause
	// busy has the nodes a worker is telling, and what ends that worker.
	busy  map[pdid.Id]context.CancelFunc
	slots chan struct{}
	wg    sync.WaitGroup
	// Reconciled counts the reconciliations run, for tests.
	Reconciled int
}

// deleteWalk is the last row the walk over a sink's deletions named, of the
// laminae and of the duplicates; zero is the start.
type deleteWalk struct {
	lamina, duplicate uuid.UUID
}

// sinkDirective is one kind of directive about one sink.
type sinkDirective struct {
	sink pdid.Id
	call string
}

// pause is how often in a row a directive was not carried out, and when it
// is sent again.
type pause struct {
	fails int
	until time.Time
}

type nodeConn struct {
	addr string
	conn *grpc.ClientConn
}

// NewDirectives makes the loop; with a nil Leader every tick runs.
func NewDirectives(d *Deps) *Directives {
	return &Directives{
		d: d, Every: DefaultDirectivesEvery,
		conns: map[pdid.Id]*nodeConn{}, alive: map[pdid.Id]bool{}, accept: map[pdid.Id]bool{},
		sentAt: map[pdid.Id]map[string]time.Time{}, deleting: map[pdid.Id]deleteWalk{}, locate: map[pdid.Id]string{}, backoff: map[pdid.Id]time.Time{}, fails: map[pdid.Id]int{},
		notYet: map[sinkDirective]pause{},
		busy:   map[pdid.Id]context.CancelFunc{}, slots: make(chan struct{}, directiveWorkers),
	}
}

func (s *Directives) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}

	return s.d.log()
}

// Spin runs the loop until the context is done. A tick does not wait for
// the nodes it told: one that takes its time holds up nobody but itself.
// Every worker has ended when Spin returns.
func (s *Directives) Spin(ctx context.Context) error {
	t := time.NewTicker(s.Every)
	defer t.Stop()
	defer s.closeAll()

	defer s.endAll()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		if s.Leader != nil && !s.Leader(ctx) {
			// Another process tells the nodes from now on: what this one is
			// in the middle of ends, so that a node is told by one at a time.
			s.endAll()
			continue
		}
		if _, err := s.tick(ctx); err != nil {
			s.log().Warn("directives", "err", err.Error())
		}
	}
}

// endAll ends every worker and waits until they have.
func (s *Directives) endAll() {
	s.mu.Lock()
	for _, end := range s.busy {
		end()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *Directives) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, c := range s.conns {
		c.conn.Close()
		delete(s.conns, id)
	}
}

// Once is one tick, and waits for the nodes it told.
func (s *Directives) Once(ctx context.Context) error {
	told, err := s.tick(ctx)
	if err != nil {
		return err
	}
	told.Wait()

	return nil
}

// tick compares the state with what every live node was told, and has each
// told the difference by a worker of its own. A node whose worker is still
// at it -- a Gc may take ten minutes, a Reconcile an hour -- is left to it,
// so a node is told one thing at a time and in order, and the others do not
// wait. What it answers is done once the workers this tick began are.
func (s *Directives) tick(ctx context.Context) (*sync.WaitGroup, error) {
	var told sync.WaitGroup
	if s.d.DialNode == nil {
		return &told, nil
	}
	now := s.d.now()
	s.forgetSent(now)
	nodes, err := s.d.Ent.Node.Query().
		Where(node.StateEQ(int32(api.HostState_HOST_STATE_ADOPTED)), node.DateErasedIsNil()).
		All(ctx)
	if err != nil {
		return nil, err
	}

	for _, n := range nodes {
		id := pdid.Id(n.Id)
		alive := n.DateSeen != nil && now.Sub(*n.DateSeen) <= s.d.nodeDownAfter() && n.ControlAddress != ""
		s.mu.Lock()
		if end, ok := s.busy[id]; ok {
			s.mu.Unlock()
			if !alive {
				// Nobody answers the call its worker is in: ended, so that
				// the node is told afresh as soon as it is back.
				end()
			}
			continue
		}
		was := s.alive[id]
		next := s.backoff[id]
		// A node waiting out a failure is owed everything on the next
		// success, which the failure said by marking it not alive. Heard
		// from meanwhile -- it may have restarted, which is the case the
		// full re-send is for -- it is still owed that, so it is marked
		// alive only once it is told.
		if !alive || !now.Before(next) {
			s.alive[id] = alive
		}
		s.mu.Unlock()
		if !alive {
			if was {
				s.log().Info("node down", "node", id.String(), "alias", n.Alias)
				s.drop(id)
			}
			continue
		}
		if now.Before(next) {
			continue
		}
		resume := !was
		if resume {
			s.log().Info("node up", "node", id.String(), "alias", n.Alias, "control", n.ControlAddress)
		}
		wctx, end := context.WithCancel(ctx)
		s.mu.Lock()
		s.busy[id] = end
		s.mu.Unlock()
		told.Add(1)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer told.Done()
			defer func() {
				end()
				s.mu.Lock()
				delete(s.busy, id)
				s.mu.Unlock()
			}()
			s.tell(wctx, n, resume)
		}()
	}

	return &told, nil
}

// tell is a node's worker: it waits for its turn, tells the node, and keeps
// how that went.
func (s *Directives) tell(ctx context.Context, n *ent.Node, resume bool) {
	id := pdid.Id(n.Id)
	err := func() error {
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		defer func() { <-s.slots }()

		return s.node(ctx, n, resume, s.d.now())
	}()
	if err == nil {
		s.mu.Lock()
		s.fails[id] = 0
		delete(s.backoff, id)
		s.mu.Unlock()

		return
	}

	s.mu.Lock()
	// Re-send everything on the next success.
	s.alive[id] = false
	if ctx.Err() != nil {
		// Ended from here, which says nothing of the node.
		s.mu.Unlock()
		s.drop(id)

		return
	}
	s.fails[id]++
	wait := retryIn(s.fails[id])
	s.backoff[id] = s.d.now().Add(wait)
	s.mu.Unlock()
	s.drop(id)
	s.d.metrics().DirectiveErrors.Add(ctx, 1)
	s.log().Warn("directives", "node", id.String(), "alias", n.Alias, "retry_in", wait.String(), "err", err.Error())
}

// retryIn is the pause after so many failures in a row.
func retryIn(fails int) time.Duration {
	return time.Duration(1<<uint(min(fails, 6))) * time.Second
}

// paused says whether a directive waits before it is sent again, and owed
// whether the last time it was sent it was not carried out.
func (s *Directives) paused(d sinkDirective) (paused, owed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, owed := s.notYet[d]

	return owed && s.d.now().Before(p.until), owed
}

// carried keeps how a directive went. One answered Unavailable is "not yet"
// and no failure of the pass: the node is scanning the sink, a file has a
// writer, or the disk is not there (§34.9). It is sent again after a pause,
// and the node's other directives go on. Any other error is the answer.
func (s *Directives) carried(ctx context.Context, sk *ent.Sink, d sinkDirective, err error) (later bool, _ error) {
	if err != nil && (status.Code(err) != codes.Unavailable || ctx.Err() != nil) {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		delete(s.notYet, d)
		return false, nil
	}
	p := s.notYet[d]
	p.fails++
	wait := retryIn(p.fails)
	p.until = s.d.now().Add(wait)
	s.notYet[d] = p
	s.log().Info("directive not carried out yet", "sink", sk.Alias, "directive", d.call, "retry_in", wait.String(), "err", err.Error())

	return true, nil
}

// forgetSent drops the Deletes sent resendAfter ago or earlier, which are
// sent again if they are still owed, and would otherwise be kept for good:
// a file's deletion is confirmed by an event, which does not come by here.
func (s *Directives) forgetSent(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, sent := range s.sentAt {
		for key, at := range sent {
			if now.Sub(at) >= resendAfter {
				delete(sent, key)
			}
		}
		if len(sent) == 0 {
			delete(s.sentAt, id)
		}
	}
}

func (s *Directives) drop(id pdid.Id) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.conns[id]; c != nil {
		c.conn.Close()
		delete(s.conns, id)
	}
}

// conn is the connection to a node's control API, re-dialed when its
// address changed.
func (s *Directives) conn(ctx context.Context, n *ent.Node) (*grpc.ClientConn, error) {
	id := pdid.Id(n.Id)
	s.mu.Lock()
	c := s.conns[id]
	s.mu.Unlock()
	if c != nil && c.addr == n.ControlAddress {
		return c.conn, nil
	}
	if c != nil {
		c.conn.Close()
	}
	conn, err := s.d.DialNode(ctx, n.ControlAddress, id)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.conns[id] = &nodeConn{addr: n.ControlAddress, conn: conn}
	s.mu.Unlock()

	return conn, nil
}

// node tells one live node everything its state implies.
func (s *Directives) node(ctx context.Context, n *ent.Node, resume bool, now time.Time) error {
	conn, err := s.conn(ctx, n)
	if err != nil {
		return err
	}
	client := api.NewNodeControlClient(conn)
	nodeId := pdid.Id(n.Id)

	sinks, err := s.d.Ent.Sink.Query().
		Where(sink.NodeIdEQ(n.Id), sink.DateErasedIsNil()).
		WithDevice().
		All(ctx)
	if err != nil {
		return err
	}

	// tell sends one directive about a sink, unless it waits after a "not
	// yet"; a node told everything again is told that too.
	unsure := false
	tell := func(sk *ent.Sink, call string, send func() error) error {
		d := sinkDirective{pdid.Id(sk.Id), call}
		if paused, _ := s.paused(d); paused && !resume {
			return nil
		}
		later, err := s.carried(ctx, sk, d, send())
		unsure = unsure || later

		return err
	}
	for _, sk := range sinks {
		sid := pdid.Id(sk.Id)
		attached := sk.Attachment == int32(api.SinkAttachment_SINK_ATTACHMENT_ATTACHED)

		// A sink this node no longer reports has nothing to be told: the
		// disk was pulled, or it was retired and then taken out of the
		// node's configuration (§28.3). The row keeps its node, so without
		// this every pass would ask a node about a sink it does not have,
		// and one absent sink would stop the directives of the sinks that
		// are there — the deletes of the disk that replaced it among them.
		if sk.DateSeen == nil || now.Sub(*sk.DateSeen) > s.d.nodeDownAfter() {
			continue
		}

		// Writes on or off: quarantine, retirement, release (§27).
		want := attached && sk.AcceptWrites
		s.mu.Lock()
		last, told := s.accept[sid]
		s.mu.Unlock()
		if resume || !told || last != want {
			cctx, cancel := context.WithTimeout(ctx, directiveTimeout)
			_, err := client.SetSinkState(cctx, api.NodeSetSinkStateRequest_builder{SinkId: sid.Bytes(), AcceptWrites: want}.Build())
			cancel()
			switch {
			case err == nil:
				s.mu.Lock()
				s.accept[sid] = want
				s.mu.Unlock()
				if told && last != want {
					s.log().Info("sink writes", "sink", sk.Alias, "accept", want)
				}
			case status.Code(err) == codes.NotFound:
				// The node answers for itself: it does not have this sink,
				// which is the same case a heartbeat later. Definitive, so
				// it is not retried, and not a reason to drop the rest.
				s.log().Info("sink not on its node, so nothing to tell it", "sink", sk.Alias, "node", nodeId.String())

				continue
			default:
				return fmt.Errorf("SetSinkState %s: %w", sk.Alias, err)
			}
		}
		if !attached {
			continue
		}

		if err := s.deletes(ctx, client, nodeId, sk, now, resume); err != nil {
			return err
		}
		if err := tell(sk, "SetDates", func() error { return s.dates(ctx, client, sk) }); err != nil {
			return err
		}
		if err := tell(sk, "Gc", func() error { return s.gc(ctx, client, sk) }); err != nil {
			return err
		}

		// Reconciliation: on resume, on adoption (never reconciled), on an
		// operator's request, every reconcile_interval (§34.9), and when the
		// last of these was not done.
		asked := sk.Labels[LabelReconcile]
		_, owed := s.paused(sinkDirective{sid, "Reconcile"})
		due := resume || owed || sk.DateReconciled == nil || now.Sub(*sk.DateReconciled) > DefaultReconcileInterval || asked != ""
		if due {
			if err := tell(sk, "Reconcile", func() error { return s.reconcile(ctx, client, nodeId, sk, asked == "full", now) }); err != nil {
				return err
			}
		}
	}
	if unsure {
		// A node that went away in the middle of a call reads as Unavailable
		// too, and one that is back since has forgotten the state its sinks
		// were given. The next pass says that again, and finds out.
		s.mu.Lock()
		for _, sk := range sinks {
			delete(s.accept, pdid.Id(sk.Id))
		}
		s.mu.Unlock()
	}

	// Bay LEDs (§27): sent once per change, not retried.
	devices, err := s.d.Ent.Device.Query().Where(device.NodeIdEQ(n.Id), device.DateErasedIsNil()).All(ctx)
	if err != nil {
		return err
	}
	for _, d := range devices {
		did := pdid.Id(d.Id)
		want := d.Labels[LabelLocate]
		s.mu.Lock()
		last := s.locate[did]
		s.mu.Unlock()
		if last == want && !resume {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, directiveTimeout)
		resp, err := client.Locate(cctx, api.NodeLocateRequest_builder{DeviceHardwareId: d.HardwareId, Off: want == ""}.Build())
		cancel()
		if err != nil {
			s.log().Warn("locate", "device", d.Alias, "err", err.Error())
		} else if want != "" && !resp.GetSupported() {
			s.log().Warn("locate is not supported on this node", "device", d.Alias, "node", n.Alias)
		}
		s.mu.Lock()
		s.locate[did] = want
		s.mu.Unlock()
	}

	return nil
}

// deletes sends Delete for every lamina DELETING on the sink and for the
// duplicates of those laminae on it (§20.3, §21.2). An answer of absent
// confirms the deletion; deleted waits for the node's event.
//
// Each pass names one page of the laminae and one of the duplicates, in the
// order of their ids and from where the last pass stopped, and starts over
// at the end: files a node cannot delete, or does not confirm, hold their
// place in the page and not the ones after them.
func (s *Directives) deletes(ctx context.Context, client api.NodeControlClient, nodeId pdid.Id, sk *ent.Sink, now time.Time, resume bool) error {
	sid := pdid.Id(sk.Id)
	s.mu.Lock()
	if resume {
		// Everything is owed again, from the start.
		delete(s.sentAt, sid)
		delete(s.deleting, sid)
	}
	walk := s.deleting[sid]
	s.mu.Unlock()
	objs, err := s.d.Ent.Lamina.Query().
		Where(lamina.SinkIdEQ(sk.Id), lamina.StateEQ(int32(api.LaminaState_LAMINA_STATE_DELETING)), lamina.IdGT(walk.lamina)).
		Order(ent.Asc(lamina.FieldId)).
		Limit(deletePage).
		All(ctx)
	if err != nil {
		return err
	}
	keys := map[string]*ent.Lamina{}
	for _, o := range objs {
		keys[o.LaminaKey] = o
	}
	// Duplicates of laminae being deleted, wherever the lamina's own file
	// is: their files sit on this sink.
	dups, err := s.d.Ent.Attempt.Query().
		Where(attempt.SinkIdEQ(sk.Id), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_DUPLICATE)), attempt.IdGT(walk.duplicate),
			attempt.HasLaminaWith(lamina.StateIn(int32(api.LaminaState_LAMINA_STATE_DELETING), int32(api.LaminaState_LAMINA_STATE_DELETED)))).
		WithLamina(func(q *ent.LaminaQuery) { q.WithSet() }).
		Order(ent.Asc(attempt.FieldId)).
		Limit(deletePage).
		All(ctx)
	if err != nil {
		return err
	}
	walk = deleteWalk{}
	if len(objs) == deletePage {
		walk.lamina = objs[len(objs)-1].Id
	}
	if len(dups) == deletePage {
		walk.duplicate = dups[len(dups)-1].Id
	}
	// The attempts whose files the duplicates' keys are, and how many keys
	// of each may still have a file. One from before the attempt's key was
	// kept has several, and is gone once none of them has.
	of := map[string]uuid.UUID{}
	left := map[uuid.UUID]int{}
	for _, a := range dups {
		if a.Edges.Lamina == nil {
			continue
		}
		for _, key := range duplicateKeys(a, a.Edges.Lamina, longestSegment(a.Edges.Lamina.Edges.Set)) {
			if _, ok := keys[key]; !ok {
				keys[key] = nil
				of[key] = a.Id
				left[a.Id]++
			}
		}
	}

	var send []string
	s.mu.Lock()
	for key := range keys {
		if at, ok := s.sentAt[sid][key]; ok && now.Sub(at) < resendAfter {
			continue
		}
		send = append(send, key)
	}
	s.deleting[sid] = walk
	s.mu.Unlock()
	if len(send) == 0 {
		return nil
	}

	cctx, cancel := context.WithTimeout(ctx, directiveTimeout)
	resp, err := client.Delete(cctx, api.NodeDeleteRequest_builder{SinkId: sk.Id[:], Keys: send}.Build())
	cancel()
	if err != nil {
		return fmt.Errorf("Delete on %s: %w", sk.Alias, err)
	}
	s.mu.Lock()
	if s.sentAt[sid] == nil {
		s.sentAt[sid] = map[string]time.Time{}
	}
	for _, key := range send {
		s.sentAt[sid][key] = now
	}
	s.mu.Unlock()

	for _, r := range resp.GetKeys() {
		obj := keys[r.GetKey()]
		switch r.GetResult() {
		case api.DeleteResult_DELETE_RESULT_ABSENT:
			// Gone already: the event was lost, or never sent. Confirmed.
			s.mu.Lock()
			delete(s.sentAt[sid], r.GetKey())
			s.mu.Unlock()
			core := Core{d: s.d}
			if obj == nil {
				// A duplicate's, which is asked for no more.
				id := of[r.GetKey()]
				if left[id]--; left[id] > 0 {
					continue
				}
				if err := core.ownTx(ctx, func(ctx context.Context, own api.Server) error {
					return core.duplicateGone(ctx, own, id[:])
				}); err != nil {
					s.log().Warn("confirm a duplicate's deletion", "key", r.GetKey(), "err", err.Error())
				}
				continue
			}
			if err := core.ownTx(ctx, func(ctx context.Context, own api.Server) error {
				return core.applyMissing(ctx, own, nodeId, api.LaminaMissing_builder{
					SinkId: sk.Id[:], LaminaKey: r.GetKey(), Reason: api.MissingReason_MISSING_REASON_NOT_FOUND,
				}.Build())
			}); err != nil {
				s.log().Warn("confirm deletion", "key", r.GetKey(), "err", err.Error())
			}
		case api.DeleteResult_DELETE_RESULT_FAILED:
			s.log().Warn("delete failed on the node", "sink", sk.Alias, "key", r.GetKey(), "err", r.GetError())
		}
	}

	return nil
}

// longestSegment is a bound on how long a segment of a set lasts: a quarter
// of its epoch (§12.6), and no less than an hour for one whose epoch was
// longer once.
func longestSegment(set *ent.Set) time.Duration {
	d := time.Hour
	if set != nil {
		d = max(d, time.Duration(set.Placement.GetEpochSeconds())*time.Second/4)
	}

	return d
}

// dates rewrites the xattrs of laminae whose dates changed (§20.3).
func (s *Directives) dates(ctx context.Context, client api.NodeControlClient, sk *ent.Sink) error {
	objs, err := s.d.Ent.Lamina.Query().
		Where(lamina.SinkIdEQ(sk.Id), lamina.DatesSyncedEQ(false), lamina.StateEQ(int32(api.LaminaState_LAMINA_STATE_COMMITTED))).
		Limit(deletePage).
		All(ctx)
	if err != nil || len(objs) == 0 {
		return err
	}
	var dates []*api.NodeSetDatesRequest_Dates
	byKey := map[string]*ent.Lamina{}
	for _, o := range objs {
		d := api.NodeSetDatesRequest_Dates_builder{Key: o.LaminaKey, DateExpired: timestamppb.New(o.DateExpired)}
		if o.DateDeleted != nil {
			d.DateDeleted = timestamppb.New(*o.DateDeleted)
		}
		dates = append(dates, d.Build())
		byKey[o.LaminaKey] = o
	}
	cctx, cancel := context.WithTimeout(ctx, directiveTimeout)
	resp, err := client.SetDates(cctx, api.NodeSetDatesRequest_builder{SinkId: sk.Id[:], Dates: dates}.Build())
	cancel()
	if err != nil {
		return fmt.Errorf("SetDates on %s: %w", sk.Alias, err)
	}
	if s.d.datesTold != nil {
		s.d.datesTold(ctx)
	}
	absent := map[string]bool{}
	for _, k := range resp.GetAbsent() {
		absent[k] = true
		s.log().Warn("dates for a file the node does not have", "sink", sk.Alias, "key", k)
	}
	for key, o := range byKey {
		_ = absent[key]
		// Synced, or nothing to sync to: either way the directive is done.
		// A missing file is the reconciliation's finding, not this one's.
		// With the version the dates were read at: one rescheduled while the
		// node was being told has other dates by now, which it is told on
		// the next pass.
		if _, err := s.d.Own.Lamina().Patch(ctx, api.LaminaPatchRequest_builder{
			Ref: api.LaminaRef_builder{Id: o.Id[:]}.Build(), DatesSynced: z.Ptr(true), DateUpdated: timestamppb.New(o.DateUpdated),
		}.Build()); moved(err) || status.Code(err) == codes.NotFound {
			continue
		} else if err != nil {
			return err
		}
	}
	s.log().Info("dates synced", "sink", sk.Alias, "laminae", len(byKey), "absent", len(absent))

	return nil
}

// gc runs a round an operator asked for (§21).
func (s *Directives) gc(ctx context.Context, client api.NodeControlClient, sk *ent.Sink) error {
	if sk.Labels[LabelGc] == "" {
		return nil
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	resp, err := client.Gc(cctx, api.NodeGcRequest_builder{SinkId: sk.Id[:]}.Build())
	cancel()
	if err != nil {
		return fmt.Errorf("Gc on %s: %w", sk.Alias, err)
	}
	s.log().Info("gc round", "sink", sk.Alias, "proposed", resp.GetProposed(), "deleted", resp.GetDeleted(), "reclaimed", resp.GetReclaimedBytes())

	return s.served(ctx, sk, LabelGc, nil)
}

// served takes a one-shot request off a sink's row once it is carried out,
// with what `also` writes beside it. The labels are read again while the row
// is held: carrying it out took a while, and a request made meanwhile, of
// this or of another kind, stays.
func (s *Directives) served(ctx context.Context, sk *ent.Sink, key string, also func(held *ent.Sink, p *api.SinkPatchRequest_builder)) error {
	core := Core{d: s.d}

	return core.ownTx(ctx, func(ctx context.Context, own api.Server) error {
		held, err := core.lockSink(ctx, sk.Id)
		if err != nil {
			return err
		}
		p := api.SinkPatchRequest_builder{Ref: api.SinkRef_builder{Id: sk.Id[:]}.Build(), DateUpdatedForce: z.Ptr(true)}
		if held.Labels[key] == sk.Labels[key] {
			p.Labels = cleared(held.Labels, key)
		}
		if also != nil {
			also(held, &p)
		}
		_, err = own.Sink().Patch(ctx, p.Build())

		return err
	})
}

// cleared is the labels with one set to "", which is how a one-shot
// request is taken off a row: a patch carrying an empty map changes
// nothing, so the key stays with an empty value.
func cleared(labels map[string]string, key string) map[string]string {
	out := map[string]string{}
	for k, v := range labels {
		out[k] = v
	}
	out[key] = ""

	return out
}

// reconcile asks the node for what the CP may have missed on a sink and
// applies it as if the events had arrived (§34.9, §29): everything the sink
// committed since it was last reconciled, or everything there is where it
// never was. Only one that was done whole counts as the last.
func (s *Directives) reconcile(ctx context.Context, client api.NodeControlClient, nodeId pdid.Id, sk *ent.Sink, full bool, now time.Time) error {
	var since time.Time
	if !full && sk.DateReconciled != nil {
		since = sk.DateReconciled.Add(-reconcileMargin)
	}
	deleting, err := s.d.Ent.Lamina.Query().
		Where(lamina.SinkIdEQ(sk.Id), lamina.StateEQ(int32(api.LaminaState_LAMINA_STATE_DELETING))).
		Limit(10000).
		All(ctx)
	if err != nil {
		return err
	}
	var keys []string
	for _, o := range deleting {
		keys = append(keys, o.LaminaKey)
	}

	cctx, cancel := context.WithTimeout(ctx, time.Hour)
	defer cancel()
	req := api.NodeReconcileRequest_builder{SinkId: sk.Id[:], Deleting: keys}
	if !since.IsZero() {
		req.DateSince = timestamppb.New(since)
	}
	stream, err := client.Reconcile(cctx, req.Build())
	if err != nil {
		return fmt.Errorf("Reconcile %s: %w", sk.Alias, err)
	}
	core := Core{d: s.d}
	apply := func(ev *api.Event) error {
		return core.tryEvent(ctx, nodeId, ev, func() bool { return true })
	}
	// What the store does not take is asked for again: passed over, it would
	// be behind the date the next reconciliation begins at. The words are
	// carried as "not yet" is.
	notTaken := func(err error) error {
		return status.Errorf(codes.Unavailable, "reconcile %s: the store did not take what the node has: %s", sk.Alias, err)
	}
	var total, records, learned, absent int64
	for {
		item, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("Reconcile %s: %w", sk.Alias, err)
		}
		switch {
		case item.HasTotal():
			total = item.GetTotal()
		case item.HasRecord():
			records++
			rec := item.GetRecord()
			// Known already, unless its lamina is LOST: then the file is there
			// after all, and the record brings the lamina back (§14).
			known, err := s.d.Ent.Attempt.Query().Where(attempt.IdEQ(mustId(rec.GetAttemptId()).Uuid())).WithLamina().First(ctx)
			// Or a duplicate from before its key was kept, which the record has.
			if err == nil && !(known.State == int32(api.AttemptState_ATTEMPT_STATE_DUPLICATE) && known.LaminaKey != rec.GetLaminaKey()) && (known.Edges.Lamina == nil || known.Edges.Lamina.State != int32(api.LaminaState_LAMINA_STATE_LOST)) && (known.State == int32(api.AttemptState_ATTEMPT_STATE_STORED) || known.State == int32(api.AttemptState_ATTEMPT_STATE_DUPLICATE)) {
				continue
			}
			if err := apply(api.Event_builder{Stored: rec}.Build()); storeRefused(err) {
				return notTaken(err)
			} else if err != nil {
				s.log().Warn("reconcile record", "sink", sk.Alias, "key", rec.GetLaminaKey(), "err", err.Error())
				continue
			}
			learned++
		case item.HasAbsent():
			absent++
			if err := apply(api.Event_builder{Missing: api.LaminaMissing_builder{
				SinkId: sk.Id[:], LaminaKey: item.GetAbsent(), Reason: api.MissingReason_MISSING_REASON_NOT_FOUND,
			}.Build()}.Build()); storeRefused(err) {
				return notTaken(err)
			} else if err != nil {
				s.log().Warn("reconcile absent", "sink", sk.Alias, "key", item.GetAbsent(), "err", err.Error())
			}
		}
	}

	if err := s.served(ctx, sk, LabelReconcile, func(held *ent.Sink, p *api.SinkPatchRequest_builder) {
		// Adopted by another node meanwhile, it was not reconciled there.
		if held.NodeId == sk.NodeId {
			p.DateReconciled = timestamppb.New(now)
		}
	}); err != nil {
		return err
	}
	s.mu.Lock()
	s.Reconciled++
	s.mu.Unlock()
	s.d.metrics().Reconciled.Add(ctx, 1)
	s.d.metrics().Recovered.Add(ctx, int64(learned), idAttr("sink", pdid.Id(sk.Id).String()))
	s.log().Info("reconciled", "sink", sk.Alias, "full", full, "since", since.Format(time.RFC3339), "files", total, "records", records, "learned", learned, "confirmed_absent", absent)

	return nil
}
