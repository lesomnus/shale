package identity

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lesomnus/z"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/payday/pdpb"
	"github.com/lesomnus/roster/rstr"
)

// App is the app an exchange token names (§33.8): roster's
// `DelegationService/Exchange` mints one about the app that asked, issued to
// Shale's holder in the app's tenant, and only that holder may introspect
// it -- so it is asked as Shale in tenant, and a token issued to anybody
// else, or in another tenant, is ErrRefused like one that never was.
func (s *Store) App(ctx context.Context, tenant pdid.Id, token string) (Person, error) {
	as, id, err := s.introspect(ctx, tenant, token)
	if err != nil {
		return Person{}, err
	}

	return s.person(as, rstr.HolderRef_builder{Id: id.Bytes()}.Build())
}

// AppId is the holder of the app an exchange token names, proved as App
// proves it, with nothing read of the app but whether it stands: for a
// caller that uses no more than who the app is, which is every delegated
// call after the one that starts a delegation. ErrNoPerson is an app
// roster does not have any more, ErrRefused one suspended or a token that
// proves nothing; anything else is a roster that could not be asked.
func (s *Store) AppId(ctx context.Context, tenant pdid.Id, token string) (pdid.Id, error) {
	as, id, err := s.introspect(ctx, tenant, token)
	if err != nil {
		return pdid.Nil, err
	}
	v, err := s.standing(as, id)
	if err != nil {
		return pdid.Nil, err
	}
	if v.GetDateDisabled() != nil {
		return pdid.Nil, fmt.Errorf("%w: disabled", ErrRefused)
	}

	return id, nil
}

// introspect is the holder an exchange token names, asked as Shale in
// tenant, and the context it was asked in.
func (s *Store) introspect(ctx context.Context, tenant pdid.Id, token string) (context.Context, pdid.Id, error) {
	alias, err := s.alias(ctx, tenant)
	if err != nil {
		return nil, pdid.Nil, err
	}
	as, err := s.as(ctx, alias)
	if err != nil {
		return nil, pdid.Nil, err
	}
	v, err := pdpb.NewTokenServiceClient(s.conn).Introspect(as, pdpb.TokenIntrospectRequest_builder{Token: token}.Build())
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, pdid.Nil, fmt.Errorf("%w: no such exchange token for Shale in %s", ErrRefused, alias)
		}

		return nil, pdid.Nil, fmt.Errorf("roster: introspect: %w", err)
	}
	id, err := pdid.From(v.GetId())
	if err != nil {
		return nil, pdid.Nil, fmt.Errorf("roster: introspect: %w", err)
	}

	return as, id, nil
}

// Standing is what roster says of somebody now, from its sync stream: when
// everything issued to them before stopped being good, when they were
// suspended, when they were erased; zero for not.
type Standing struct {
	Holder, Tenant                pdid.Id
	Invalidated, Disabled, Erased time.Time
}

// Since is the latest of the three: what was issued before it, or at all
// when they are suspended or erased, is not good. Zero is good standing.
func (v Standing) Since() time.Time {
	t := v.Invalidated
	for _, u := range []time.Time{v.Disabled, v.Erased} {
		if u.After(t) {
			t = u
		}
	}

	return t
}

// ErrNoSync is a roster that cannot say who stopped being in good standing
// as it happens: the one in this process has no broker to carry it, and a
// key not allowed `/roster.SyncService/Watch` is refused it.
var ErrNoSync = errors.New("roster: no sync stream")

// Watch follows roster's `SyncService.Watch` (§33.8) until ctx ends,
// telling `fn` what it hears, and dialing again after a break, a second
// later and doubling to thirty. Nothing is replayed across a break, and
// what arrives is state rather than a change, so `fn` is told about
// somebody again after one: it has to be safe to repeat.
//
// It answers ErrNoSync at once where there is no stream to follow, and
// when roster refuses it; the caller says so and does without.
func (s *Store) Watch(ctx context.Context, fn func(context.Context, Standing)) error {
	if s.em != nil {
		return fmt.Errorf("%w: roster runs in this process, with no broker", ErrNoSync)
	}
	var creds []string
	switch {
	case s.key != "":
		creds = []string{s.key}
	default:
		for _, k := range s.keys {
			creds = append(creds, k)
		}
	}
	if len(creds) == 0 {
		return fmt.Errorf("%w: no key", ErrNoSync)
	}

	errs := make(chan error, len(creds))
	for _, k := range creds {
		go func() { errs <- s.follow(ctx, k, fn) }()
	}
	var err error
	for range creds {
		err = errors.Join(err, <-errs)
	}

	return err
}

func (s *Store) follow(ctx context.Context, key string, fn func(context.Context, Standing)) error {
	wait := time.Second
	for ctx.Err() == nil {
		began := time.Now()
		err := s.stream(auth.BearerProvider(key).Provide(ctx), fn)
		if ctx.Err() != nil {
			return nil
		}
		switch status.Code(err) {
		case codes.Unimplemented, codes.PermissionDenied:
			return fmt.Errorf("%w: %w", ErrNoSync, err)
		}
		if time.Since(began) > time.Minute {
			wait = time.Second
		}
		s.log.Warn("roster: the sync stream broke; dialing again", "in", wait.String(), "err", fmt.Sprint(err))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		wait = min(2*wait, 30*time.Second)
	}

	return nil
}

// stream is one connection: what it hears about somebody is told once per
// standing, so a repeat of the same state wakes nobody.
func (s *Store) stream(ctx context.Context, fn func(context.Context, Standing)) error {
	st, err := rstr.NewSyncServiceClient(s.conn).Watch(ctx, rstr.SyncWatchRequest_builder{}.Build())
	if err != nil {
		return err
	}
	seen := map[pdid.Id]time.Time{}
	for {
		e, err := st.Recv()
		if err != nil {
			return err
		}
		holder, err := pdid.From(e.GetHolder())
		if err != nil {
			continue
		}
		tenant, _ := pdid.From(e.GetTenant())
		v := Standing{Holder: holder, Tenant: tenant}
		if t := e.GetDateInvalidated(); t != nil {
			v.Invalidated = t.AsTime()
		}
		if t := e.GetDateDisabled(); t != nil {
			v.Disabled = t.AsTime()
		}
		if t := e.GetDateErased(); t != nil {
			v.Erased = t.AsTime()
		}
		since := v.Since()
		if since.IsZero() || !since.After(seen[holder]) {
			continue
		}
		seen[holder] = since
		fn(ctx, v)
	}
}

// Standing is whether somebody of a tenant is in good standing at roster
// now: there, and not suspended. ErrNoPerson is somebody roster does not
// have any more, ErrRefused somebody suspended; anything else is a roster
// that could not be asked.
func (s *Store) Standing(ctx context.Context, tenant, holder pdid.Id) error {
	alias, err := s.alias(ctx, tenant)
	if err != nil {
		return err
	}
	as, err := s.as(ctx, alias)
	if err != nil {
		return err
	}
	v, err := s.standing(as, holder)
	if err != nil {
		return err
	}
	if v.GetDateDisabled() != nil {
		return fmt.Errorf("%w: disabled", ErrRefused)
	}

	return nil
}

// StandingOf is what roster says of somebody of a tenant now, asked rather
// than heard on the sync stream: when what was issued to them stopped being
// good, when they were suspended, when they were erased. ErrNoPerson is
// somebody roster does not have any more; anything else is a roster that
// could not be asked. It is what a session is held to on every call
// (§33.7), on whichever roster this is, the one in this process included.
func (s *Store) StandingOf(ctx context.Context, tenant, holder pdid.Id) (Standing, error) {
	alias, err := s.alias(ctx, tenant)
	if err != nil {
		return Standing{}, err
	}
	as, err := s.as(ctx, alias)
	if err != nil {
		return Standing{}, err
	}
	v, err := s.standing(as, holder)
	if err != nil {
		return Standing{}, err
	}
	st := Standing{Holder: holder, Tenant: tenant}
	if t := v.GetDateInvalidated(); t != nil {
		st.Invalidated = t.AsTime()
	}
	if t := v.GetDateDisabled(); t != nil {
		st.Disabled = t.AsTime()
	}
	if t := v.GetDateErased(); t != nil {
		st.Erased = t.AsTime()
	}

	return st, nil
}

// standing is a holder of roster by identifier, read for its standing and
// nothing else: when what was issued to them stopped being good, when they
// were suspended, when they were erased. Not their name, nor anything else
// roster declares personal, since none of it is used here, and a read that
// carries any of it is a row of roster's access record. This is asked on
// every delegated call, of the app and of the person, and of every
// signed-in person once each `auth.operators.ttl`; read whole, every
// delegated call would be two rows, and every person signed in one each
// time they are held to it.
//
// ErrNoPerson is somebody roster does not have; anything else is a roster
// that could not be asked.
func (s *Store) standing(as context.Context, holder pdid.Id) (*rstr.Holder, error) {
	v, err := rstr.NewHolderServiceClient(s.conn).Get(as, rstr.HolderGetRequest_builder{
		Ref: rstr.HolderRef_builder{Id: holder.Bytes()}.Build(),
		Select: rstr.HolderSelect_builder{
			DateInvalidated: z.Ptr(true),
			DateDisabled:    z.Ptr(true),
			DateErased:      z.Ptr(true),
		}.Build(),
	}.Build())
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, ErrNoPerson
		}

		return nil, fmt.Errorf("roster: %w", err)
	}

	return v, nil
}
