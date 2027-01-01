package identity

import (
	"context"

	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/roster/rstr"
)

// PersonIn is a person of a tenant this deployment serves, by identifier,
// asked as Shale in that tenant: who a key's holder is, for the rows a
// first arrival is given. Somebody suspended is ErrRefused, nobody there
// ErrNoPerson, as at a sign-in.
func (s *Store) PersonIn(ctx context.Context, tenant, holder pdid.Id) (Person, error) {
	alias, err := s.alias(ctx, tenant)
	if err != nil {
		return Person{}, err
	}
	as, err := s.as(ctx, alias)
	if err != nil {
		return Person{}, err
	}

	return s.person(as, rstr.HolderRef_builder{Id: holder.Bytes()}.Build())
}
