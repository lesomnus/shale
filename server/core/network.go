package core

import (
	"context"
	"net/netip"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/hostnet"
)

// Where a host is on the network, for an operator who is to reach it
// (§34.10): the interfaces it reports and the address its calls come from.
// Neither is what the resolver hands out endpoints by, but for the
// interfaces of a node, a relay and a satellite.

// reported is what the CP keeps of the interfaces a producer, a reader or a
// camera worker says it has. One that says what cannot be is kept as if it
// said nothing, and its join or heartbeat goes on: the address is there to
// be read by a person, and is not worth a camera.
func (s Core) reported(ifs []*api.HostInterface) []*api.HostInterface {
	if err := validateInterfaces(ifs); err != nil {
		s.d.log().Warn("a host's interfaces are not kept", "err", err.Error())

		return nil
	}

	return ifs
}

// changed answers ifs when they are not what the row has, and nil, which a
// patch leaves alone, when they are or when the host said nothing.
func changed(had, ifs []*api.HostInterface) []*api.HostInterface {
	if slices.EqualFunc(had, ifs, func(a, b *api.HostInterface) bool { return proto.Equal(a, b) }) {
		return nil
	}

	return ifs
}

// said is what the host has just reported, or what it last did when it said
// nothing new.
func said(ifs, had []*api.HostInterface) []*api.HostInterface {
	if len(ifs) > 0 {
		return ifs
	}

	return had
}

// located is where a host with these interfaces is, or nil, which a patch
// leaves alone, when the row says so already. had is the row's; from, the
// address a heartbeat came from, and empty where it is not known or the
// call is a join, which anybody can make.
func (s Core) located(had *api.HostNetwork, ifs []*api.HostInterface, from string) *api.HostNetwork {
	v := &api.HostNetwork{}
	if address, addresses := hostnet.Locate(ifs); address != "" {
		v.SetAddress(address)
		v.SetAddresses(addresses)
	}
	switch {
	case from != "" && from != had.GetObservedAddress():
		v.SetObservedAddress(from)
		v.SetDateObserved(timestamppb.New(s.d.now()))
	case had.HasObservedAddress():
		v.SetObservedAddress(had.GetObservedAddress())
		v.SetDateObserved(had.GetDateObserved())
	}
	if had == nil && proto.Size(v) == 0 || had != nil && proto.Equal(had, v) {
		return nil
	}

	return v
}

// observed is the address a call comes from: the connection's, or the one a
// trusted proxy named for it (§34.10), as a Join's is counted by.
func observed(ctx context.Context) string {
	from, _ := peerAddr(ctx)
	ip, err := netip.ParseAddr(from)
	if err != nil {
		return "" // A pipe in one process has none.
	}

	return ip.Unmap().WithZone("").String()
}
