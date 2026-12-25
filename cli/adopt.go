package cli

import (
	"context"
	"fmt"
	"io"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/lesomnus/shale/api"
)

// adoptConn is the connection a command calls on, on which adopting a host
// (`shale node adopt`, and each other kind's) says first which host it is:
// the row is read, what an operator checks of it is shown, and the Adopt
// carries the fingerprint shown, so that a request that takes its place in
// between is refused (§33.4). A request that names a fingerprint itself,
// the one the host's own log or `pending` printed, is sent as it is, which
// is the check that counts. Where several keys ask for the host's hardware id
// none is chosen here, and the control plane refuses with what they are.
type adoptConn struct {
	grpc.ClientConnInterface
	said io.Writer
}

func (c adoptConn) Invoke(ctx context.Context, method string, req, resp any, opts ...grpc.CallOption) error {
	if m, ok := req.(proto.Message); ok && strings.HasSuffix(method, "/Adopt") {
		if err := c.seen(ctx, method, m.ProtoReflect()); err != nil {
			return err
		}
	}

	return c.ClientConnInterface.Invoke(ctx, method, req, resp, opts...)
}

// seen fills the fingerprint of an Adopt that names none.
func (c adoptConn) seen(ctx context.Context, method string, req protoreflect.Message) error {
	fds := req.Descriptor().Fields()
	key, ref := fds.ByName("key_fingerprint"), fds.ByName("ref")
	if key == nil || ref == nil || req.Has(key) || !req.Has(ref) {
		return nil // Not a host's (a sink's), said already, or refused for want of a ref.
	}

	// Get<Entity>(ref) of the same service: `shale.NodeAdoptRequest` is
	// beside `shale.NodeGetRequest` and `shale.Node`.
	entity := strings.TrimSuffix(string(req.Descriptor().FullName()), "AdoptRequest")
	get, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(entity + "GetRequest"))
	if err != nil {
		return err
	}
	row, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(entity))
	if err != nil {
		return err
	}
	b, err := proto.Marshal(req.Get(ref).Message().Interface())
	if err != nil {
		return err
	}
	ask := get.New()
	if err := proto.Unmarshal(b, ask.Mutable(ask.Descriptor().Fields().ByName("ref")).Message().Interface()); err != nil {
		return err
	}
	got := row.New().Interface()
	if err := c.ClientConnInterface.Invoke(ctx, strings.TrimSuffix(method, "Adopt")+"Get", ask.Interface(), got); err != nil {
		if status.Code(err) == codes.PermissionDenied {
			// Granted the adoption and not the read: it goes unchecked, and says so.
			fmt.Fprintln(c.said, "the host cannot be read, so its key is not checked; name the one it printed as keyFingerprint")
			return nil
		}

		return err
	}
	host, ok := got.(interface {
		GetHostname() string
		GetHardwareId() string
		GetJoin() *api.HostJoin
	})
	if !ok || host.GetJoin().GetKeyFingerprint() == "" {
		return nil
	}
	fmt.Fprintf(c.said, "adopting %s, hardware %s\n", joinDetail(host.GetHostname(), host.GetJoin()), host.GetHardwareId())
	if len(host.GetJoin().GetOthers()) > 0 {
		return nil // Not for this to choose: refused, with the keys there are.
	}
	req.Set(key, protoreflect.ValueOfString(host.GetJoin().GetKeyFingerprint()))

	return nil
}
