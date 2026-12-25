package token

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// noSigningKey names the precondition in the status' details, for a client
// to tell from the refusals that share its code.
const noSigningKey = "SIGNING_KEY"

// NoSigningKey is what a CP with nothing to sign tokens with answers: a
// FAILED_PRECONDITION an operator resolves, and no fault of the request.
func NoSigningKey() error {
	st := status.New(codes.FailedPrecondition, "the control plane has no signing key, so it cannot issue tokens: run `shale init` again, which makes what is missing")
	if v, err := st.WithDetails(&errdetails.PreconditionFailure{Violations: []*errdetails.PreconditionFailure_Violation{{
		Type: noSigningKey, Subject: "control plane", Description: "no signing key",
	}}}); err == nil {
		st = v
	}

	return st.Err()
}

// IsNoSigningKey says whether a call was refused for that: the same request
// is good once an operator made the key, unlike after another
// FAILED_PRECONDITION.
func IsNoSigningKey(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return false
	}
	for _, d := range st.Details() {
		if v, ok := d.(*errdetails.PreconditionFailure); ok {
			for _, x := range v.GetViolations() {
				if x.GetType() == noSigningKey {
					return true
				}
			}
		}
	}

	return false
}
