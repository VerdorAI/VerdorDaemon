// Package daemon implements ZephyrDaemon's core multi-session runtime host:
// DaemonCorePool, SessionActor, ApprovalBroker, NoticeBus, and gRPC handlers
// for zephyr.core.v1 services.
package daemon

import (
	"context"
	"errors"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ClientIdentity holds caller client metadata extracted from gRPC incoming headers.
type ClientIdentity struct {
	Kind string
	ID   string
}

// ExtractClientIdentity reads x-zephyr-client-kind and x-zephyr-client-id from ctx.
func ExtractClientIdentity(ctx context.Context) ClientIdentity {
	var id ClientIdentity
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(contracts.MetadataClientKind); len(vals) > 0 {
			id.Kind = vals[0]
		}
		if vals := md.Get(contracts.MetadataClientID); len(vals) > 0 {
			id.ID = vals[0]
		}
	}
	return id
}

// mapDomainError translates domain sentinel errors in contracts into standard gRPC statuses.
func mapDomainError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, contracts.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, contracts.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, contracts.ErrInvalidArgument), errors.Is(err, contracts.ErrConfigInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, contracts.ErrUnsupported):
		return status.Error(codes.Unimplemented, err.Error())
	case errors.Is(err, contracts.ErrPreconditionFailed), errors.Is(err, contracts.ErrDirtyWorktree), errors.Is(err, contracts.ErrInstructionLoad):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
