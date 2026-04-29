// Package statusrpc exposes the orchestrator runtime snapshot over gRPC.
// The proto contract lives at proto/v1/status.proto and is intended to be
// portable: regenerating with Stubby's codegen for an internal Google
// deployment leaves the service implementation here unchanged.
package statusrpc

import (
	"context"
	"errors"
	"log/slog"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"symphony/internal/orchestrator"
	statusv1 "symphony/proto/v1"
)

// Provider is the orchestrator surface the server depends on. Lets tests
// substitute a fake without spinning up a real Run goroutine.
type Provider interface {
	Snapshot(ctx context.Context) (orchestrator.Snapshot, error)
	Subscribe(ctx context.Context) <-chan orchestrator.Snapshot
}

type Server struct {
	statusv1.UnimplementedStatusServiceServer
	prov Provider
}

func NewServer(p Provider) *Server { return &Server{prov: p} }

func (s *Server) GetStatus(ctx context.Context, _ *statusv1.GetStatusRequest) (*statusv1.Snapshot, error) {
	snap, err := s.prov.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	return toProto(snap), nil
}

func (s *Server) WatchStatus(_ *statusv1.WatchStatusRequest, stream statusv1.StatusService_WatchStatusServer) error {
	ctx := stream.Context()
	ch := s.prov.Subscribe(ctx)
	for snap := range ch {
		if err := stream.Send(toProto(snap)); err != nil {
			return err
		}
	}
	return nil
}

// Serve listens on addr and runs the gRPC server until ctx is canceled.
func Serve(ctx context.Context, addr string, p Provider) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := grpc.NewServer()
	statusv1.RegisterStatusServiceServer(srv, NewServer(p))

	serverErr := make(chan error, 1)
	go func() {
		slog.Info("grpc status server listening", "addr", addr)
		if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serverErr <- err
			return
		}
		serverErr <- nil
	}()

	select {
	case <-ctx.Done():
		srv.GracefulStop()
		return nil
	case err := <-serverErr:
		return err
	}
}

func toProto(snap orchestrator.Snapshot) *statusv1.Snapshot {
	out := &statusv1.Snapshot{Timestamp: timestamppb.New(snap.Timestamp)}
	for _, r := range snap.Running {
		out.Running = append(out.Running, &statusv1.RunningSnapshot{
			IssueId:         r.IssueID,
			IssueIdentifier: r.IssueIdentifier,
			State:           r.State,
			Attempt:         int32(r.Attempt),
			StartedAt:       timestamppb.New(r.StartedAt),
			LastActivity:    timestamppb.New(r.LastActivity),
		})
	}
	for _, r := range snap.Retrying {
		out.Retrying = append(out.Retrying, &statusv1.RetrySnapshot{
			IssueId:         r.IssueID,
			IssueIdentifier: r.IssueIdentifier,
			Attempt:         int32(r.Attempt),
			IsContinuation:  r.IsContinuation,
			LastError:       r.LastError,
		})
	}
	return out
}
