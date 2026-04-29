package statusrpc

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"symphony/internal/orchestrator"
	statusv1 "symphony/proto/v1"
)

const bufSize = 1024 * 1024

type fakeProvider struct {
	mu          sync.Mutex
	current     orchestrator.Snapshot
	subscribers []chan orchestrator.Snapshot
}

func (f *fakeProvider) Snapshot(_ context.Context) (orchestrator.Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.current, nil
}

func (f *fakeProvider) Subscribe(ctx context.Context) <-chan orchestrator.Snapshot {
	ch := make(chan orchestrator.Snapshot, 4)
	f.mu.Lock()
	ch <- f.current
	f.subscribers = append(f.subscribers, ch)
	f.mu.Unlock()

	go func() {
		<-ctx.Done()
		f.mu.Lock()
		defer f.mu.Unlock()
		for i, sc := range f.subscribers {
			if sc == ch {
				f.subscribers = append(f.subscribers[:i], f.subscribers[i+1:]...)
				close(ch)
				return
			}
		}
	}()
	return ch
}

func (f *fakeProvider) Push(snap orchestrator.Snapshot) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.current = snap
	for _, ch := range f.subscribers {
		select {
		case ch <- snap:
		default:
		}
	}
}

func setupServer(t *testing.T, p Provider) (statusv1.StatusServiceClient, func()) {
	t.Helper()
	lis := bufconn.Listen(bufSize)
	srv := grpc.NewServer()
	statusv1.RegisterStatusServiceServer(srv, NewServer(p))
	go func() { _ = srv.Serve(lis) }()

	dialer := func(_ context.Context, _ string) (net.Conn, error) { return lis.Dial() }
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		srv.Stop()
	}
	return statusv1.NewStatusServiceClient(conn), cleanup
}

func TestGetStatus(t *testing.T) {
	now := time.Now()
	prov := &fakeProvider{
		current: orchestrator.Snapshot{
			Timestamp: now,
			Running: []orchestrator.RunningSnapshot{
				{IssueID: "1", IssueIdentifier: "A-1", State: "Todo", Attempt: 0, StartedAt: now},
			},
			Retrying: []orchestrator.RetrySnapshot{
				{IssueID: "2", IssueIdentifier: "A-2", Attempt: 1, IsContinuation: true},
			},
		},
	}
	client, cleanup := setupServer(t, prov)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := client.GetStatus(ctx, &statusv1.GetStatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if len(resp.Running) != 1 || resp.Running[0].IssueIdentifier != "A-1" {
		t.Errorf("running: got %+v, want one entry A-1", resp.Running)
	}
	if len(resp.Retrying) != 1 || !resp.Retrying[0].IsContinuation {
		t.Errorf("retrying: got %+v, want one continuation entry", resp.Retrying)
	}
}

func TestWatchStatusInitialSnapshot(t *testing.T) {
	prov := &fakeProvider{
		current: orchestrator.Snapshot{
			Running: []orchestrator.RunningSnapshot{
				{IssueIdentifier: "INIT-1"},
			},
		},
	}
	client, cleanup := setupServer(t, prov)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	stream, err := client.WatchStatus(ctx, &statusv1.WatchStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv initial: %v", err)
	}
	if len(snap.Running) != 1 || snap.Running[0].IssueIdentifier != "INIT-1" {
		t.Errorf("initial snapshot: got %+v", snap.Running)
	}
}

func TestWatchStatusReceivesPushedSnapshot(t *testing.T) {
	prov := &fakeProvider{
		current: orchestrator.Snapshot{
			Running: []orchestrator.RunningSnapshot{{IssueIdentifier: "before"}},
		},
	}
	client, cleanup := setupServer(t, prov)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	stream, err := client.WatchStatus(ctx, &statusv1.WatchStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}

	// Drain initial.
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("initial: %v", err)
	}

	// Push a state change; expect the subscriber to receive it.
	prov.Push(orchestrator.Snapshot{
		Running: []orchestrator.RunningSnapshot{{IssueIdentifier: "after"}},
	})

	snap, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv pushed: %v", err)
	}
	if len(snap.Running) != 1 || snap.Running[0].IssueIdentifier != "after" {
		t.Errorf("pushed snapshot: got %+v, want IssueIdentifier=after", snap.Running)
	}
}

func TestWatchStatusEndsWhenStreamCanceled(t *testing.T) {
	prov := &fakeProvider{}
	client, cleanup := setupServer(t, prov)
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := client.WatchStatus(ctx, &statusv1.WatchStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("initial: %v", err)
	}

	cancel()

	// Subsequent Recv should return a non-nil error (canceled or EOF).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, err := stream.Recv()
		if err != nil {
			return
		}
	}
	t.Fatal("stream did not end after context cancellation")
}
