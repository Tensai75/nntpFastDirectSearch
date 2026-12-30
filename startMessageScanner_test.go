package nntpFastDirectSearch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tensai75/nntp"
	"github.com/Tensai75/nntpPool"
)

type startScannerTestPool struct {
	get func(context.Context) (*nntpPool.NNTPConn, error)
	put func(*nntpPool.NNTPConn)
}

func (pool *startScannerTestPool) Conns() (uint32, uint32) { return 0, 0 }
func (pool *startScannerTestPool) MaxConns() uint32        { return 2 }
func (pool *startScannerTestPool) Close()                  {}
func (pool *startScannerTestPool) Get(ctx context.Context) (*nntpPool.NNTPConn, error) {
	return pool.get(ctx)
}
func (pool *startScannerTestPool) Put(conn *nntpPool.NNTPConn) { pool.put(conn) }

func TestStartMessageScannerContextCancellationDoesNotLogFailure(t *testing.T) {
	for _, test := range []struct {
		name    string
		context func() (context.Context, context.CancelFunc)
		want    error
	}{
		{"cancelled", func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, context.Canceled},
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 200*time.Millisecond)
		}, context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := test.context()
			defer cancel()
			started := make(chan struct{}, 1)
			pool := &startScannerTestPool{
				get: func(ctx context.Context) (*nntpPool.NNTPConn, error) {
					started <- struct{}{}
					<-ctx.Done()
					return nil, ctx.Err()
				},
				put: func(*nntpPool.NNTPConn) {},
			}
			ds := &DirectSearch{
				Log: make(chan string, 10), ctx: ctx, pool: pool, group: "test", hdrCommand: "HDR",
				groupFirstArticle: 1, groupLastArticle: 2,
				config: DirectSearchConfig{Connections: 1, OverviewRetries: 1},
			}
			done := make(chan error, 1)
			go func() {
				_, err := ds.StartMessageScanner(time.Now(), nil)
				done <- err
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("attempt did not start")
			}
			if test.want == context.Canceled {
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, test.want) {
					t.Fatalf("error = %v, want %v", err, test.want)
				}
			case <-time.After(time.Second):
				t.Fatal("scan did not stop after cancellation")
			}
			if len(ds.Log) != 2 {
				t.Fatalf("logs = %v, want only the two startup messages", len(ds.Log))
			}
		})
	}
}

func TestStartMessageScannerRequestCancellationDoesNotLogFailure(t *testing.T) {
	for _, command := range []string{"HDR", "XHDR"} {
		t.Run(command, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			pool, requested := newDeadlineTestPool(t, "")
			ds := &DirectSearch{
				Log: make(chan string, 10), ctx: ctx, pool: pool, group: "test", hdrCommand: command,
				groupFirstArticle: 1, groupLastArticle: 2,
				config: DirectSearchConfig{Connections: 1, OverviewRetries: 1, OverviewTimeout: 10},
			}
			done := make(chan error, 1)
			go func() {
				_, err := ds.StartMessageScanner(time.Now(), nil)
				done <- err
			}()
			select {
			case <-requested:
			case <-time.After(time.Second):
				t.Fatal("request did not start")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("error = %v, want context cancellation", err)
				}
			case <-time.After(time.Second):
				t.Fatal("scan did not stop after cancellation")
			}
			if len(ds.Log) != 2 {
				t.Fatalf("logs = %v, want only the two startup messages", len(ds.Log))
			}
		})
	}
}

func TestStartMessageHeadersBatches(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, 5)
	release := make(chan error)
	pool := &startScannerTestPool{
		get: func(ctx context.Context) (*nntpPool.NNTPConn, error) {
			started <- struct{}{}
			select {
			case err := <-release:
				return nil, err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		put: func(*nntpPool.NNTPConn) {},
	}
	ds := &DirectSearch{
		pool: pool, config: DirectSearchConfig{Connections: 2, OverviewRetries: 5},
		startMessageScanner: &startMessageScanner{ctx: ctx},
	}
	done := make(chan error, 1)
	go func() {
		_, err := ds.startMessageScannerHeaders(1, 2)
		done <- err
	}()
	waitForAttempt := func() {
		t.Helper()
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("attempt did not start")
		}
	}
	waitForAttempt()
	waitForAttempt()
	release <- os.ErrDeadlineExceeded
	select {
	case <-started:
		t.Fatal("next batch started before the first batch completed")
	case <-time.After(100 * time.Millisecond):
	}
	release <- os.ErrDeadlineExceeded
	waitForAttempt()
	waitForAttempt()
	release <- os.ErrDeadlineExceeded
	release <- os.ErrDeadlineExceeded
	waitForAttempt()
	release <- os.ErrDeadlineExceeded
	select {
	case err := <-done:
		if err != ErrAllRequestsTimedOut {
			t.Fatalf("error = %v, want %v", err, ErrAllRequestsTimedOut)
		}
	case <-time.After(time.Second):
		t.Fatal("scan did not finish")
	}
	select {
	case <-started:
		t.Fatal("started more than five attempts")
	default:
	}
}

func TestStartMessageHeadersFirstSuccessCancelsOthers(t *testing.T) {
	for _, command := range []string{"HDR", "XHDR"} {
		t.Run(command, func(t *testing.T) {
			slowPool, requested := newDeadlineTestPool(t, "")
			fastPool, _ := newDeadlineTestPool(t, "225 headers follow\r\n123 Thu, 16 Jan 2025 11:00:00 +0000\r\n.\r\n")
			first := make(chan struct{}, 1)
			returned := make(chan *nntpPool.NNTPConn, 2)
			pool := &startScannerTestPool{
				get: func(ctx context.Context) (*nntpPool.NNTPConn, error) {
					select {
					case first <- struct{}{}:
						return slowPool.Get(ctx)
					default:
						select {
						case <-requested:
							return fastPool.Get(ctx)
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
				},
				put: func(conn *nntpPool.NNTPConn) { returned <- conn },
			}
			ds := &DirectSearch{
				pool: pool, group: "test", hdrCommand: command,
				config:              DirectSearchConfig{Connections: 2, OverviewTimeout: 10, OverviewRetries: 3},
				startMessageScanner: &startMessageScanner{ctx: context.Background()},
			}
			done := make(chan error, 1)
			go func() {
				results, err := ds.startMessageScannerHeaders(1, 200)
				if err == nil && (len(results) != 1 || results[0].Number != 123) {
					err = fmt.Errorf("unexpected results: %v", results)
				}
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("winning request did not cancel the stalled request")
			}
			if len(returned) != 2 {
				t.Fatalf("returned connections = %d, want 2", len(returned))
			}
		})
	}
}

func TestStartMessageHeadersMixedFailures(t *testing.T) {
	responses := make(chan error, 2)
	responses <- os.ErrDeadlineExceeded
	responses <- errors.New("connection failed")
	pool := &startScannerTestPool{
		get: func(context.Context) (*nntpPool.NNTPConn, error) { return nil, <-responses },
		put: func(*nntpPool.NNTPConn) {},
	}
	ds := &DirectSearch{
		pool: pool, config: DirectSearchConfig{Connections: 2, OverviewRetries: 2},
		startMessageScanner: &startMessageScanner{ctx: context.Background()},
	}
	_, err := ds.startMessageScannerHeaders(1, 2)
	if err == nil || err == ErrAllRequestsTimedOut {
		t.Fatalf("error = %v, want non-timeout failure", err)
	}
}

func TestStartMessageHeadersSuccessInLaterBatch(t *testing.T) {
	fastPool, _ := newDeadlineTestPool(t, "225 headers follow\r\n123 Thu, 16 Jan 2025 11:00:00 +0000\r\n.\r\n")
	var attempts atomic.Uint32
	pool := &startScannerTestPool{
		get: func(ctx context.Context) (*nntpPool.NNTPConn, error) {
			switch attempts.Add(1) {
			case 1, 2:
				return nil, os.ErrDeadlineExceeded
			case 3:
				return fastPool.Get(ctx)
			default:
				<-ctx.Done()
				return nil, ctx.Err()
			}
		},
		put: fastPool.Put,
	}
	ds := &DirectSearch{
		pool: pool, group: "test", hdrCommand: "HDR",
		config:              DirectSearchConfig{Connections: 2, OverviewTimeout: 1, OverviewRetries: 4},
		startMessageScanner: &startMessageScanner{ctx: context.Background()},
	}
	results, err := ds.startMessageScannerHeaders(1, 200)
	if err != nil || len(results) != 1 || results[0].Number != 123 {
		t.Fatalf("results = %v, error = %v; want article 123", results, err)
	}
	if attempts.Load() != 4 {
		t.Fatalf("attempts = %d, want 4", attempts.Load())
	}
}

func TestStartMessageHeadersCancelBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, 2)
	pool := &startScannerTestPool{
		get: func(ctx context.Context) (*nntpPool.NNTPConn, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		},
		put: func(*nntpPool.NNTPConn) {},
	}
	ds := &DirectSearch{
		pool: pool, config: DirectSearchConfig{Connections: 2, OverviewRetries: 4},
		startMessageScanner: &startMessageScanner{ctx: ctx},
	}
	done := make(chan error, 1)
	go func() {
		_, err := ds.startMessageScannerHeaders(1, 2)
		done <- err
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("attempt did not start")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("batch did not stop after cancellation")
	}
}

func TestClosestStartMessage(t *testing.T) {
	target := time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC)
	results := []*nntp.HDRResult{
		{Number: 10, Value: "Thu, 16 Jan 2025 10:35:00 +0000"},
		{Number: 11, Value: "not a date"},
		{Number: 12, Value: "Thu, 16 Jan 2025 11:04:00 +0000"},
	}

	closest, dates, delta := closestStartMessage(results, target)
	if closest.MessageID != 12 {
		t.Fatalf("closest message number = %d, want 12", closest.MessageID)
	}
	if !closest.Date.Equal(target.Add(4 * time.Minute)) {
		t.Fatalf("closest message date = %v, want %v", closest.Date, target.Add(4*time.Minute))
	}
	if delta != 4*time.Minute {
		t.Fatalf("closest delta = %v, want %v", delta, 4*time.Minute)
	}
	if len(dates) != 2 {
		t.Fatalf("parsed date count = %d, want 2", len(dates))
	}
}
