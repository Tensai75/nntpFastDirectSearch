package nntpFastDirectSearch

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tensai75/nntp"
	"github.com/Tensai75/nntpPool"
	"github.com/Tensai75/nzbparser"
)

type deadlineTestPool struct {
	connections chan *nntpPool.NNTPConn
	used        uint32
	total       uint32
	maxConns    uint32
}

func (pool *deadlineTestPool) Conns() (uint32, uint32) {
	if pool.total > 0 {
		return pool.used, pool.total
	}
	return 0, 1
}

type timeoutTestPool struct{}

func (pool *timeoutTestPool) Conns() (uint32, uint32) { return 0, 0 }
func (pool *timeoutTestPool) MaxConns() uint32        { return 1 }
func (pool *timeoutTestPool) Close()                  {}
func (pool *timeoutTestPool) Get(context.Context) (*nntpPool.NNTPConn, error) {
	return nil, os.ErrDeadlineExceeded
}
func (pool *timeoutTestPool) Put(*nntpPool.NNTPConn) {}

type cancelTimeoutTestPool struct {
	cancel context.CancelFunc
}

func (pool *cancelTimeoutTestPool) Conns() (uint32, uint32) { return 0, 0 }
func (pool *cancelTimeoutTestPool) MaxConns() uint32        { return 1 }
func (pool *cancelTimeoutTestPool) Close()                  {}
func (pool *cancelTimeoutTestPool) Get(context.Context) (*nntpPool.NNTPConn, error) {
	pool.cancel()
	return nil, os.ErrDeadlineExceeded
}
func (pool *cancelTimeoutTestPool) Put(*nntpPool.NNTPConn) {}

func TestSplitSlowMessageRange(t *testing.T) {
	tests := []struct {
		name       string
		used       uint32
		total      uint32
		last       uint
		wantRanges int
	}{
		{name: "all connections in use", used: 4, total: 4, last: 29, wantRanges: 1},
		{name: "used count subtracted from total quarter", used: 2, total: 16, last: 29, wantRanges: 3},
		{name: "used count exceeds total quarter", used: 5, total: 16, last: 29, wantRanges: 1},
		{name: "more workers than articles", used: 1, total: 21, last: 11, wantRanges: 2},
		{name: "50 connection limit with 10 in use", used: 10, total: 50, last: 29, wantRanges: 3},
		{name: "50 connection limit with 2 in use", used: 2, total: 50, last: 29, wantRanges: 11},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ranges := splitSlowMessageRange(messageScanRange{first: 10, last: test.last, direction: scanForward}, test.used, test.total)
			if len(ranges) != test.wantRanges {
				t.Fatalf("got %d ranges, want %d", len(ranges), test.wantRanges)
			}
			next := uint(10)
			for index, scanRange := range ranges {
				if scanRange.first != next || scanRange.last < scanRange.first || scanRange.direction != scanForward {
					t.Fatalf("range %d = %+v, want contiguous forward range starting at %d", index, scanRange, next)
				}
				next = scanRange.last + 1
			}
			if next != test.last+1 {
				t.Fatalf("ranges end at %d, want %d", next-1, test.last)
			}
		})
	}
}

func TestSlowMessageRangeRestartsConcurrently(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	requests := make(chan string, 3)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseRequests := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseRequests)
	go func() {
		for {
			server, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer server.Close()
				fmt.Fprint(server, "200 ready\r\n")
				reader := bufio.NewReader(server)
				for {
					command, readErr := reader.ReadString('\n')
					if readErr != nil {
						return
					}
					fields := strings.Fields(command)
					switch fields[0] {
					case "GROUP":
						fmt.Fprint(server, "211 20 1 20 test\r\n")
					case "OVER":
						requests <- fields[1]
						fmt.Fprint(server, "224 overview follows\r\n")
						article := "10"
						if fields[1] == "10-20" {
							<-time.After(20 * time.Millisecond)
						} else {
							_, article, _ = strings.Cut(fields[1], "-")
							<-release
						}
						fmt.Fprintf(server, "%s\tsubject\tposter\tThu, 16 Jan 2025 11:00:00 +0000\t<%s>\t\t100\t1\r\n.\r\n", article, article)
					}
				}
			}()
		}
	}()
	pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, 3), used: 1, total: 1, maxConns: 8}
	for range 3 {
		conn, dialErr := nntp.Dial("tcp", listener.Addr().String())
		if dialErr != nil {
			t.Fatal(dialErr)
		}
		pooledConn := &nntpPool.NNTPConn{Conn: conn}
		t.Cleanup(func() { pooledConn.Close() })
		pool.connections <- pooledConn
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	notifier := newCallbackNotifier(ctx, func() {})
	t.Cleanup(notifier.Stop)
	scanner := &messageScanner{ctx: ctx, startDate: time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC), headerLower: "no match", iterationNotifier: notifier}
	scanner.speed.add(1000000000, 0, time.Second, 1)
	ds := &DirectSearch{Log: make(chan string, 10), pool: pool, group: "test", overviewCommand: "OVER", config: DirectSearchConfig{Connections: 1, OverviewTimeout: 5, OverviewRetries: 1, SpeedMeasurementLines: 1, SlowConnectionThreshold: 0.75}, messageScanner: scanner, maxForwardScanTime: time.Hour}
	progress := &messageRangeProgress{}
	progress.remaining.Store(11)
	rangeCtx := context.WithValue(ctx, messageRangeProgressKey{}, progress)
	completed := make(chan error, 1)
	go func() {
		_, scanErr := ds.scanMessageRangeContext(rangeCtx, messageScanRange{first: 10, last: 20, direction: scanForward})
		completed <- scanErr
	}()
	finished := false
	t.Cleanup(func() {
		cancel()
		releaseRequests()
		if !finished {
			<-completed
		}
	})
	seen := make(map[string]bool)
	for range 3 {
		select {
		case request := <-requests:
			seen[request] = true
		case scanErr := <-completed:
			finished = true
			t.Fatalf("scan ended before restart: %v; requests: %v; messages: %d; logs: %s", scanErr, seen, scanner.messagesRead.Load(), assertScannerLogs(t, ds.Log))
		case <-time.After(2 * time.Second):
			t.Fatalf("restarted ranges did not run concurrently; requests: %v; messages: %d; logs: %s", seen, scanner.messagesRead.Load(), assertScannerLogs(t, ds.Log))
		}
	}
	for _, want := range []string{"10-20", "11-15", "16-20"} {
		if !seen[want] {
			t.Errorf("missing range %s in %v", want, seen)
		}
	}
	if got := progress.remaining.Load(); got != 10 {
		t.Errorf("remaining articles after restart = %d, want 10", got)
	}
	if logs := assertScannerLogs(t, ds.Log); strings.Contains(logs, "restarting scan") || strings.Contains(logs, "splitting range") {
		t.Errorf("unexpected slow restart log: %s", logs)
	}
	averageLinesPerSecond, _, runs := scanner.speed.average()
	if runs != 2 || averageLinesPerSecond >= 1e9 {
		t.Errorf("speed average = %.0f lines/s across %d runs, want slow run included with 2 runs", averageLinesPerSecond, runs)
	}
	_, _, _, slowRestarts, slowAverage, slowMbit := scanner.speed.snapshot()
	expectedMbit := slowAverage * float64(len("10\tsubject\tposter\tThu, 16 Jan 2025 11:00:00 +0000\t<10>\t\t100\t1\r\n")) * 8 / 1e6
	if slowRestarts != 1 || slowAverage <= 0 || slowMbit < expectedMbit*0.999 || slowMbit > expectedMbit*1.001 {
		t.Errorf("slow restarts = %d, speed = %v lines/s, %v Mbit/s; want 1 restart at %v Mbit/s", slowRestarts, slowAverage, slowMbit, expectedMbit)
	}
	releaseRequests()
	select {
	case scanErr := <-completed:
		finished = true
		if scanErr != nil {
			t.Fatal(scanErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("scan did not finish")
	}
	if got := progress.remaining.Load(); got != 0 {
		t.Errorf("remaining articles after split ranges finish = %d, want 0", got)
	}
}

func TestSlowMessageRangeRestartDisabled(t *testing.T) {
	response := "224 overview follows\r\n10\tsubject\tposter\tThu, 16 Jan 2025 11:00:00 +0000\t<10>\t\t100\t1\r\n20\tsubject\tposter\tThu, 16 Jan 2025 11:00:00 +0000\t<20>\t\t100\t1\r\n.\r\n"
	pool, _ := newDeadlineTestPool(t, response)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	notifier := newCallbackNotifier(ctx, func() {})
	defer notifier.Stop()
	scanner := &messageScanner{ctx: ctx, startDate: time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC), headerLower: "no match", iterationNotifier: notifier}
	scanner.speed.add(1000000000, 0, time.Nanosecond, 1)
	ds := &DirectSearch{Log: make(chan string, 10), pool: pool, group: "test", overviewCommand: "OVER", config: DirectSearchConfig{Connections: 1, OverviewTimeout: 1, OverviewRetries: 1, DisableSlowScanRestart: true, SpeedMeasurementLines: 1, SlowConnectionThreshold: 0.75}, messageScanner: scanner, maxForwardScanTime: time.Hour}
	if _, err := ds.scanMessageRangeContext(ctx, messageScanRange{first: 10, last: 20, direction: scanForward}); err != nil {
		t.Fatal(err)
	}
	if got := scanner.messagesRead.Load(); got != 2 {
		t.Errorf("messages read = %d, want 2", got)
	}
	if logs := assertScannerLogs(t, ds.Log); strings.Contains(logs, "restarting scan") {
		t.Errorf("unexpected restart log: %s", logs)
	}
	if _, _, _, slowRestarts, _, _ := scanner.speed.snapshot(); slowRestarts != 0 {
		t.Errorf("slow restarts = %d, want 0", slowRestarts)
	}
}

func TestLogConnectionAverageSlowRestarts(t *testing.T) {
	ds := &DirectSearch{Log: make(chan string, 2)}
	speed := &connectionSpeed{}
	speed.add(100, 1000000, time.Second, 1)
	ds.logConnectionAverage(speed)
	assertScannerLogs(t, ds.Log, "average connection speed 100 lines/s, 8.00 Mbit/s (1 runs); 0 slow scans restarted, average slow speed 0 lines/s, 0.00 Mbit/s")

	speed.addSlowRestart(20, 2)
	speed.addSlowRestart(40, 4)
	ds.logConnectionAverage(speed)
	assertScannerLogs(t, ds.Log, "average connection speed 100 lines/s, 8.00 Mbit/s (1 runs); 2 slow scans restarted, average slow speed 30 lines/s, 3.00 Mbit/s")
}

func assertScannerLogs(t *testing.T, logs chan string, expected ...string) string {
	t.Helper()
	var messages []string
	for len(logs) > 0 {
		messages = append(messages, <-logs)
	}
	text := strings.Join(messages, "\n")
	for _, fragment := range expected {
		if !strings.Contains(text, fragment) {
			t.Errorf("logs do not contain %q: %s", fragment, text)
		}
	}
	return text
}

func TestScannerTimeoutRetryLogs(t *testing.T) {
	for _, scanner := range []string{"start message scanner", "message scanner"} {
		t.Run(scanner, func(t *testing.T) {
			ds := &DirectSearch{
				Log:                 make(chan string, 10),
				pool:                &timeoutTestPool{},
				config:              DirectSearchConfig{Connections: 1, OverviewRetries: 2},
				startMessageScanner: &startMessageScanner{ctx: context.Background()},
				messageScanner:      &messageScanner{ctx: context.Background()},
			}
			var err error
			if scanner == "start message scanner" {
				_, err = ds.startMessageScannerHeaders(10, 20)
			} else {
				_, err = ds.scanMessageRange(messageScanRange{first: 10, last: 20})
			}
			if err != ErrAllRequestsTimedOut {
				t.Fatalf("error = %v, want %v", err, ErrAllRequestsTimedOut)
			}
			expected := []string{
				scanner + ": connection acquisition or group selection for range 10-20 attempt 1/2 timed out",
				"retrying range",
				scanner + ": connection acquisition or group selection for range 10-20 attempt 2/2 timed out",
				"retries exhausted",
			}
			if scanner == "message scanner" {
				expected = append(expected, "range 10-20 timed out before any message was scanned", "restarting scan with range 10-20")
			}
			assertScannerLogs(t, ds.Log, expected...)
		})
	}
}

func (pool *deadlineTestPool) MaxConns() uint32 {
	if pool.maxConns > 0 {
		return pool.maxConns
	}
	return 1
}
func (pool *deadlineTestPool) Close() {}
func (pool *deadlineTestPool) Get(ctx context.Context) (*nntpPool.NNTPConn, error) {
	select {
	case conn := <-pool.connections:
		return conn, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (pool *deadlineTestPool) Put(conn *nntpPool.NNTPConn) { pool.connections <- conn }

func newDeadlineTestPool(t *testing.T, overviewResponse string, capabilityResponse ...string) (*deadlineTestPool, <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	overviewRequested := make(chan struct{}, 1)
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- conn
		defer conn.Close()
		fmt.Fprint(conn, "200 ready\r\n")
		reader := bufio.NewReader(conn)
		for {
			command, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			switch {
			case strings.HasPrefix(command, "CAPABILITIES"):
				response := "101 capability list\r\nHDR\r\nOVER\r\n.\r\n"
				if len(capabilityResponse) > 0 {
					response = capabilityResponse[0]
				}
				fmt.Fprint(conn, response)
			case strings.HasPrefix(command, "GROUP "):
				fmt.Fprint(conn, "211 1 1 1 test\r\n")
			case strings.HasPrefix(command, "OVER "), strings.HasPrefix(command, "HDR "), strings.HasPrefix(command, "XHDR "):
				fmt.Fprint(conn, overviewResponse)
				overviewRequested <- struct{}{}
			case strings.HasPrefix(command, "QUIT"):
				fmt.Fprint(conn, "205 bye\r\n")
				return
			}
		}
	}()
	conn, err := nntp.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	serverConn := <-accepted
	t.Cleanup(func() { serverConn.Close() })
	pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, 1)}
	pool.connections <- &nntpPool.NNTPConn{Conn: conn}
	return pool, overviewRequested
}

func TestNewAcceptsNilContext(t *testing.T) {
	pool, _ := newDeadlineTestPool(t, "")
	ds, err := New(pool, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ds.ctx == nil {
		t.Fatal("New returned a DirectSearch with a nil context")
	}
}

func TestNewReturnsConnectionWhenCapabilitiesFail(t *testing.T) {
	tests := []struct {
		name     string
		response string
		wantErr  error
	}{
		{name: "capabilities command fails", response: "500 unsupported\r\n"},
		{name: "server lacks HDR", response: "101 capability list\r\nOVER\r\n.\r\n", wantErr: ErrServerDoesNotSupportHDR},
		{name: "server lacks overview", response: "101 capability list\r\nHDR\r\n.\r\n", wantErr: ErrServerDoesNotSupportOverview},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool, _ := newDeadlineTestPool(t, "", test.response)
			if _, err := New(pool, context.Background()); err == nil {
				t.Fatal("New() unexpectedly succeeded")
			} else if test.wantErr != nil && err != test.wantErr {
				t.Fatalf("New() error = %v, want %v", err, test.wantErr)
			}
			select {
			case <-pool.connections:
			default:
				t.Fatal("connection was not returned to the pool")
			}
		})
	}
}

func TestMessageScannerMetricGettersSynchronizeScannerPublication(t *testing.T) {
	ds := &DirectSearch{}
	ready := make(chan struct{})
	done := make(chan struct{})
	go func() {
		close(ready)
		for range 10000 {
			ds.GetLinesRead()
			ds.GetBytesRead()
		}
		close(done)
	}()
	<-ready
	for range 1000 {
		ds.messageScannerMu.Lock()
		ds.messageScanner = &messageScanner{}
		ds.messageScannerMu.Unlock()
	}
	<-done
}

func TestStartMessageHeadersDeadline(t *testing.T) {
	for _, command := range []string{"HDR", "XHDR"} {
		t.Run(command, func(t *testing.T) {
			pool, _ := newDeadlineTestPool(t, "")
			ds := &DirectSearch{
				Log:                 make(chan string, 10),
				pool:                pool,
				group:               "test",
				hdrCommand:          command,
				config:              DirectSearchConfig{Connections: 1, OverviewTimeout: 1, OverviewRetries: 1},
				startMessageScanner: &startMessageScanner{ctx: context.Background()},
			}
			_, err := ds.startMessageScannerHeaders(1, 1)
			if err != ErrAllRequestsTimedOut {
				t.Fatalf("startMessageScannerHeaders error = %v, want %v", err, ErrAllRequestsTimedOut)
			}
			assertScannerLogs(t, ds.Log, "start message scanner: "+command+" request for range 1-1 attempt 1/1 timed out", "retries exhausted")
		})
	}
}

func TestMessageRangeDeadlineLogs(t *testing.T) {
	pool, _ := newDeadlineTestPool(t, "")
	ds := &DirectSearch{
		Log:             make(chan string, 10),
		pool:            pool,
		group:           "test",
		overviewCommand: "OVER",
		config:          DirectSearchConfig{OverviewTimeout: 1, OverviewRetries: 1},
		messageScanner:  &messageScanner{ctx: context.Background()},
	}
	_, err := ds.scanMessageRange(messageScanRange{first: 10, last: 20})
	if err != ErrAllRequestsTimedOut {
		t.Fatalf("scanMessageRange error = %v, want %v", err, ErrAllRequestsTimedOut)
	}
	logs := assertScannerLogs(t, ds.Log, "message scanner: overview request for range 10-20 attempt 1/1 timed out", "retries exhausted", "range 10-20 timed out before any message was scanned")
	if strings.Contains(logs, "restarting scan") {
		t.Errorf("unexpected restart log: %s", logs)
	}
}

func TestMessageRangeCancellationDoesNotLog(t *testing.T) {
	t.Run("during connection acquisition", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ds := &DirectSearch{
			Log:            make(chan string, 10),
			pool:           &cancelTimeoutTestPool{cancel: cancel},
			config:         DirectSearchConfig{OverviewRetries: 2},
			messageScanner: &messageScanner{ctx: ctx},
		}
		_, err := ds.scanMessageRange(messageScanRange{first: 10, last: 20})
		if err != context.Canceled {
			t.Fatalf("scanMessageRange error = %v, want %v", err, context.Canceled)
		}
		if len(ds.Log) != 0 {
			t.Fatalf("logged on cancellation: %q", <-ds.Log)
		}
	})

	t.Run("during overview read", func(t *testing.T) {
		pool, requested := newDeadlineTestPool(t, "")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ds := &DirectSearch{
			Log:             make(chan string, 10),
			pool:            pool,
			group:           "test",
			overviewCommand: "OVER",
			config:          DirectSearchConfig{OverviewTimeout: 10, OverviewRetries: 2},
			messageScanner:  &messageScanner{ctx: ctx},
		}
		type scanResult struct {
			err error
		}
		completed := make(chan scanResult, 1)
		go func() {
			_, err := ds.scanMessageRange(messageScanRange{first: 10, last: 20})
			completed <- scanResult{err: err}
		}()
		select {
		case <-requested:
		case <-time.After(time.Second):
			t.Fatal("overview request was not received")
		}
		cancel()
		select {
		case result := <-completed:
			if result.err != context.Canceled {
				t.Fatalf("scanMessageRange error = %v, want %v", result.err, context.Canceled)
			}
		case <-time.After(time.Second):
			t.Fatal("scan did not stop after cancellation")
		}
		if len(ds.Log) != 0 {
			t.Fatalf("logged on cancellation: %q", <-ds.Log)
		}
	})
}

func TestMessageRangeResumesAfterTimeout(t *testing.T) {
	for _, direction := range []messageScanDirection{scanForward, scanBackward} {
		t.Run(fmt.Sprintf("direction-%d", direction), func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			requests := make(chan string, 2)
			go func() {
				for index := 0; index < 2; index++ {
					server, acceptErr := listener.Accept()
					if acceptErr != nil {
						return
					}
					go func(index int) {
						defer server.Close()
						fmt.Fprint(server, "200 ready\r\n")
						reader := bufio.NewReader(server)
						for {
							command, readErr := reader.ReadString('\n')
							if readErr != nil {
								return
							}
							fields := strings.Fields(command)
							switch fields[0] {
							case "GROUP":
								fmt.Fprint(server, "211 20 1 20 test\r\n")
							case "OVER":
								requests <- fields[1]
								fmt.Fprint(server, "224 overview follows\r\n")
								if index == 0 {
									fmt.Fprint(server, "10\tmatch\tposter\tThu, 16 Jan 2025 09:00:00 +0000\t<10>\t\t100\t1\r\n12\tmatch\tposter\tThu, 16 Jan 2025 10:00:00 +0000\t<12>\t\t100\t1\r\n13\tpartial")
								} else {
									fmt.Fprint(server, "20\tmatch\tposter\tThu, 16 Jan 2025 11:00:00 +0000\t<20>\t\t100\t1\r\n.\r\n")
								}
							}
						}
					}(index)
				}
			}()
			pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, 2)}
			for range 2 {
				conn, dialErr := nntp.Dial("tcp", listener.Addr().String())
				if dialErr != nil {
					t.Fatal(dialErr)
				}
				pooledConn := &nntpPool.NNTPConn{Conn: conn}
				defer pooledConn.Close()
				pool.connections <- pooledConn
			}
			ctx := context.Background()
			notifier := newCallbackNotifier(ctx, func() {})
			defer notifier.Stop()
			scanner := &messageScanner{ctx: ctx, startDate: time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC), headerLower: "match", lines: make(chan string, 3), iterationNotifier: notifier}
			ds := &DirectSearch{Log: make(chan string, 10), pool: pool, group: "test", overviewCommand: "OVER", config: DirectSearchConfig{OverviewTimeout: 1, OverviewRetries: 2, DisableSlowScanRestart: true}, messageScanner: scanner, maxBackwardScanTime: time.Hour}
			dateLimit, err := ds.scanMessageRange(messageScanRange{first: 10, last: 20, direction: direction})
			if err != nil {
				t.Fatal(err)
			}
			if dateLimit != (direction == scanBackward) {
				t.Errorf("dateLimit = %v", dateLimit)
			}
			for _, want := range []string{"10-20", "13-20"} {
				if got := <-requests; got != want {
					t.Errorf("range = %s, want %s", got, want)
				}
			}
			if got := scanner.messagesRead.Load(); got != 3 {
				t.Errorf("messages read = %d, want 3", got)
			}
			if got := len(scanner.lines); got != 3 {
				t.Errorf("queued lines = %d, want 3", got)
			}
			assertScannerLogs(t, ds.Log, "range 10-20 timed out after message 12", "restarting scan with range 13-20")
		})
	}
}

func TestMessageRangeTimeoutAfterLastArticle(t *testing.T) {
	pool, _ := newDeadlineTestPool(t, "224 overview follows\r\n20\tmatch\tposter\tThu, 16 Jan 2025 09:00:00 +0000\t<20>\t\t100\t1\r\n")
	ctx := context.Background()
	notifier := newCallbackNotifier(ctx, func() {})
	defer notifier.Stop()
	scanner := &messageScanner{ctx: ctx, startDate: time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC), headerLower: "match", lines: make(chan string, 1), iterationNotifier: notifier}
	ds := &DirectSearch{Log: make(chan string, 10), pool: pool, group: "test", overviewCommand: "OVER", config: DirectSearchConfig{OverviewTimeout: 1, OverviewRetries: 2}, messageScanner: scanner, maxBackwardScanTime: time.Hour}
	dateLimit, err := ds.scanMessageRange(messageScanRange{first: 10, last: 20, direction: scanBackward})
	if err != nil || !dateLimit {
		t.Fatalf("scanMessageRange() = (%v, %v), want (true, nil)", dateLimit, err)
	}
	if got := scanner.messagesRead.Load(); got != 1 {
		t.Errorf("messages read = %d, want 1", got)
	}
	logs := assertScannerLogs(t, ds.Log, "range 10-20 timed out after message 20")
	if strings.Contains(logs, "restarting scan") {
		t.Errorf("unexpected restart log: %s", logs)
	}
}

func TestMessageScannerDateBoundaryCancelsOnlyRangesBeyondBoundary(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, 5)}
	requests := make(chan string, 5)
	allowBoundary := make(chan struct{})
	releaseCloser := make(chan struct{})
	fartherCancelled := make(chan struct{}, 1)
	go func() {
		for range 5 {
			server, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func(server net.Conn) {
				defer server.Close()
				fmt.Fprint(server, "200 ready\r\n")
				reader := bufio.NewReader(server)
				for {
					command, readErr := reader.ReadString('\n')
					if readErr != nil {
						return
					}
					fields := strings.Fields(command)
					switch fields[0] {
					case "GROUP":
						fmt.Fprint(server, "211 50 81 130 test\r\n")
					case "OVER":
						requests <- fields[1]
						switch fields[1] {
						case "101-110":
							fmt.Fprint(server, "224 overview follows\r\n109\tmatch\tposter\tThu, 16 Jan 2025 11:00:00 +0000\t<109>\t\t1\t1\r\n")
							<-releaseCloser
							fmt.Fprint(server, "110\tmatch\tposter\tThu, 16 Jan 2025 11:01:00 +0000\t<110>\t\t1\t1\r\n.\r\n")
						case "91-100":
							fmt.Fprint(server, "224 overview follows\r\n91\tmatch\tposter\tThu, 16 Jan 2025 10:00:00 +0000\t<91>\t\t1\t1\r\n.\r\n")
						case "111-120":
							<-allowBoundary
							fmt.Fprint(server, "224 overview follows\r\n111\tmatch\tposter\tThu, 16 Jan 2025 13:00:00 +0000\t<111>\t\t1\t1\r\n.\r\n")
						case "81-90":
							fmt.Fprint(server, "224 overview follows\r\n81\tmatch\tposter\tThu, 16 Jan 2025 10:00:00 +0000\t<81>\t\t1\t1\r\n.\r\n")
						case "121-130":
							fmt.Fprint(server, "224 overview follows\r\n121\tmatch\tposter\tThu, 16 Jan 2025 11:00:00 +0000\t<121>\t\t1\t1\r\n")
							if _, readErr := reader.ReadString('\n'); readErr != nil {
								fartherCancelled <- struct{}{}
							}
							return
						}
					case "QUIT":
						fmt.Fprint(server, "205 bye\r\n")
						return
					}
				}
			}(server)
		}
	}()
	for range 5 {
		conn, dialErr := nntp.Dial("tcp", listener.Addr().String())
		if dialErr != nil {
			t.Fatal(dialErr)
		}
		pool.connections <- &nntpPool.NNTPConn{Conn: conn}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	notifier := newCallbackNotifier(ctx, func() {})
	defer notifier.Stop()
	scanner := &messageScanner{
		ctx: ctx, cancel: cancel, startDate: time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC),
		headerLower: "absent", lines: make(chan string, 4), iterationNotifier: notifier,
	}
	ds := &DirectSearch{
		Log: make(chan string, 10), pool: pool, group: "test", groupFirstArticle: 81, groupLastArticle: 130,
		overviewCommand: "OVER", config: DirectSearchConfig{Connections: 5, MessageScannerStep: 10, OverviewTimeout: 5, OverviewRetries: 1},
		messageScanner: scanner, maxForwardScanTime: time.Hour, maxBackwardScanTime: time.Hour,
	}
	done := make(chan struct{})
	go func() {
		ds.scanOutward(100)
		close(done)
	}()
	gotRanges := make(map[string]bool)
	for len(gotRanges) < 5 {
		select {
		case scanRange := <-requests:
			gotRanges[scanRange] = true
		case <-time.After(time.Second):
			t.Fatalf("started ranges = %v, want all five ranges", gotRanges)
		}
	}
	deadline := time.After(time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for scanner.messagesRead.Load() < 4 {
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatalf("messages read before boundary = %d, want four", scanner.messagesRead.Load())
		}
	}
	for ds.EstimatedMaxMessagesToScan.Load() < 5 {
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatalf("estimate before boundary = %d, want at least 5", ds.EstimatedMaxMessagesToScan.Load())
		}
	}
	close(allowBoundary)

	select {
	case <-fartherCancelled:
	case <-time.After(time.Second):
		t.Fatal("range beyond the boundary range was not cancelled")
	}
	deadline = time.After(time.Second)
	for ds.EstimatedMaxMessagesToScan.Load() != 6 {
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatalf("estimate with closer range running = %d, want 6", ds.EstimatedMaxMessagesToScan.Load())
		}
	}
	close(releaseCloser)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("closer range did not complete after the farther range was cancelled")
	}
	if got := scanner.messagesRead.Load(); got != 6 {
		t.Fatalf("messages read = %d, want six from the boundary, closer, backward, and cancelled ranges", got)
	}
	if got := ds.EstimatedMaxMessagesToScan.Load(); got != 6 {
		t.Fatalf("estimate after all ranges finish = %d, want 6", got)
	}
}

func TestStartMessageScannerBoundaryLogs(t *testing.T) {
	pool, _ := newDeadlineTestPool(t, "225 headers follow\r\n.\r\n")
	ds := &DirectSearch{
		Log: make(chan string, 10), pool: pool, ctx: context.Background(), group: "test",
		groupFirstArticle: 1, groupLastArticle: 1, hdrCommand: "HDR",
		config: DirectSearchConfig{Connections: 1, OverviewTimeout: 1, OverviewRetries: 1, StartMessageScannerStep: 1, StartMessageDateTolerance: time.Minute},
	}
	_, err := ds.StartMessageScanner(time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC), nil)
	if err != ErrNoMessageFoundNearStartDate {
		t.Fatalf("StartMessageScanner error = %v, want %v", err, ErrNoMessageFoundNearStartDate)
	}
	assertScannerLogs(t, ds.Log, "start message scanner: searching group test", "search boundary reached at articles 1-1 without usable dates", "search ended:")
}

func TestStartMessageHeadersCancellation(t *testing.T) {
	pool, requested := newDeadlineTestPool(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ds := &DirectSearch{
		pool:                pool,
		group:               "test",
		hdrCommand:          "HDR",
		config:              DirectSearchConfig{Connections: 1, OverviewTimeout: 10, OverviewRetries: 1},
		startMessageScanner: &startMessageScanner{ctx: ctx},
	}
	done := make(chan struct{})
	go func() {
		ds.startMessageScannerHeaders(1, 1)
		close(done)
	}()
	select {
	case <-requested:
	case <-time.After(time.Second):
		t.Fatal("HDR command was not received")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt the HDR command")
	}
}

func TestMessageScannerUsesSelectedOverviewReader(t *testing.T) {
	tests := []struct {
		name         string
		header       string
		capabilities string
		command      string
	}{
		{name: "OVER only", header: "HDR", capabilities: "OVER", command: "OVER"},
		{name: "XOVER only", header: "HDR", capabilities: "XOVER", command: "XOVER"},
		{name: "both", header: "HDR", capabilities: "XOVER\r\nOVER", command: "OVER"},
		{name: "capability arguments", header: "HDR RANGE", capabilities: "OVER MSGID", command: "OVER"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { listener.Close() })
			commands := make(chan string, 8)
			accepted := make(chan net.Conn, 1)
			go func() {
				serverConn, err := listener.Accept()
				if err != nil {
					return
				}
				accepted <- serverConn
				defer serverConn.Close()
				fmt.Fprint(serverConn, "200 ready\r\n")
				reader := bufio.NewReader(serverConn)
				for {
					command, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					fields := strings.Fields(command)
					switch fields[0] {
					case "CAPABILITIES":
						fmt.Fprintf(serverConn, "101 capability list\r\n%s\r\n%s\r\n.\r\n", test.header, test.capabilities)
					case "GROUP":
						fmt.Fprint(serverConn, "211 1000 1 1000 test\r\n")
					case "OVER", "XOVER":
						commands <- fields[0]
						var first, last int
						if _, err := fmt.Sscanf(fields[1], "%d-%d", &first, &last); err != nil {
							return
						}
						fmt.Fprint(serverConn, "224 overview follows\r\n")
						for article := first; article <= last; article++ {
							var subject string
							switch article {
							case 500:
								subject = `release "sample.rar" (1/2)`
							case 501:
								subject = `release "sample.rar" (2/2)`
							}
							if subject != "" {
								date := time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC).Add(time.Duration(article-500) * time.Minute)
								fmt.Fprintf(serverConn, "%d\t%s\tposter@example.test\t%s\t<message-%d@example.test>\t\t1000\t10\r\n", article, subject, date.Format("Mon, 02 Jan 2006 15:04:05 -0700"), article)
							}
						}
						fmt.Fprint(serverConn, ".\r\n")
					case "QUIT":
						fmt.Fprint(serverConn, "205 bye\r\n")
						return
					}
				}
			}()

			clientConn, err := nntp.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			serverConn := <-accepted
			t.Cleanup(func() { serverConn.Close() })
			pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, 1)}
			pool.connections <- &nntpPool.NNTPConn{Conn: clientConn}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ds, err := New(pool, ctx)
			if err != nil {
				t.Fatal(err)
			}
			ds.group = "test"
			ds.groupFirstArticle = 1
			ds.groupLastArticle = 1000
			ds.config = DirectSearchConfig{Connections: 2, OverviewTimeout: 1, OverviewRetries: 1, MessageScannerStep: 2}

			nzb, err := ds.MessageScanner("release", StartMessageScannerResult{MessageID: 500, Date: time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC)}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if nzb.TotalFiles != 1 || nzb.TotalSegments != 2 {
				t.Fatalf("NZB totals = files %d, segments %d; want 1 file and 2 segments", nzb.TotalFiles, nzb.TotalSegments)
			}
			if len(nzb.Files) != 1 || len(nzb.Files[0].Segments) != 2 {
				t.Fatalf("NZB contains %d files and %d segments", len(nzb.Files), len(nzb.Files[0].Segments))
			}
			assertScannerLogs(t, ds.Log, "message scanner: searching group test", "found complete NZB")
			for range 2 {
				select {
				case command := <-commands:
					if command != test.command {
						t.Fatalf("range command = %s, want %s", command, test.command)
					}
				case <-time.After(time.Second):
					t.Fatalf("expected %s range request", test.command)
				}
			}
		})
	}
}

func TestMessageScannerRefillsAvailableConnections(t *testing.T) {
	for _, connectionCount := range []int{2, 3} {
		t.Run(fmt.Sprintf("%d connections", connectionCount), func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			requests := make(chan string, connectionCount+1)
			fast := make(chan struct{})
			hold := make(chan struct{})
			go func() {
				for range connectionCount {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					go func() {
						defer conn.Close()
						fmt.Fprint(conn, "200 ready\r\n")
						reader := bufio.NewReader(conn)
						for {
							command, err := reader.ReadString('\n')
							if err != nil {
								return
							}
							fields := strings.Fields(command)
							switch fields[0] {
							case "GROUP":
								fmt.Fprint(conn, "211 100 1 100 test\r\n")
							case "OVER":
								requests <- fields[1]
								if fields[1] == "51-51" {
									<-fast
								} else {
									<-hold
								}
								fmt.Fprint(conn, "224 overview follows\r\n.\r\n")
							}
						}
					}()
				}
			}()
			pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, connectionCount)}
			for range connectionCount {
				conn, err := nntp.Dial("tcp", listener.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				pool.connections <- &nntpPool.NNTPConn{Conn: conn}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer func() {
				cancel()
				select {
				case <-fast:
				default:
					close(fast)
				}
				close(hold)
			}()
			ds := &DirectSearch{
				pool: pool, ctx: ctx, group: "test", overviewCommand: "OVER", groupFirstArticle: 1, groupLastArticle: 100,
				config: DirectSearchConfig{Connections: uint(connectionCount), OverviewTimeout: 10, OverviewRetries: 1, MessageScannerStep: 1},
			}
			done := make(chan struct{})
			go func() {
				ds.MessageScanner("missing", StartMessageScannerResult{MessageID: 50, Date: time.Now()}, nil)
				close(done)
			}()
			for range connectionCount {
				select {
				case <-requests:
				case <-time.After(time.Second):
					t.Fatal("not all connections started a range")
				}
			}
			close(fast)
			select {
			case <-requests:
			case <-time.After(time.Second):
				t.Fatal("available connection did not start a new range while other ranges were blocked")
			}
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("scanner did not stop after cancellation")
			}
		})
	}
}

func TestMessageScannerReturnsPartialAtBoundaries(t *testing.T) {
	startDate := time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC)
	tests := []struct {
		name         string
		start        uint
		subjects     map[int]string
		wantSegments int
		wantRequests []string
		wantLogs     []string
		failAt       int
	}{
		{
			name:  "partial across both boundaries",
			start: 3,
			subjects: map[int]string{
				2: `release "sample.rar" (1/3)`,
				3: `release alternate "other.rar" (1/3)`,
				4: `release "sample.rar" (2/3)`,
			},
			wantSegments: 2,
			wantRequests: []string{"1-1", "2-2", "3-3", "4-4", "5-5"},
			wantLogs:     []string{"forward date boundary reached", "backward date boundary reached", "forward group boundary reached", "backward group boundary reached", "returning partial NZB"},
		},
		{
			name:         "starting article at group edge",
			start:        1,
			subjects:     map[int]string{1: `release "sample.rar" (1/3)`},
			wantSegments: 1,
			wantRequests: []string{"1-1", "2-2", "3-3"},
			wantLogs:     []string{"backward group boundary reached", "forward date boundary reached", "returning partial NZB"},
		},
		{
			name:         "no matching messages",
			start:        3,
			wantRequests: []string{"1-1", "2-2", "3-3", "4-4", "5-5"},
			wantLogs:     []string{"boundaries reached without an NZB match"},
		},
		{
			name:         "request failure is not boundary exhaustion",
			start:        3,
			subjects:     map[int]string{4: `release "sample.rar" (1/3)`},
			wantRequests: []string{"3-3", "4-4"},
			wantLogs:     []string{"overview request for range 3-3 attempt 1/1 failed", "retries exhausted", "scan failed"},
			failAt:       3,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			requests := make(chan string, 10)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				fmt.Fprint(conn, "200 ready\r\n")
				reader := bufio.NewReader(conn)
				for {
					command, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					fields := strings.Fields(command)
					switch fields[0] {
					case "GROUP":
						fmt.Fprint(conn, "211 5 1 5 test\r\n")
					case "XOVER":
						fmt.Fprint(conn, "500 request failed\r\n")
					case "OVER":
						requests <- fields[1]
						var first, last int
						if _, err := fmt.Sscanf(fields[1], "%d-%d", &first, &last); err != nil {
							return
						}
						if first == test.failAt {
							fmt.Fprint(conn, "500 request failed\r\n")
							continue
						}
						fmt.Fprint(conn, "224 overview follows\r\n")
						for article := first; article <= last; article++ {
							subject := test.subjects[article]
							if subject == "" {
								subject = "unrelated"
							}
							date := startDate.Add(time.Duration(article-int(test.start)) * time.Minute)
							fmt.Fprintf(conn, "%d\t%s\tposter@example.test\t%s\t<message-%d@example.test>\t\t1000\t10\r\n", article, subject, date.Format("Mon, 02 Jan 2006 15:04:05 -0700"), article)
						}
						fmt.Fprint(conn, ".\r\n")
					}
				}
			}()
			conn, err := nntp.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			pool := &deadlineTestPool{connections: make(chan *nntpPool.NNTPConn, 1)}
			pooledConn := &nntpPool.NNTPConn{Conn: conn}
			defer pooledConn.Close()
			pool.connections <- pooledConn
			ds := &DirectSearch{
				Log:  make(chan string, 30),
				pool: pool, ctx: context.Background(), group: "test", overviewCommand: "OVER", groupFirstArticle: 1, groupLastArticle: 5,
				maxForwardScanTime: time.Minute, maxBackwardScanTime: time.Minute,
				config: DirectSearchConfig{Connections: 1, OverviewTimeout: 1, OverviewRetries: 1, MessageScannerStep: 1},
			}
			nzb, err := ds.MessageScanner("release", StartMessageScannerResult{MessageID: test.start, Date: startDate}, nil)
			if test.failAt != 0 {
				if nzb != nil || err == nil || !strings.Contains(err.Error(), "all requests failed") {
					t.Fatalf("MessageScanner() = %v, %v; want a request error", nzb, err)
				}
			} else if test.wantSegments == 0 {
				if nzb != nil || err != ErrNoCompleteNzbFound {
					t.Fatalf("MessageScanner() = %v, %v; want no result and %v", nzb, err, ErrNoCompleteNzbFound)
				}
			} else if err != nil || nzb == nil || len(nzb.Files) != 1 || len(nzb.Files[0].Segments) != test.wantSegments {
				t.Fatalf("MessageScanner() = %+v, %v; want one file with %d segments", nzb, err, test.wantSegments)
			} else if isCompleteNzb(nzb) {
				t.Fatal("expected an incomplete NZB")
			}
			assertScannerLogs(t, ds.Log, test.wantLogs...)
			seen := make(map[string]bool)
			for len(requests) > 0 {
				seen[<-requests] = true
			}
			if len(seen) != len(test.wantRequests) {
				t.Fatalf("scanned ranges = %v, want %v", seen, test.wantRequests)
			}
			for _, request := range test.wantRequests {
				if !seen[request] {
					t.Fatalf("scanned ranges = %v, missing %s", seen, request)
				}
			}
		})
	}
}

func TestDateBeyondScanLimit(t *testing.T) {
	startDate := time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC)
	limit := 10 * time.Minute
	tests := []struct {
		name      string
		date      time.Time
		direction messageScanDirection
		want      bool
	}{
		{name: "forward beyond limit", date: startDate.Add(11 * time.Minute), direction: scanForward, want: true},
		{name: "forward within limit", date: startDate.Add(9 * time.Minute), direction: scanForward},
		{name: "backward beyond limit", date: startDate.Add(-11 * time.Minute), direction: scanBackward, want: true},
		{name: "backward within limit", date: startDate.Add(-9 * time.Minute), direction: scanBackward},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := dateBeyondScanLimit(test.date, startDate, limit, test.direction); got != test.want {
				t.Fatalf("dateBeyondScanLimit() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestMessageScanUpdatesEstimatedMaxMessages(t *testing.T) {
	baseDate := time.Date(2025, time.January, 16, 11, 0, 0, 0, time.UTC)
	makeLine := func(number int, date time.Time) string {
		return fmt.Sprintf("%d\tsubject\tposter@example.test\t%s\t<message-%d@example.test>\t\t1000\t10",
			number, date.Format("Mon, 02 Jan 2006 15:04:05 -0700"), number)
	}
	ds := &DirectSearch{
		groupFirstArticle:   100,
		groupLastArticle:    5100,
		maxForwardScanTime:  30 * time.Second,
		maxBackwardScanTime: time.Minute,
		config: DirectSearchConfig{
			Connections:        4,
			MessageScannerStep: 100,
		},
		messageScanner: &messageScanner{startMessageID: 2600},
	}
	ds.EstimatedMaxMessagesToScan.Store(10000000)
	if got, want := ds.estimateMaxMessagesToScan(2600, 0), uint(5001); got != want {
		t.Fatalf("estimate without range samples = %d, want %d", got, want)
	}

	ds.updateEstimatedMaxMessagesToScan(makeLine(1000, baseDate), makeLine(1100, baseDate.Add(10*time.Second)))
	if got, want := ds.EstimatedMaxMessagesToScan.Load(), uint64(1000); got != want {
		t.Fatalf("estimate after first sample = %d, want %d", got, want)
	}
	ds.updateEstimatedMaxMessagesToScan(makeLine(2000, baseDate), makeLine(2200, baseDate.Add(10*time.Second)))
	if got, want := ds.EstimatedMaxMessagesToScan.Load(), uint64(1600); got != want {
		t.Fatalf("estimate after second sample = %d, want %d", got, want)
	}
	ds.updateEstimatedMaxMessagesToScan(makeLine(3000, baseDate), makeLine(3001, baseDate))
	if got, want := ds.EstimatedMaxMessagesToScan.Load(), uint64(1600); got != want {
		t.Fatalf("estimate after invalid sample = %d, want unchanged %d", got, want)
	}

	ds.messageScanner.messagesRead.Store(2000)
	ds.updateEstimatedMaxMessagesToScan(makeLine(1000, baseDate), makeLine(1100, baseDate.Add(10*time.Second)))
	if got := ds.EstimatedMaxMessagesToScan.Load(); got-got/10 <= 2000 {
		t.Fatalf("estimate after progress exceeds revised estimate = %d, want progress below 90%%", got)
	}
	ds.messageScanner.boundariesReached = true
	ds.EstimatedMaxMessagesToScan.Store(2000)
	ds.growEstimatedMaxMessagesToScan()
	ds.updateEstimatedMaxMessagesToScan(makeLine(1000, baseDate), makeLine(1100, baseDate.Add(10*time.Second)))
	if got := ds.EstimatedMaxMessagesToScan.Load(); got != 2000 {
		t.Fatalf("estimate after boundaries reached = %d, want 2000", got)
	}
}

func TestGrowMessageEstimate(t *testing.T) {
	tests := []struct {
		name         string
		estimate     uint64
		messagesRead uint64
		want         uint64
	}{
		{name: "below threshold", estimate: 100, messagesRead: 89, want: 100},
		{name: "at threshold", estimate: 100, messagesRead: 90, want: 110},
		{name: "repeated growth", estimate: 100, messagesRead: 100, want: 121},
		{name: "round up", estimate: 11, messagesRead: 10, want: 13},
		{name: "zero estimate", estimate: 0, messagesRead: 0, want: 1},
		{name: "saturate", estimate: ^uint64(0) - 1, messagesRead: ^uint64(0), want: ^uint64(0)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := growMessageEstimate(test.estimate, test.messagesRead); got != test.want {
				t.Fatalf("growMessageEstimate(%d, %d) = %d, want %d", test.estimate, test.messagesRead, got, test.want)
			}
		})
	}
}

func TestCompletedNzbCancelsAllScannerWork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ds := &DirectSearch{
		messageScanner: &messageScanner{
			ctx:    ctx,
			cancel: cancel,
			results: map[string]map[string]nzbparser.NzbFile{
				"set": {
					"file": {
						Subject:  `release "sample.rar" (1/1)`,
						Segments: nzbparser.NzbSegments{{Number: 1, Id: "segment-id", Bytes: 100}},
					},
				},
			},
		},
	}

	if nzb := ds.completedNzb(); nzb == nil {
		t.Fatal("expected the complete NZB to be returned")
	}
	if ctx.Err() != context.Canceled {
		t.Fatalf("scanner context error = %v, want %v", ctx.Err(), context.Canceled)
	}
}

func TestSetConfigSpeedSettings(t *testing.T) {
	config := DirectSearchConfig{
		Connections:               1,
		MessageScannerStep:        1,
		OverviewTimeout:           1,
		OverviewRetries:           1,
		StartMessageScannerStep:   1,
		StartMessageDateTolerance: time.Minute,
		MaxForwardScanTime:        time.Hour,
		MaxBackwardScanTime:       time.Hour,
	}
	ds := &DirectSearch{}
	if err := ds.SetConfig(config); err != nil {
		t.Fatalf("SetConfig defaults error = %v", err)
	}
	if ds.config.SpeedMeasurementLines != 1000 {
		t.Fatalf("SpeedMeasurementLines = %d, want 1000", ds.config.SpeedMeasurementLines)
	}
	if ds.config.SlowConnectionThreshold != 0.75 {
		t.Fatalf("SlowConnectionThreshold = %v, want 0.75", ds.config.SlowConnectionThreshold)
	}
	if ds.config.NzbCompletionCheckInterval != DefaultNzbCompletionCheckInterval {
		t.Fatalf("NzbCompletionCheckInterval = %v, want %v", ds.config.NzbCompletionCheckInterval, DefaultNzbCompletionCheckInterval)
	}
	if ds.config.LinesChannelSize != DefaultLinesChannelSize {
		t.Fatalf("LinesChannelSize = %d, want %d", ds.config.LinesChannelSize, DefaultLinesChannelSize)
	}

	config.SpeedMeasurementLines = 500
	config.SlowConnectionThreshold = 0.5
	config.DisableSlowScanRestart = true
	config.NzbCompletionCheckInterval = 100 * time.Millisecond
	config.LinesChannelSize = 500
	if err := ds.SetConfig(config); err != nil {
		t.Fatalf("SetConfig custom speed settings error = %v", err)
	}
	if ds.config.SpeedMeasurementLines != 500 || ds.config.SlowConnectionThreshold != 0.5 {
		t.Fatalf("custom speed settings = %d, %v", ds.config.SpeedMeasurementLines, ds.config.SlowConnectionThreshold)
	}
	if !ds.GetConfig().DisableSlowScanRestart {
		t.Fatal("DisableSlowScanRestart was not retained")
	}
	if ds.config.NzbCompletionCheckInterval != 100*time.Millisecond {
		t.Fatalf("NzbCompletionCheckInterval = %v, want 100ms", ds.config.NzbCompletionCheckInterval)
	}
	if ds.config.LinesChannelSize != 500 {
		t.Fatalf("LinesChannelSize = %d, want 500", ds.config.LinesChannelSize)
	}

	config.SlowConnectionThreshold = 1.1
	if err := ds.SetConfig(config); err != ErrSlowConnectionThresholdInvalid {
		t.Fatalf("SetConfig threshold error = %v, want %v", err, ErrSlowConnectionThresholdInvalid)
	}

	config.SlowConnectionThreshold = 0.75
	config.NzbCompletionCheckInterval = -time.Millisecond
	if err := ds.SetConfig(config); err != ErrNzbCompletionCheckIntervalInvalid {
		t.Fatalf("SetConfig interval error = %v, want %v", err, ErrNzbCompletionCheckIntervalInvalid)
	}
}

func TestSetConfigRequiresMessageScanTimeBounds(t *testing.T) {
	config := DirectSearchConfig{
		Connections:               1,
		MessageScannerStep:        1,
		OverviewTimeout:           1,
		OverviewRetries:           1,
		StartMessageScannerStep:   1,
		StartMessageDateTolerance: time.Minute,
		MaxForwardScanTime:        time.Hour,
		MaxBackwardScanTime:       time.Hour,
	}
	ds := &DirectSearch{}

	config.MaxForwardScanTime = 0
	if err := ds.SetConfig(config); err != ErrMaxForwardScanTimeMustBeGreaterThanZero {
		t.Fatalf("SetConfig forward-bound error = %v, want %v", err, ErrMaxForwardScanTimeMustBeGreaterThanZero)
	}
	config.MaxForwardScanTime = time.Hour
	config.MaxBackwardScanTime = 0
	if err := ds.SetConfig(config); err != ErrMaxBackwardScanTimeMustBeGreaterThanZero {
		t.Fatalf("SetConfig backward-bound error = %v, want %v", err, ErrMaxBackwardScanTimeMustBeGreaterThanZero)
	}
}
