package nntpFastDirectSearch

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"html"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tensai75/nntp"
	"github.com/Tensai75/nzbparser"
	"github.com/Tensai75/subjectparser"
)

// messageScanner holds state for the bidirectional subject scan.
type messageScanner struct {
	headerLower       string
	ctx               context.Context
	cancel            context.CancelFunc
	startDate         time.Time
	startMessageID    uint
	messageRates      []float64
	boundariesReached bool
	iterationNotifier *callbackNotifier
	lines             chan string
	parserWorkers     sync.WaitGroup
	parseTasks        sync.WaitGroup
	results           map[string]map[string]nzbparser.NzbFile
	resultsMutex      sync.Mutex
	result            *nzbparser.Nzb
	err               error
	errorOnce         sync.Once
	messagesRead      atomic.Uint64
	bytesRead         atomic.Uint64
	speed             connectionSpeed
}

const (
	// speedLogInterval is the interval at which connection speed is logged.
	speedLogInterval = 5 * time.Second
	// DefaultNzbCompletionCheckInterval is the default interval between complete-NZB checks.
	DefaultNzbCompletionCheckInterval = 250 * time.Millisecond
	// DefaultLinesChannelSize is the default buffer size for overview lines awaiting parsing.
	DefaultLinesChannelSize = uint(1000)
)

// connectionSpeed accumulates the speeds of successful range runs.
type connectionSpeed struct {
	mu                 sync.Mutex
	runs               int
	linesPerSecond     float64
	mbitPerSecond      float64
	slowRestarts       int
	slowLinesPerSecond float64
	slowMbitPerSecond  float64
}

func (s *connectionSpeed) add(lines, bytes uint64, elapsed time.Duration, minRuns int) bool {
	// Ranges without articles say nothing about the connection speed.
	if lines == 0 || elapsed <= 0 {
		return false
	}
	seconds := elapsed.Seconds()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs++
	s.linesPerSecond += float64(lines) / seconds
	s.mbitPerSecond += float64(bytes) * 8 / 1e6 / seconds
	return s.runs == minRuns
}

func (s *connectionSpeed) average() (linesPerSecond, mbitPerSecond float64, runs int) {
	linesPerSecond, mbitPerSecond, runs, _, _, _ = s.snapshot()
	return
}

func (s *connectionSpeed) addSlowRestart(linesPerSecond, mbitPerSecond float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.slowRestarts++
	s.slowLinesPerSecond += linesPerSecond
	s.slowMbitPerSecond += mbitPerSecond
}

func (s *connectionSpeed) snapshot() (linesPerSecond, mbitPerSecond float64, runs, slowRestarts int, slowLinesAverage, slowMbitAverage float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs == 0 {
		return 0, 0, 0, s.slowRestarts, 0, 0
	}
	if s.slowRestarts > 0 {
		slowLinesAverage = s.slowLinesPerSecond / float64(s.slowRestarts)
		slowMbitAverage = s.slowMbitPerSecond / float64(s.slowRestarts)
	}
	return s.linesPerSecond / float64(s.runs), s.mbitPerSecond / float64(s.runs), s.runs, s.slowRestarts, slowLinesAverage, slowMbitAverage
}

var (
	// ErrInvalidStartMessage indicates that the message scanner start article is outside the selected group.
	ErrInvalidStartMessage = fmt.Errorf("start message is outside the selected group")
	// ErrMessageScannerCancelled indicates that the message scan was cancelled by its parent context.
	ErrMessageScannerCancelled = fmt.Errorf("message scanner cancelled")
	// ErrStartMessageDateUnavailable indicates that the supplied start result has no usable article date.
	ErrStartMessageDateUnavailable = fmt.Errorf("could not read the start message date")
	// ErrNoCompleteNzbFound indicates that no complete NZB match was found before the configured scan limits.
	ErrNoCompleteNzbFound = fmt.Errorf("no complete NZB file found within the configured scan times")
)

type messageScanDirection uint8

const (
	scanBackward messageScanDirection = iota
	scanForward
)

type messageScanRange struct {
	first     uint
	last      uint
	direction messageScanDirection
}

type messageRangeProgressKey struct{}

type messageRangeProgress struct {
	remaining atomic.Uint64
}

// MessageScanner scans outwards from startMessage and returns the first complete
// NZB found, or a partial NZB if both scan boundaries are reached first.
func (ds *DirectSearch) MessageScanner(header string, startResult StartMessageScannerResult, iterationFunc func()) (*nzbparser.Nzb, error) {
	if ds.group == "" {
		return nil, ErrNoGroupSelected
	}
	if startResult.MessageID < ds.groupFirstArticle || startResult.MessageID > ds.groupLastArticle {
		return nil, ErrInvalidStartMessage
	}
	if ds.config.MessageScannerStep == 0 {
		return nil, ErrMessageScannerStepMustBeGreaterThanZero
	}
	if !ds.messageScannerRunning.CompareAndSwap(false, true) {
		return nil, ErrMessageScannerAlreadyRunning
	}
	defer ds.messageScannerRunning.Store(false)
	ds.EstimatedMaxMessagesToScan.Store(10000000)

	if iterationFunc == nil {
		iterationFunc = func() {}
	}
	scanCtx, scanCancel := context.WithCancel(ds.ctx)
	defer scanCancel()
	linesChannelSize := ds.config.LinesChannelSize
	if linesChannelSize == 0 {
		linesChannelSize = DefaultLinesChannelSize
	}
	scanner := &messageScanner{
		headerLower:    strings.ToLower(header),
		ctx:            scanCtx,
		cancel:         scanCancel,
		startDate:      startResult.Date,
		startMessageID: startResult.MessageID,
		lines:          make(chan string, int(linesChannelSize)),
		results:        make(map[string]map[string]nzbparser.NzbFile),
	}
	ds.messageScannerMu.Lock()
	ds.messageScanner = scanner
	ds.messageScannerMu.Unlock()
	if ds.messageScanner.startDate.IsZero() {
		return nil, ErrStartMessageDateUnavailable
	}
	ds.messageScanner.iterationNotifier = newCallbackNotifier(scanCtx, iterationFunc)
	defer ds.messageScanner.iterationNotifier.Stop()

	ds.log(fmt.Sprintf("message scanner: searching group %s from article %d dated %s, forward limit %s, backward limit %s", ds.group, startResult.MessageID, startResult.Date.Format(time.RFC3339), ds.maxForwardScanTime, ds.maxBackwardScanTime))
	ds.log(fmt.Sprintf("using %s as overview command", ds.hdrCommand))
	connectionCount := max(1, int(ds.config.Connections))
	for range connectionCount {
		ds.messageScanner.parserWorkers.Go(func() {
			ds.parseMessageLines()
		})
	}
	nzbCheckCtx, stopNzbCheck := context.WithCancel(scanCtx)
	var nzbCheck sync.WaitGroup
	nzbCheck.Go(func() {
		ds.checkCompletedNzb(nzbCheckCtx)
	})
	speedCtx, stopSpeedLog := context.WithCancel(scanCtx)
	var speedLog sync.WaitGroup
	speedLog.Go(func() {
		ds.logAverageSpeed(speedCtx, &scanner.speed, connectionCount)
	})
	ds.scanOutward(startResult.MessageID)
	stopSpeedLog()
	speedLog.Wait()
	stopNzbCheck()
	nzbCheck.Wait()
	close(ds.messageScanner.lines)
	ds.messageScanner.parserWorkers.Wait()
	ds.completedNzb()
	ds.messageScanner.resultsMutex.Lock()
	result, scanErr := ds.messageScanner.result, ds.messageScanner.err
	ds.messageScanner.resultsMutex.Unlock()
	if result != nil {
		ds.log(fmt.Sprintf("message scanner: found complete NZB with %d files and %d segments", len(result.Files), result.TotalSegments))
		return result, nil
	}
	if scanErr != nil {
		ds.log(fmt.Sprintf("message scanner: scan failed: %v", scanErr))
		return nil, scanErr
	}
	if ds.ctx.Err() != nil {
		ds.log("message scanner: scan cancelled")
		return nil, ErrMessageScannerCancelled
	}
	if result := ds.partialNzb(); result != nil {
		ds.log(fmt.Sprintf("message scanner: boundaries reached; returning partial NZB with %d files and %d segments", len(result.Files), result.TotalSegments))
		return result, nil
	}
	ds.log("message scanner: boundaries reached without an NZB match")
	return nil, ErrNoCompleteNzbFound
}

func (ds *DirectSearch) logConnectionAverage(speed *connectionSpeed) {
	if lines, mbit, runs, slowRestarts, slowLines, slowMbit := speed.snapshot(); runs > 0 {
		ds.log(fmt.Sprintf("message scanner: average connection speed %.0f lines/s, %.2f Mbit/s (%d runs); %d slow scans restarted, average slow speed %.0f lines/s, %.2f Mbit/s", lines, mbit, runs, slowRestarts, slowLines, slowMbit))
	}
}

// logAverageSpeed stays silent until at least minRuns runs have succeeded.
func (ds *DirectSearch) logAverageSpeed(ctx context.Context, speed *connectionSpeed, minRuns int) {
	ticker := time.NewTicker(speedLogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, _, runs := speed.average(); runs >= minRuns {
				ds.logConnectionAverage(speed)
			}
		}
	}
}

func (ds *DirectSearch) scanOutward(startMessage uint) {
	connectionCount := max(1, int(ds.config.Connections))
	rangeSize := ds.config.MessageScannerStep
	forwardActive := startMessage < ds.groupLastArticle
	backwardActive := startMessage >= ds.groupFirstArticle
	forwardReached := !forwardActive
	backwardReached := !backwardActive
	forwardNext := startMessage + 1
	backwardNext := startMessage
	type rangeResult struct {
		scanRange messageScanRange
		progress  *messageRangeProgress
		dateLimit bool
		err       error
	}
	type rangeCancellation struct {
		scanRange messageScanRange
		cancel    context.CancelFunc
		progress  *messageRangeProgress
		cancelled bool
	}
	completed := make(chan rangeResult, connectionCount)
	rangeCancels := map[messageScanDirection][]*rangeCancellation{
		scanForward:  {},
		scanBackward: {},
	}
	if !forwardActive {
		ds.log(fmt.Sprintf("message scanner: forward group boundary already reached at article %d", startMessage))
	}
	running := 0
	nextDirection := scanForward
	for running > 0 || forwardActive || backwardActive {
		for running < connectionCount && (forwardActive || backwardActive) && ds.messageScanner.ctx.Err() == nil {
			direction := nextDirection
			if !forwardActive {
				direction = scanBackward
			} else if !backwardActive {
				direction = scanForward
			}
			var scanRange messageScanRange
			if direction == scanForward {
				last := ds.groupLastArticle
				if rangeSize-1 < last-forwardNext {
					last = forwardNext + rangeSize - 1
				}
				scanRange = messageScanRange{first: forwardNext, last: last, direction: direction}
				forwardActive = last < ds.groupLastArticle
				if forwardActive {
					forwardNext = last + 1
				}
				nextDirection = scanBackward
			} else {
				first := ds.groupFirstArticle
				if backwardNext-first >= rangeSize-1 {
					first = backwardNext - rangeSize + 1
				}
				scanRange = messageScanRange{first: first, last: backwardNext, direction: direction}
				backwardActive = first > ds.groupFirstArticle
				if backwardActive {
					backwardNext = first - 1
				}
				nextDirection = scanForward
			}
			progress := &messageRangeProgress{}
			progress.remaining.Store(uint64(scanRange.last - scanRange.first + 1))
			rangeCtx, rangeCancel := context.WithCancel(context.WithValue(ds.messageScanner.ctx, messageRangeProgressKey{}, progress))
			rangeCancels[scanRange.direction] = append(rangeCancels[scanRange.direction], &rangeCancellation{scanRange: scanRange, cancel: rangeCancel, progress: progress})
			running++
			go func() {
				dateLimit, err := ds.scanMessageRangeContext(rangeCtx, scanRange)
				rangeCancel()
				completed <- rangeResult{scanRange: scanRange, progress: progress, dateLimit: dateLimit, err: err}
			}()
		}
		if running == 0 {
			break
		}
		result := <-completed
		running--
		activeRanges := rangeCancels[result.scanRange.direction]
		for index, activeRange := range activeRanges {
			if activeRange.progress == result.progress {
				rangeCancels[result.scanRange.direction] = append(activeRanges[:index], activeRanges[index+1:]...)
				break
			}
		}
		if result.err != nil && !errors.Is(result.err, context.Canceled) && ds.messageScanner.ctx.Err() == nil {
			ds.recordMessageScannerError(result.err)
		}
		if result.err == nil {
			direction := "backward"
			groupBoundary := result.scanRange.first == ds.groupFirstArticle
			if result.scanRange.direction == scanForward {
				direction = "forward"
				groupBoundary = result.scanRange.last == ds.groupLastArticle
			}
			if groupBoundary {
				ds.log(fmt.Sprintf("message scanner: %s group boundary reached in range %d-%d", direction, result.scanRange.first, result.scanRange.last))
			}
			if groupBoundary || result.dateLimit {
				if result.scanRange.direction == scanForward {
					forwardReached = true
				} else {
					backwardReached = true
				}
			}
			if result.dateLimit {
				ds.log(fmt.Sprintf("message scanner: %s date boundary reached in range %d-%d", direction, result.scanRange.first, result.scanRange.last))
			}
		}
		if result.dateLimit {
			if result.scanRange.direction == scanForward {
				forwardActive = false
			} else {
				backwardActive = false
			}
			for _, activeRange := range rangeCancels[result.scanRange.direction] {
				beyondBoundaryRange := activeRange.scanRange.first > result.scanRange.last
				if result.scanRange.direction == scanBackward {
					beyondBoundaryRange = activeRange.scanRange.last < result.scanRange.first
				}
				if beyondBoundaryRange {
					activeRange.cancelled = true
					activeRange.cancel()
				}
			}
		}
		if forwardReached && backwardReached && ds.messageScanner.ctx.Err() == nil {
			var remaining uint64
			for _, ranges := range rangeCancels {
				for _, activeRange := range ranges {
					if !activeRange.cancelled {
						remaining += activeRange.progress.remaining.Load()
					}
				}
			}
			ds.messageScanner.resultsMutex.Lock()
			ds.messageScanner.boundariesReached = true
			ds.EstimatedMaxMessagesToScan.Store(ds.messageScanner.messagesRead.Load() + remaining)
			ds.messageScanner.resultsMutex.Unlock()
		}
	}
	ds.messageScanner.parseTasks.Wait()
}

func (ds *DirectSearch) scanMessageRange(scanRange messageScanRange) (bool, error) {
	return ds.scanMessageRangeContext(ds.messageScanner.ctx, scanRange)
}

func splitSlowMessageRange(scanRange messageScanRange, used, total uint32) []messageScanRange {
	count := uint(1)
	if used < total {
		quarterOfTotal := total / 4
		if quarterOfTotal > used {
			count += uint(quarterOfTotal - used)
		}
	}
	count = min(count, scanRange.last-scanRange.first+1)
	ranges := make([]messageScanRange, 0, count)
	first := scanRange.first
	remaining := scanRange.last - scanRange.first + 1
	for parts := count; parts > 0; parts-- {
		size := remaining / parts
		last := first + size - 1
		ranges = append(ranges, messageScanRange{first: first, last: last, direction: scanRange.direction})
		first = last + 1
		remaining -= size
	}
	return ranges
}

func (ds *DirectSearch) restartSlowMessageRange(ctx context.Context, ranges []messageScanRange) (bool, error) {
	if len(ranges) == 1 {
		return ds.scanMessageRangeContext(ctx, ranges[0])
	}
	type result struct {
		dateLimit bool
		err       error
	}
	completed := make(chan result, len(ranges))
	for _, scanRange := range ranges {
		go func() {
			dateLimit, err := ds.scanMessageRangeContext(ctx, scanRange)
			completed <- result{dateLimit: dateLimit, err: err}
		}()
	}
	var dateLimit bool
	var firstErr error
	for range ranges {
		result := <-completed
		dateLimit = dateLimit || result.dateLimit
		if firstErr == nil {
			firstErr = result.err
		}
	}
	return dateLimit, firstErr
}

func (ds *DirectSearch) scanMessageRangeContext(ctx context.Context, scanRange messageScanRange) (bool, error) {
	var lastErr error
	var firstLine, lastLine string
	var lastMessage uint
	var haveLastMessage bool
	progress, _ := ctx.Value(messageRangeProgressKey{}).(*messageRangeProgress)
	progressNext := scanRange.first
	progressDone := false
	var retryAfterTimeout bool
	timeoutCount := uint(0)
	logTimeout := func() {
		if haveLastMessage {
			ds.log(fmt.Sprintf("message scanner: range %d-%d timed out after message %d", scanRange.first, scanRange.last, lastMessage))
		} else {
			ds.log(fmt.Sprintf("message scanner: range %d-%d timed out before any message was scanned", scanRange.first, scanRange.last))
		}
	}
	for attempt := range ds.config.OverviewRetries {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
		}
		if retryAfterTimeout {
			ds.log(fmt.Sprintf("message scanner: restarting scan with range %d-%d", scanRange.first, scanRange.last))
			retryAfterTimeout = false
		}
		conn, err := ds.getConn(ctx)
		if err != nil {
			if ctx.Err() == nil {
				ds.logScanAttemptFailure(ctx, "message scanner", "connection acquisition or group selection", scanRange.first, scanRange.last, attempt+1, err)
			}
			lastErr = err
			if errors.Is(err, os.ErrDeadlineExceeded) && ctx.Err() == nil {
				timeoutCount++
				logTimeout()
				retryAfterTimeout = true
			}
			continue
		}
		stop := interruptOnCancel(ctx, conn)
		var reader *bufio.Reader
		var runLines, runBytes uint64
		runStart := time.Now()
		intervalLines := uint64(0)
		intervalBytes := uint64(0)
		intervalStart := runStart
		var readStart time.Time
		switch ds.overviewCommand {
		case "OVER":
			reader, err = conn.OverReader(int(scanRange.first), int(scanRange.last))
		case "XOVER":
			reader, err = conn.XOverReader(int(scanRange.first), int(scanRange.last))
		default:
			err = ErrServerDoesNotSupportOverview
		}
		if err == nil {
			reader = bufio.NewReaderSize(reader, 128*1024)
			for {
				select {
				case <-ctx.Done():
					return false, ctx.Err()
				default:
				}
				readStart = time.Now()
				if err = conn.SetReadDeadline(readStart.Add(time.Duration(ds.config.OverviewTimeout) * time.Second)); err != nil {
					break
				}
				var line string
				line, err = reader.ReadString('\n')
				if err != nil {
					break
				}
				rawLength := uint64(len(line))
				line = strings.TrimSpace(line)
				if line == "" || line == "." {
					break
				}
				runLines++
				runBytes += rawLength
				intervalLines++
				intervalBytes += rawLength
				if firstLine == "" {
					firstLine = line
				}
				lastLine = line
				messagesRead := ds.messageScanner.messagesRead.Add(1)
				estimate := ds.EstimatedMaxMessagesToScan.Load()
				if messagesRead >= estimate-estimate/10 {
					ds.growEstimatedMaxMessagesToScan()
				}
				ds.messageScanner.bytesRead.Add(uint64(len(line)))
				ds.messageScanner.iterationNotifier.Enqueue()
				if strings.Contains(strings.ToLower(line), ds.messageScanner.headerLower) {
					ds.messageScanner.parseTasks.Add(1)
					select {
					case ds.messageScanner.lines <- line:
					case <-ctx.Done():
						ds.messageScanner.parseTasks.Done()
						err = ctx.Err()
					}
					if err != nil {
						break
					}
				}
				if number, _, ok := strings.Cut(line, "\t"); ok {
					if parsed, parseErr := strconv.ParseUint(number, 10, strconv.IntSize); parseErr == nil && uint(parsed) >= scanRange.first && uint(parsed) <= scanRange.last {
						lastMessage = uint(parsed)
						haveLastMessage = true
						if progress != nil && !progressDone && lastMessage >= progressNext {
							progress.remaining.Add(^(uint64(lastMessage - progressNext)))
							if lastMessage == scanRange.last {
								progressDone = true
							} else {
								progressNext = lastMessage + 1
							}
						}
					}
				}
				if !ds.config.DisableSlowScanRestart && ds.config.SpeedMeasurementLines > 0 && intervalLines >= uint64(ds.config.SpeedMeasurementLines) {
					intervalElapsed := time.Since(intervalStart)
					averageLinesPerSecond, _, averageRuns := ds.messageScanner.speed.average()
					if intervalElapsed > 0 && averageRuns >= int(ds.config.Connections) && haveLastMessage && lastMessage < scanRange.last {
						currentLinesPerSecond := float64(intervalLines) / intervalElapsed.Seconds()
						if currentLinesPerSecond < averageLinesPerSecond*ds.config.SlowConnectionThreshold {
							remaining := scanRange
							remaining.first = lastMessage + 1
							used, _ := ds.pool.Conns()
							maxConns := ds.pool.MaxConns()
							ranges := splitSlowMessageRange(remaining, used, maxConns)
							currentMbitPerSecond := float64(intervalBytes) * 8 / 1e6 / intervalElapsed.Seconds()
							ds.messageScanner.speed.addSlowRestart(currentLinesPerSecond, currentMbitPerSecond)
							if ds.messageScanner.speed.add(runLines, runBytes, time.Since(runStart), max(1, int(ds.config.Connections))) {
								ds.logConnectionAverage(&ds.messageScanner.speed)
							}
							conn.SetDeadline(time.Now())
							conn.Close()
							ds.pool.Put(conn)
							stop()
							return ds.restartSlowMessageRange(ctx, ranges)
						}
					}
					intervalLines = 0
					intervalBytes = 0
					intervalStart = time.Now()
				}
			}
		}
		stop()
		runElapsed := time.Since(runStart)
		if err != nil {
			conn.SetDeadline(time.Now())
			conn.Close()
			ds.pool.Put(conn)
			lastErr = err
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				timeoutCount++
				logTimeout()
				retryAfterTimeout = true
				if haveLastMessage && lastMessage == scanRange.last && ctx.Err() == nil {
					err = nil
					// Leave the idle timeout out of the measured time.
					runElapsed = readStart.Sub(runStart)
				}
			}
			if err != nil {
				ds.logScanAttemptFailure(ctx, "message scanner", "overview request", scanRange.first, scanRange.last, attempt+1, err)
				if errors.Is(err, os.ErrDeadlineExceeded) && haveLastMessage {
					scanRange.first = lastMessage + 1
				}
				continue
			}
		} else {
			if deadlineErr := conn.SetDeadline(time.Time{}); deadlineErr != nil {
				conn.Close()
			}
			ds.pool.Put(conn)
		}
		if ds.messageScanner.speed.add(runLines, runBytes, runElapsed, max(1, int(ds.config.Connections))) {
			ds.logConnectionAverage(&ds.messageScanner.speed)
		}
		if progress != nil && !progressDone {
			progress.remaining.Add(^(uint64(scanRange.last - progressNext)))
		}
		ds.updateEstimatedMaxMessagesToScan(firstLine, lastLine)
		firstDate := overviewDateFromLine(firstLine)
		lastDate := overviewDateFromLine(lastLine)
		limit := ds.maxBackwardScanTime
		if scanRange.direction == scanForward {
			limit = ds.maxForwardScanTime
		}
		return dateBeyondScanLimit(firstDate, ds.messageScanner.startDate, limit, scanRange.direction) || dateBeyondScanLimit(lastDate, ds.messageScanner.startDate, limit, scanRange.direction), nil
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if timeoutCount == ds.config.OverviewRetries {
		return false, ErrAllRequestsTimedOut
	}
	if lastErr == nil {
		lastErr = ErrUnknownError
	}
	return false, ErrAllRequestsFailed(lastErr)
}

func (ds *DirectSearch) checkCompletedNzb(ctx context.Context) {
	interval := ds.config.NzbCompletionCheckInterval
	if interval <= 0 {
		interval = DefaultNzbCompletionCheckInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ds.completedNzb()
		}
	}
}

func (ds *DirectSearch) parseMessageLines() {
	for line := range ds.messageScanner.lines {
		func() {
			defer ds.messageScanner.parseTasks.Done()
			if ds.messageScanner.ctx.Err() != nil {
				return
			}
			overview, err := nntp.ParseOverviewLine(line)
			if err != nil {
				ds.log(fmt.Sprintf("Failed to parse overview line %q: %v", line, err))
				return
			}
			ds.processMessageOverview(overview)
		}()
	}
}

func (ds *DirectSearch) processMessageOverview(overview nntp.MessageOverview) {
	subjectText := html.UnescapeString(strings.ToValidUTF8(overview.Subject, ""))
	if !strings.Contains(strings.ToLower(subjectText), ds.messageScanner.headerLower) {
		return
	}
	subject, err := subjectparser.Parse(subjectText)
	if err != nil {
		return
	}
	escapedGroup := html.EscapeString(ds.group)
	ds.messageScanner.resultsMutex.Lock()
	defer ds.messageScanner.resultsMutex.Unlock()
	if overview.MessageId == "" {
		return
	}
	poster := strings.ToValidUTF8(overview.From, "")
	date := overview.Date.Unix()
	if date < 0 || overview.Date.IsZero() {
		date = 0
	}
	headerHash := GetMD5Hash(subject.Header + poster + strconv.Itoa(subject.TotalFiles))
	fileHash := GetMD5Hash(headerHash + subject.Filename + strconv.Itoa(subject.File) + strconv.Itoa(subject.TotalSegments))
	if _, ok := ds.messageScanner.results[headerHash]; !ok {
		ds.messageScanner.results[headerHash] = make(map[string]nzbparser.NzbFile)
	}
	file, ok := ds.messageScanner.results[headerHash][fileHash]
	if !ok {
		file = nzbparser.NzbFile{
			Groups:       []string{escapedGroup},
			Subject:      subject.Subject,
			Poster:       poster,
			Number:       subject.File,
			Filename:     subject.Filename,
			Basefilename: subject.Basefilename,
		}
	}
	if len(file.Groups) == 0 || file.Groups[len(file.Groups)-1] != escapedGroup {
		file.Groups = append(file.Groups, escapedGroup)
	}
	if subject.Segment == 1 {
		file.Subject = subject.Subject
	}
	if int(date) > file.Date {
		file.Date = int(date)
	}
	file.Segments = append(file.Segments, nzbparser.NzbSegment{
		Number: subject.Segment,
		Id:     html.EscapeString(strings.Trim(overview.MessageId, "<>")),
		Bytes:  overview.Bytes,
	})
	ds.messageScanner.results[headerHash][fileHash] = file
}

func (ds *DirectSearch) completedNzb() *nzbparser.Nzb {
	ds.messageScanner.resultsMutex.Lock()
	defer ds.messageScanner.resultsMutex.Unlock()
	if ds.messageScanner.result != nil {
		return ds.messageScanner.result
	}
	for _, files := range ds.messageScanner.results {
		nzb := buildNzb(files)
		if !isCompleteNzb(nzb) {
			continue
		}
		sortNzb(nzb)
		ds.messageScanner.result = nzb
		ds.messageScanner.cancel()
		return nzb
	}
	return nil
}

func (ds *DirectSearch) partialNzb() *nzbparser.Nzb {
	ds.messageScanner.resultsMutex.Lock()
	defer ds.messageScanner.resultsMutex.Unlock()
	var best *nzbparser.Nzb
	bestSegments := 0
	bestKey := ""
	for key, files := range ds.messageScanner.results {
		nzb := buildNzb(files)
		segments := 0
		for _, file := range nzb.Files {
			segments += len(file.Segments)
		}
		if segments > bestSegments || segments == bestSegments && segments > 0 && key < bestKey {
			best, bestSegments, bestKey = nzb, segments, key
		}
	}
	if best != nil {
		sortNzb(best)
	}
	return best
}

func buildNzb(files map[string]nzbparser.NzbFile) *nzbparser.Nzb {
	nzb := &nzbparser.Nzb{}
	for _, file := range files {
		nzb.Files = append(nzb.Files, file)
	}
	nzbparser.MakeUnique(nzb)
	nzbparser.ScanNzbFile(nzb)
	return nzb
}

func sortNzb(nzb *nzbparser.Nzb) {
	sort.Sort(nzb.Files)
	for index := range nzb.Files {
		sort.Sort(nzb.Files[index].Segments)
	}
}

func isCompleteNzb(nzb *nzbparser.Nzb) bool {
	if nzb.TotalFiles == 0 || len(nzb.Files) < nzb.TotalFiles {
		return false
	}
	for _, file := range nzb.Files {
		if file.TotalSegments == 0 {
			return false
		}
		segments := make(map[int]struct{}, len(file.Segments))
		for _, segment := range file.Segments {
			segments[segment.Number] = struct{}{}
		}
		if len(segments) < file.TotalSegments {
			return false
		}
	}
	return true
}

func overviewDateFromLine(line string) time.Time {
	if line == "" {
		return time.Time{}
	}
	overview, err := nntp.ParseOverviewLine(line)
	if err != nil {
		return time.Time{}
	}
	return overview.Date
}

func estimateArticlesPerSecondFromLines(firstLine, lastLine string) float64 {
	first, err := nntp.ParseOverviewLine(firstLine)
	if err != nil {
		return 0
	}
	last, err := nntp.ParseOverviewLine(lastLine)
	if err != nil {
		return 0
	}
	messageDelta := last.MessageNumber - first.MessageNumber
	timeDelta := last.Date.Sub(first.Date).Seconds()
	if messageDelta < 0 {
		messageDelta = -messageDelta
	}
	if timeDelta < 0 {
		timeDelta = -timeDelta
	}
	if messageDelta == 0 || timeDelta == 0 {
		return 0
	}
	return float64(messageDelta) / timeDelta
}

func (ds *DirectSearch) updateEstimatedMaxMessagesToScan(firstLine, lastLine string) {
	rate := estimateArticlesPerSecondFromLines(firstLine, lastLine)
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return
	}
	ds.messageScanner.resultsMutex.Lock()
	if ds.messageScanner.boundariesReached {
		ds.messageScanner.resultsMutex.Unlock()
		return
	}
	ds.messageScanner.messageRates = append(ds.messageScanner.messageRates, rate)
	medianRate := medianFloat64(ds.messageScanner.messageRates)
	estimate := ds.estimateMaxMessagesToScan(ds.messageScanner.startMessageID, medianRate)
	ds.EstimatedMaxMessagesToScan.Store(growMessageEstimate(uint64(estimate), ds.messageScanner.messagesRead.Load()))
	ds.messageScanner.resultsMutex.Unlock()
}

func (ds *DirectSearch) growEstimatedMaxMessagesToScan() {
	ds.messageScanner.resultsMutex.Lock()
	defer ds.messageScanner.resultsMutex.Unlock()
	if !ds.messageScanner.boundariesReached {
		estimate := ds.EstimatedMaxMessagesToScan.Load()
		ds.EstimatedMaxMessagesToScan.Store(growMessageEstimate(estimate, ds.messageScanner.messagesRead.Load()))
	}
}

func growMessageEstimate(estimate, messagesRead uint64) uint64 {
	for messagesRead >= estimate-estimate/10 {
		increase := estimate / 10
		if estimate%10 != 0 {
			increase++
		}
		increase = max(uint64(1), increase)
		if estimate > ^uint64(0)-increase {
			return ^uint64(0)
		}
		estimate += increase
	}
	return estimate
}

func (ds *DirectSearch) estimateMaxMessagesToScan(startMessageID uint, rate float64) uint {
	if startMessageID < ds.groupFirstArticle || startMessageID > ds.groupLastArticle {
		return 0
	}
	backwardAvailable := startMessageID - ds.groupFirstArticle + 1
	forwardAvailable := ds.groupLastArticle - startMessageID
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return backwardAvailable + forwardAvailable
	}
	workersPerDirection := uint(max(1, int(ds.config.Connections/2)))
	rangeSize := ds.config.MessageScannerStep
	if rangeSize == 0 || workersPerDirection > ^uint(0)/rangeSize {
		return backwardAvailable + forwardAvailable
	}
	batchSize := workersPerDirection * rangeSize
	return estimateMessagesForDuration(rate, ds.maxBackwardScanTime, backwardAvailable, batchSize) +
		estimateMessagesForDuration(rate, ds.maxForwardScanTime, forwardAvailable, batchSize)
}

func estimateMessagesForDuration(rate float64, duration time.Duration, available, batchSize uint) uint {
	if available == 0 {
		return 0
	}
	if duration <= 0 || batchSize == 0 {
		return available
	}
	projected := rate * duration.Seconds()
	if math.IsNaN(projected) || math.IsInf(projected, 0) || projected >= float64(available) {
		return available
	}
	estimated := uint(math.Ceil(projected))
	if estimated == 0 {
		estimated = 1
	}
	batches := (estimated-1)/batchSize + 1
	maxBatches := (available-1)/batchSize + 1
	if batches >= maxBatches {
		return available
	}
	return batches * batchSize
}

func medianFloat64(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2
}

func dateBeyondScanLimit(date, startDate time.Time, limit time.Duration, direction messageScanDirection) bool {
	if date.IsZero() || limit <= 0 {
		return false
	}
	if direction == scanForward {
		return date.After(startDate.Add(limit))
	}
	return date.Before(startDate.Add(-limit))
}

func (ds *DirectSearch) recordMessageScannerError(err error) {
	if err == nil || ds.messageScanner == nil {
		return
	}
	ds.messageScanner.errorOnce.Do(func() {
		ds.messageScanner.resultsMutex.Lock()
		ds.messageScanner.err = err
		ds.messageScanner.resultsMutex.Unlock()
		ds.messageScanner.cancel()
	})
}
