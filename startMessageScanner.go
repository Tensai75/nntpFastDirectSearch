package nntpFastDirectSearch

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"os"
	"time"

	"github.com/Tensai75/nntp"
)

type startMessageScanner struct {
	ctx               context.Context
	startDate         time.Time
	iterationNotifier *callbackNotifier
}

// StartMessageScannerResult identifies the article nearest to a requested date.
type StartMessageScannerResult struct {
	// MessageID is the NNTP article number nearest to the requested date.
	MessageID uint
	// Date is the parsed Date header value from the selected article.
	Date time.Time
	err  error
}

var (
	// ErrUnknownError indicates that a start-message request batch failed without a diagnostic underlying error.
	ErrUnknownError = fmt.Errorf("unknown error")
	// ErrNoMessageFoundNearStartDate indicates that no article date fell within StartMessageDateTolerance.
	ErrNoMessageFoundNearStartDate = fmt.Errorf("no message found within the configured tolerance of the start date")
	// ErrAllRequestsTimedOut indicates that every concurrent HDR or XHDR attempt exhausted its deadline.
	ErrAllRequestsTimedOut = fmt.Errorf("all requests timed out")
	// ErrAllRequestsFailed creates an error describing the last failure across a failed HDR or XHDR request batch.
	ErrAllRequestsFailed = func(err error) error {
		return fmt.Errorf("all requests failed - last error: %v", err)
	}
)

// StartMessageScanner returns the message nearest to startDate when it is
// within the configured StartMessageDateTolerance. It uses HDR or XHDR according to server capabilities.
func (ds *DirectSearch) StartMessageScanner(startDate time.Time, iterationFunc func()) (StartMessageScannerResult, error) {
	if ds.group == "" {
		return StartMessageScannerResult{}, ErrNoGroupSelected
	}
	if !ds.startMessageScannerRunning.CompareAndSwap(false, true) {
		return StartMessageScannerResult{}, ErrStartMessageScannerAlreadyRunning
	}
	defer ds.startMessageScannerRunning.Store(false)

	if iterationFunc == nil {
		iterationFunc = func() {}
	}
	scanCtx, scanCancel := context.WithCancel(ds.ctx)
	defer scanCancel()
	ds.startMessageScanner = &startMessageScanner{
		ctx:       scanCtx,
		startDate: startDate,
	}
	ds.startMessageScanner.iterationNotifier = newCallbackNotifier(scanCtx, iterationFunc)
	defer ds.startMessageScanner.iterationNotifier.Stop()

	ds.log(fmt.Sprintf("start message scanner: searching group %s articles %d-%d for date %s", ds.group, ds.groupFirstArticle, ds.groupLastArticle, startDate.Format(time.RFC3339)))
	ds.log(fmt.Sprintf("using %s as header overview command", ds.hdrCommand))
	result := ds.findNearestMessageByDate()
	if result.err != nil {
		if scanCtx.Err() == nil || !errors.Is(result.err, scanCtx.Err()) {
			ds.log(fmt.Sprintf("start message scanner: search ended: %v", result.err))
		}
	} else {
		ds.log(fmt.Sprintf("start message scanner: found article %d dated %s", result.MessageID, result.Date.Format(time.RFC3339)))
	}
	return result, result.err
}

func (ds *DirectSearch) findNearestMessageByDate() StartMessageScannerResult {
	low, high := ds.groupFirstArticle, ds.groupLastArticle
	target := ds.startMessageScanner.startDate
	var best StartMessageScannerResult
	bestDelta := time.Duration(1<<63 - 1)

	for low <= high {
		select {
		case <-ds.startMessageScanner.ctx.Done():
			return StartMessageScannerResult{err: ds.startMessageScanner.ctx.Err()}
		default:
		}

		mid := low + (high-low)/2
		halfStep := ds.config.StartMessageScannerStep / 2
		begin := low
		if mid-low > halfStep {
			begin = mid - halfStep
		}
		end := high
		if high-mid > halfStep {
			end = mid + halfStep
		}

		results, err := ds.startMessageScannerHeaders(begin, end)
		if err != nil {
			return StartMessageScannerResult{err: err}
		}
		closest, dates, closestDelta := closestStartMessage(results, target)
		if closestDelta < bestDelta {
			best = closest
			bestDelta = closestDelta
		}

		if len(dates) == 0 {
			if begin == low && end == high || end == ^uint(0) {
				ds.log(fmt.Sprintf("start message scanner: search boundary reached at articles %d-%d without usable dates", begin, end))
				break
			}
			low = end + 1
		} else {
			medianDate := TimeMedian(dates)
			if target.Before(medianDate) {
				if begin == 0 || begin == low {
					ds.log(fmt.Sprintf("start message scanner: lower search boundary reached at article %d", begin))
					break
				}
				high = begin - 1
			} else {
				if end == high || end == ^uint(0) {
					ds.log(fmt.Sprintf("start message scanner: upper search boundary reached at article %d", end))
					break
				}
				low = end + 1
			}
		}
		ds.startMessageScanner.iterationNotifier.Enqueue()
	}

	if bestDelta <= ds.config.StartMessageDateTolerance {
		return best
	}
	return StartMessageScannerResult{err: ErrNoMessageFoundNearStartDate}
}

func closestStartMessage(results []*nntp.HDRResult, target time.Time) (StartMessageScannerResult, []time.Time, time.Duration) {
	var dates []time.Time
	var closest StartMessageScannerResult
	closestDelta := time.Duration(1<<63 - 1)
	for _, result := range results {
		date, err := mail.ParseDate(result.Value)
		if err != nil {
			continue
		}
		dates = append(dates, date)
		delta := date.Sub(target)
		if delta < 0 {
			delta = -delta
		}
		if delta < closestDelta {
			closestDelta = delta
			closest = StartMessageScannerResult{MessageID: uint(result.Number), Date: date}
		}
	}
	return closest, dates, closestDelta
}

func (ds *DirectSearch) startMessageScannerHeaders(begin, end uint) ([]*nntp.HDRResult, error) {
	type attemptResult struct {
		results []*nntp.HDRResult
		err     error
	}
	ctx := ds.startMessageScanner.ctx
	var lastErr error
	timeoutCount := uint(0)
	var attempted uint
	for attempted < ds.config.OverviewRetries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batchSize := min(ds.config.Connections, ds.config.OverviewRetries-attempted)
		batchCtx, cancel := context.WithCancel(ctx)
		completed := make(chan attemptResult, batchSize)
		for range batchSize {
			attempted++
			attempt := attempted
			go func() {
				results, err := ds.startMessageScannerHeadersAttempt(batchCtx, begin, end, attempt)
				completed <- attemptResult{results: results, err: err}
			}()
		}
		var winner []*nntp.HDRResult
		found := false
		for range batchSize {
			result := <-completed
			if result.err == nil && !found {
				winner = result.results
				found = true
				cancel()
			} else if result.err != nil {
				lastErr = result.err
				if errors.Is(result.err, os.ErrDeadlineExceeded) {
					timeoutCount++
				}
			}
		}
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if found {
			return winner, nil
		}
	}
	if timeoutCount == ds.config.OverviewRetries {
		return nil, ErrAllRequestsTimedOut
	}
	if lastErr == nil {
		lastErr = ErrUnknownError
	}
	return nil, ErrAllRequestsFailed(lastErr)
}

func (ds *DirectSearch) startMessageScannerHeadersAttempt(ctx context.Context, begin, end, attempt uint) ([]*nntp.HDRResult, error) {
	conn, err := ds.getConn(ctx)
	if err != nil {
		if ctx.Err() == nil {
			ds.logScanAttemptFailure(ctx, "start message scanner", "connection acquisition or group selection", begin, end, attempt, err)
		}
		return nil, err
	}
	stop := interruptOnCancel(ctx, conn)
	var results []*nntp.HDRResult
	switch ds.hdrCommand {
	case "HDR":
		results, err = conn.HDR("Date", int(begin), int(end))
	case "XHDR":
		results, err = conn.XHDR("Date", int(begin), int(end))
	default:
		err = ErrServerDoesNotSupportHDR
	}
	stop()
	if err == nil {
		if err := conn.SetDeadline(time.Time{}); err != nil {
			conn.Close()
		}
		ds.pool.Put(conn)
		return results, nil
	}
	conn.SetDeadline(time.Now())
	conn.Close()
	ds.pool.Put(conn)
	if ctx.Err() == nil {
		ds.logScanAttemptFailure(ctx, "start message scanner", ds.hdrCommand+" request", begin, end, attempt, err)
	}
	return nil, err
}
