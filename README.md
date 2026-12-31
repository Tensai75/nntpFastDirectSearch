# nntpFastDirectSearch

A high-performance Go library for efficient NNTP (Network News Transfer Protocol) group scanning and searching. It provides utilities to locate messages by date and build NZB files from message subject parsing and matching using concurrent workers and connection pooling.

## Features

- **Date-Based Start Lookup**: Finds the article nearest to a target date using `HDR` or `XHDR`, within the configured nearest-date tolerance. The search narrows the article range using median dates from each sampled window.
- **Bidirectional Message Scanning**: Searches newer and older articles around a known start message, subject to configurable article-window and date limits.
- **Complete NZB Assembly**: Parses overview subjects, matches a search header, groups matching segments and files, validates completeness, and returns a sorted NZB result.
- **Partial NZB Fallback**: When both scan boundaries are reached without a complete match, returns the partial result with the most recovered segments.
- **Concurrent Overview Requests**: Uses the configured number of pooled NNTP connections and refills available connections while forward and backward ranges are scanned.
- **Adaptive Slow-Range Handling**: Optionally detects slow connections against the running average and retries or splits ranges across available connections.
- **Retry and Timeout Control**: Reissues overview requests, cancels losing redundant attempts after a successful request, and applies configurable request deadlines.
- **Connection and Server Capability Handling**: Prefer `HDR` and `OVER`; automatically fall back to `XHDR` and `XOVER` when the server advertises those alternatives.
- **Progress Callbacks**: Coalesces callback notifications so scanning methods can report iteration progress without blocking the scan.
- **Live Scan Metrics**: Exposes overview lines and bytes read, plus the estimated remaining article count and connection-speed diagnostics.
- **Context Cancellation**: Cancels start lookups and message scans when the supplied context is cancelled or a complete NZB is found.
- **Buffered Debug Logs**: Reports retry attempts, deadlines, range boundaries, slow connections, and scanner outcomes through a non-blocking `Log` channel.

Scanner debug logs include retry attempts, timeouts, scan boundaries, and outcomes. Average-speed logs also report the number of slow scans restarted and their average measured interval speeds in lines/s and Mbit/s. Read the `Log` channel while scanning; messages are dropped if its buffer is full.

## Installation

```bash
go get github.com/Tensai75/nntpFastDirectSearch
```

## Dependencies

This library requires:

- `github.com/Tensai75/nntpPool` - NNTP connection pooling
- `github.com/Tensai75/nntp` - NNTP protocol implementation
- `github.com/Tensai75/nzbparser` - NZB file parsing and generation
- `github.com/Tensai75/subjectparser` - Subject line parsing for NZB metadata

The server must advertise HDR or XHDR and OVER or XOVER in its capabilities. When both commands are available, HDR and OVER are preferred.

## Usage

### Basic Setup

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/Tensai75/nntpFastDirectSearch"
	"github.com/Tensai75/nntpPool"
)

func main() {
	// Create a connection pool
	pool := nntpPool.NewPool("news.server.com:119", 10, time.Minute)

	// Create a DirectSearch instance
	ds, err := nntpFastDirectSearch.New(pool, context.Background())
	if err != nil {
		log.Fatal(err)
	}

	// Optionally configure scanning behavior
	config := nntpFastDirectSearch.DirectSearchConfig{
		Connections:                20,
		OverviewTimeout:            5,
		OverviewRetries:            3,
		StartMessageScannerStep:    1000,
		StartMessageDateTolerance:  30 * time.Minute,
		MessageScannerStep:         20000,
		MaxForwardScanTime:         24 * time.Hour,
		MaxBackwardScanTime:        24 * time.Hour,
		SpeedMeasurementLines:      1000,
		SlowConnectionThreshold:    0.75,
		NzbCompletionCheckInterval: 250 * time.Millisecond,
		LinesChannelSize:           1000,
	}
	if err := ds.SetConfig(config); err != nil {
		log.Fatal(err)
	}

	// Select a newsgroup
	if err := ds.SwitchToGroup("alt.binaries.example"); err != nil {
		log.Fatal(err)
	}

	// Read debug logs (optional)
	go func() {
		for msg := range ds.Log {
			log.Println("[DEBUG]", msg)
		}
	}()

	// Use the scanners...
}
```

### Finding the Message Nearest a Start Date

Use `StartMessageScanner` to find the article whose `Date` header is nearest to a target date. It uses `HDR` or `XHDR`, depending on the server capability, and returns a `StartMessageScannerResult` only when the article is within the configured `StartMessageDateTolerance` of the target.

```go
startDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

iteration := 0
progressFunc := func() {
	iteration++
	log.Printf("Search iteration: %d\n", iteration)
}

startResult, err := ds.StartMessageScanner(startDate, progressFunc)
if err != nil {
	log.Fatal(err)
}

log.Printf("Nearest message number: %d\n", startResult.MessageID)
```

### Scanning Messages for Content

Use `MessageScanner` to search outward from a known article number and return the first complete NZB file matching a subject. If both scan boundaries are reached first, it returns the partial match with the most segments, or `ErrNoCompleteNzbFound` if there is no match:

```go
progressFunc := func() {
	linesRead := ds.GetLinesRead()
	bytesRead := ds.GetBytesRead()
	log.Printf("Scanned: %d messages, %d subject bytes\n", linesRead, bytesRead)
}

nzb, err := ds.MessageScanner("release name", startResult, progressFunc)
if err != nil {
	log.Fatal(err)
}

log.Printf("Found NZB with %d files and %d segments\n", nzb.TotalFiles, nzb.TotalSegments)
```

## Configuration

The `DirectSearchConfig` struct controls scanning behavior:

```go
type DirectSearchConfig struct {
	Connections                uint          // Concurrent connections (must be > 0)
	OverviewTimeout            uint          // Overview request timeout in seconds (must be > 0)
	OverviewRetries            uint          // Number of retries (must be > 0)
	StartMessageScannerStep    uint          // Article window size for start-date lookup (must be > 0)
	StartMessageDateTolerance  time.Duration // Maximum distance from the target date (must be > 0)
	MessageScannerStep         uint          // Article range size for outward message scans (must be > 0)
	MaxForwardScanTime         time.Duration // Maximum newer-message date range (must be > 0)
	MaxBackwardScanTime        time.Duration // Maximum older-message date range (must be > 0)
	DisableSlowScanRestart     bool          // Disable speed-triggered restarts (default: false)
	SpeedMeasurementLines      uint          // Lines per connection-speed measurement (default: 1000)
	SlowConnectionThreshold    float64       // Fraction of average speed that triggers a restart (default: 0.75)
	NzbCompletionCheckInterval time.Duration // Interval between complete-NZB checks (default: 250ms)
	LinesChannelSize           uint          // Overview lines channel buffer size (default: 1000)
}
```

The core connection, retry, scan-step, tolerance, and time-bound fields must be greater than zero. The adaptive tuning fields default when set to zero: `SpeedMeasurementLines` to 1,000, `SlowConnectionThreshold` to `0.75`, `NzbCompletionCheckInterval` to 250 ms, and `LinesChannelSize` to 1,000. `SetConfig()` returns validation errors for invalid core fields and an invalid slow-connection threshold or NZB completion interval.

Set `DisableSlowScanRestart` to `true` to continue slow scans without restarting them. Timeout retries remain enabled.

## Error Handling

Common error scenarios:

- `ErrNoGroupSelected` - A scan was attempted without selecting a group first
- `ErrGroupHasNoArticles` - The selected group contains no usable articles
- `ErrInvalidStartMessage` - The starting message number is outside the selected group
- `ErrNoMessageFoundNearStartDate` - No message was found within the configured tolerance of the target date
- `ErrNoCompleteNzbFound` - No matching NZB file was found within the configured scan times
- `ErrMessageScannerAlreadyRunning` - A message scan is already running
- `ErrStartMessageScannerAlreadyRunning` - A start-message scan is already running
