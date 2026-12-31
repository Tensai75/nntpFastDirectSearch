package nntpFastDirectSearch

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tensai75/nntpPool"
)

// DirectSearch manages NNTP group selection, start-message lookup, and message scanning
// using a shared connection pool and cancellable context.
//
// It holds runtime state for the current group and exposes helpers for progress
// reporting and metrics (lines and bytes read).
type DirectSearch struct {
	Log                              chan string   // Buffered channel for logging debug messages from internal operations.
	MaxStartMessageScannerIterations uint          // Calculated maximum iterations for the start-message scanner based on group size and step.
	EstimatedMaxMessagesToScan       atomic.Uint64 // Estimated maximum number of messages to scan. Updated dynamically as scanning progresses.
	ctx                              context.Context
	ctxCancel                        context.CancelFunc
	pool                             nntpPool.ConnectionPool
	config                           DirectSearchConfig
	group                            string
	groupFirstArticle                uint
	groupLastArticle                 uint
	startMessageScanner              *startMessageScanner
	messageScanner                   *messageScanner
	messageScannerMu                 sync.RWMutex
	startMessageScannerRunning       atomic.Bool
	messageScannerRunning            atomic.Bool
	hdrCommand                       string
	overviewCommand                  string
	maxForwardScanTime               time.Duration
	maxBackwardScanTime              time.Duration
}

// DirectSearchConfig holds tunable settings for scanning behavior and retry
// strategies used by DirectSearch.
type DirectSearchConfig struct {
	Connections                uint          // Number of concurrent connections to use for scanning.
	OverviewTimeout            uint          // Timeout in seconds for overview requests.
	OverviewRetries            uint          // Number of retries for overview requests.
	StartMessageScannerStep    uint          // Article window size used while searching for the nearest message.
	StartMessageDateTolerance  time.Duration // Maximum distance from the target date for a matching message.
	MessageScannerStep         uint          // Article window size used while scanning for messages.
	MaxForwardScanTime         time.Duration // Maximum duration to scan forward for messages.
	MaxBackwardScanTime        time.Duration // Maximum duration to scan backward for messages.
	DisableSlowScanRestart     bool          // Disable restarts of scans on slow connections.
	SpeedMeasurementLines      uint          // Lines per in-run connection speed measurement.
	SlowConnectionThreshold    float64       // Fraction of average speed below which a run restarts.
	NzbCompletionCheckInterval time.Duration // Interval for checking whether a complete NZB was found.
	LinesChannelSize           uint          // Buffer size for overview lines waiting to be parsed.
}

var (
	// ErrPoolIsNil is returned when a nil connection pool is provided to New.
	ErrPoolIsNil = fmt.Errorf("nntpPool cannot be nil")
	// ErrServerDoesNotSupportHDR indicates the server does not support HDR or XHDR commands.
	ErrServerDoesNotSupportHDR = fmt.Errorf("server does not support HDR or XHDR")
	// ErrServerDoesNotSupportOverview indicates the server does not support OVER or XOVER commands.
	ErrServerDoesNotSupportOverview = fmt.Errorf("server does not support OVER or XOVER")
	// ErrGroupHasNoArticles indicates the selected group has no usable article range.
	ErrGroupHasNoArticles = fmt.Errorf("selected group has no articles")
	// ErrNoGroupSelected indicates a scan was attempted without selecting a group.
	ErrNoGroupSelected = fmt.Errorf("no group selected")
	// ErrMessageScannerAlreadyRunning indicates a scan is already running on this DirectSearch instance.
	ErrMessageScannerAlreadyRunning = fmt.Errorf("message scanner already running")
	// ErrStartMessageScannerAlreadyRunning indicates a start-message scan is already running on this DirectSearch instance.
	ErrStartMessageScannerAlreadyRunning = fmt.Errorf("start-message scanner already running")
	// ErrConnectionsMustBeGreaterThanZero indicates an invalid connection count in config.
	ErrConnectionsMustBeGreaterThanZero = fmt.Errorf("connections must be greater than zero")
	// ErrStepMustBeGreaterThanZero indicates an invalid step size in config.
	ErrMessageScannerStepMustBeGreaterThanZero = fmt.Errorf("step must be greater than zero")
	// ErrOverviewTimeoutMustBeGreaterThanZero indicates an invalid overview timeout in config.
	ErrOverviewTimeoutMustBeGreaterThanZero = fmt.Errorf("overview timeout must be greater than zero")
	// ErrOverviewRetriesMustBeGreaterThanZero indicates an invalid overview retry count in config.
	ErrOverviewRetriesMustBeGreaterThanZero = fmt.Errorf("overview retries must be greater than zero")
	// ErrStartMessageScannerStepMustBeGreaterThanZero indicates an invalid start-message scanner step size in config.
	ErrStartMessageScannerStepMustBeGreaterThanZero = fmt.Errorf("start-message scanner step must be greater than zero")
	// ErrStartMessageDateToleranceMustBeGreaterThanZero indicates an invalid start-message date tolerance in config.
	ErrStartMessageDateToleranceMustBeGreaterThanZero = fmt.Errorf("start-message date tolerance must be greater than zero")
	// ErrMaxForwardScanTimeMustBeGreaterThanZero indicates an invalid forward scan time in config.
	ErrMaxForwardScanTimeMustBeGreaterThanZero = fmt.Errorf("maximum forward scan time must be greater than zero")
	// ErrMaxBackwardScanTimeMustBeGreaterThanZero indicates an invalid backward scan time in config.
	ErrMaxBackwardScanTimeMustBeGreaterThanZero = fmt.Errorf("maximum backward scan time must be greater than zero")
	// ErrSlowConnectionThresholdInvalid indicates that the slow connection threshold is outside the inclusive range (0, 1].
	ErrSlowConnectionThresholdInvalid = fmt.Errorf("slow connection threshold must be greater than zero and at most 1")
	// ErrNzbCompletionCheckIntervalInvalid indicates that the NZB completion check interval is not positive.
	ErrNzbCompletionCheckIntervalInvalid = fmt.Errorf("NZB completion check interval must be greater than zero")
)

// New creates a DirectSearch instance using the provided connection pool and
// context. If ctx is nil, context.Background is used.
// The pool is validated by acquiring and returning a test connection.
// It returns an error if the pool is nil or if there is an issue acquiring a connection.
func New(pool nntpPool.ConnectionPool, ctx context.Context) (*DirectSearch, error) {
	if pool == nil {
		return nil, ErrPoolIsNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := pool.Get(ctx)
	if err != nil {
		return nil, err
	}
	defer pool.Put(conn)
	capabilities, err := conn.Capabilities()
	if err != nil {
		conn.Close()
		return nil, err
	}
	hdrCommand := ""
	if hasCapability(capabilities, "HDR") {
		hdrCommand = "HDR"
	} else if hasCapability(capabilities, "XHDR") {
		hdrCommand = "XHDR"
	} else {
		return nil, ErrServerDoesNotSupportHDR
	}
	overviewCommand := ""
	if hasCapability(capabilities, "OVER") {
		overviewCommand = "OVER"
	} else if hasCapability(capabilities, "XOVER") {
		overviewCommand = "XOVER"
	} else {
		return nil, ErrServerDoesNotSupportOverview
	}
	directsearchCtx, directsearchCtxCancel := context.WithCancel(ctx)
	ds := &DirectSearch{
		Log:       make(chan string, 100),
		pool:      pool,
		ctx:       directsearchCtx,
		ctxCancel: directsearchCtxCancel,
		config: DirectSearchConfig{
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
			NzbCompletionCheckInterval: DefaultNzbCompletionCheckInterval,
			LinesChannelSize:           DefaultLinesChannelSize,
		},
		hdrCommand:                 hdrCommand,
		overviewCommand:            overviewCommand,
		maxForwardScanTime:         24 * time.Hour,
		maxBackwardScanTime:        24 * time.Hour,
		EstimatedMaxMessagesToScan: atomic.Uint64{},
	}
	ds.EstimatedMaxMessagesToScan.Store(10000000)
	return ds, nil
}

func hasCapability(capabilities []string, name string) bool {
	return slices.ContainsFunc(capabilities, func(capability string) bool {
		fields := strings.Fields(capability)
		return len(fields) > 0 && fields[0] == name
	})
}

// SetConfig validates and applies the DirectSearchConfig.
// It returns an error when a required count is zero or a required duration is non-positive.
func (ds *DirectSearch) SetConfig(config DirectSearchConfig) error {
	if config.SpeedMeasurementLines == 0 {
		config.SpeedMeasurementLines = 1000
	}
	if config.SlowConnectionThreshold == 0 {
		config.SlowConnectionThreshold = 0.75
	}
	if config.NzbCompletionCheckInterval == 0 {
		config.NzbCompletionCheckInterval = DefaultNzbCompletionCheckInterval
	}
	if config.LinesChannelSize == 0 {
		config.LinesChannelSize = DefaultLinesChannelSize
	}
	if config.Connections == 0 {
		return ErrConnectionsMustBeGreaterThanZero
	}
	if config.OverviewTimeout == 0 {
		return ErrOverviewTimeoutMustBeGreaterThanZero
	}
	if config.OverviewRetries == 0 {
		return ErrOverviewRetriesMustBeGreaterThanZero
	}
	if config.StartMessageScannerStep == 0 {
		return ErrStartMessageScannerStepMustBeGreaterThanZero
	}
	if config.StartMessageDateTolerance <= 0 {
		return ErrStartMessageDateToleranceMustBeGreaterThanZero
	}
	if config.MessageScannerStep == 0 {
		return ErrMessageScannerStepMustBeGreaterThanZero
	}
	if config.MaxForwardScanTime <= 0 {
		return ErrMaxForwardScanTimeMustBeGreaterThanZero
	}
	if config.MaxBackwardScanTime <= 0 {
		return ErrMaxBackwardScanTimeMustBeGreaterThanZero
	}
	if config.SlowConnectionThreshold <= 0 || config.SlowConnectionThreshold > 1 {
		return ErrSlowConnectionThresholdInvalid
	}
	if config.NzbCompletionCheckInterval <= 0 {
		return ErrNzbCompletionCheckIntervalInvalid
	}
	ds.config = config
	ds.maxForwardScanTime = config.MaxForwardScanTime
	ds.maxBackwardScanTime = config.MaxBackwardScanTime
	return nil
}

// GetConfig returns the current DirectSearchConfig.
func (ds *DirectSearch) GetConfig() DirectSearchConfig {
	return ds.config
}

// SwitchToGroup selects a new NNTP group and caches its first and last article
// numbers for subsequent scans. It also calculates the maximum iterations
// for the start-message scanner based on the group size and configured step.
// It returns an error if the group has no articles or if there is an issue
// retrieving group information from the server.
func (ds *DirectSearch) SwitchToGroup(group string) error {
	conn, err := ds.pool.Get(ds.ctx)
	if err != nil {
		return err
	}
	defer ds.pool.Put(conn)

	_, first, last, err := conn.Group(group)
	if err != nil {
		return err
	}

	if first >= last {
		return ErrGroupHasNoArticles
	}

	ds.group = group
	ds.groupFirstArticle = uint(first)
	ds.groupLastArticle = uint(last)
	ds.MaxStartMessageScannerIterations = ds.calcMaxStartMessageScannerIterations()

	return nil
}

// GetLinesRead returns the number of overview lines read by the active message scanner.
func (ds *DirectSearch) GetLinesRead() uint64 {
	ds.messageScannerMu.RLock()
	scanner := ds.messageScanner
	ds.messageScannerMu.RUnlock()
	if scanner == nil {
		return 0
	}
	return scanner.messagesRead.Load()
}

// GetBytesRead returns the number of overview-line bytes read by the active message scanner.
func (ds *DirectSearch) GetBytesRead() uint64 {
	ds.messageScannerMu.RLock()
	scanner := ds.messageScanner
	ds.messageScannerMu.RUnlock()
	if scanner == nil {
		return 0
	}
	return scanner.bytesRead.Load()
}
