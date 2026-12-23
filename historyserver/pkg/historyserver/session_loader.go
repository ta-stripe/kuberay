package historyserver

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"
	"weak"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver"
	"github.com/ray-project/kuberay/historyserver/pkg/telemetry"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

const (
	// DefaultSessionProcessTimeout caps how long cold-load for a single session can run.
	DefaultSessionProcessTimeout = 2 * time.Minute
	// DefaultSessionCacheSize is the LRU capacity for dead-session snapshots.
	DefaultSessionCacheSize = 100
	// DefaultSessionCacheTTL is how long a dead-session snapshot stays cached after last access.
	// 0 disables expiry.
	DefaultSessionCacheTTL time.Duration = 0
	// DefaultSessionCacheMaxMemory bounds the memory held by cached dead-session
	// snapshots, as a Kubernetes quantity. "0" disables the bound.
	//
	// The budget counts compressed bytes. Pending and oversized decoded-only
	// snapshots, and the background encoder's buffers, remain outside it.
	DefaultSessionCacheMaxMemory = "2Gi"

	// livenessCheckInterval throttles how often Revalidate asks Kubernetes
	// whether the RayCluster behind a running-built snapshot is gone.
	livenessCheckInterval = 30 * time.Second
	// livenessCheckTimeout bounds Revalidate's Kubernetes GET. It stays below
	// livenessCheckInterval so two checks never overlap.
	livenessCheckTimeout = 10 * time.Second
)

// ParseSessionCacheMaxMemory converts a Kubernetes quantity into a
// byte count.
func ParseSessionCacheMaxMemory(s string) (int, error) {
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return 0, fmt.Errorf("%q is not a valid resource quantity: %w", s, err)
	}
	if q.Sign() < 0 {
		return 0, fmt.Errorf("%q cannot be negative", s)
	}
	if q.CmpInt64(math.MaxInt) > 0 {
		return 0, fmt.Errorf("%q exceeds the maximum of %d bytes", s, math.MaxInt)
	}
	return int(q.Value()), nil
}

// processor is an interface to enable mocking SessionProcessor in tests.
type processor interface {
	ProcessSession(ctx context.Context, info utils.ClusterInfo) (SessionStatus, *eventserver.SessionSnapshot, error)
	IsDead(ctx context.Context, info utils.ClusterInfo) (bool, error)
}

// cacheEntry normally retains compressed JSON and a weak decoded reference.
// Decoded-only entries hold a strong reference outside the compressed-byte budget.
type cacheEntry struct {
	encodedSize int // guarded by mu; known even when oversized bytes are discarded
	encoded     []byte
	resident    *eventserver.SessionSnapshot // strong reference while compressed bytes are unavailable
	bytes       int                          // guarded by SessionLoader.mu
	mu          sync.Mutex                   // one decode at a time per entry
	decoded     weak.Pointer[eventserver.SessionSnapshot]
	previous    <-chan struct{} // preceding background job for this session
	done        chan struct{}

	// info is kept so Revalidate can reload the session in the background.
	info utils.ClusterInfo
	// livenessMu guards needsRevalidation, lastLivenessCheck and seenDead.
	livenessMu sync.Mutex
	// needsRevalidation marks a snapshot taken while the RayCluster CR still existed,
	// so the collector may upload more data. Revalidate reloads it once the cluster
	// is gone and then clears it via markFinal, which ends revalidation.
	needsRevalidation bool
	// lastLivenessCheck throttles Revalidate's Kubernetes GET.
	lastLivenessCheck time.Time
	// seenDead is set after one NotFound; a second consecutive one triggers the reload.
	seenDead bool
}

// SessionLoader caches dead-session snapshots in a size-bounded LRU with optional
// TTL expiry and triggers session processing on cache miss. Concurrent callers
// for the same session are coalesced via singleflight.
type SessionLoader struct {
	snapshots *snapshotStore
	processor processor
	cache     *expirable.LRU[string, *cacheEntry]
	maxBytes  int
	// mu guards the byte-budget read-modify-write and every Remove, so a
	// concurrent renewTTL cannot resurrect a removed entry.
	mu             sync.Mutex
	stopping       bool
	sf             singleflight.Group
	serverCtx      context.Context
	processTimeout time.Duration
	// encoding bounds background encoding and persistence without blocking loads.
	encoding chan struct{}
	pending  map[string]chan struct{} // latest background completion per session, guarded by mu
	encode   func(context.Context, *eventserver.SessionSnapshot) ([]byte, error)
	// wg tracks background encoding, persistence, and revalidation.
	wg sync.WaitGroup
}

// NewSessionLoader wires a SessionLoader.
func NewSessionLoader(serverCtx context.Context, p processor, processTimeout time.Duration, cacheSize, cacheMaxBytes int, cacheTTL time.Duration) *SessionLoader {
	return &SessionLoader{
		processor:      p,
		encoding:       make(chan struct{}, 1),
		pending:        make(map[string]chan struct{}),
		encode:         eventserver.EncodeSnapshotContext,
		cache:          expirable.NewLRU[string, *cacheEntry](cacheSize, func(_ string, _ *cacheEntry) { telemetry.Evictions.Inc() }, cacheTTL),
		maxBytes:       cacheMaxBytes,
		serverCtx:      serverCtx,
		processTimeout: processTimeout,
	}
}

// GetSnapshot returns the decoded snapshot. It is shared by concurrent callers
// and must be treated as read-only.
func (s *SessionLoader) GetSnapshot(clusterSessionKey string) (*eventserver.SessionSnapshot, bool) {
	entry, ok := s.cache.Get(clusterSessionKey)
	if !ok {
		return nil, false
	}
	s.renewTTL(clusterSessionKey)

	entry.mu.Lock()
	if entry.resident != nil {
		snap := entry.resident
		entry.mu.Unlock()
		return snap, true
	}
	if snap := entry.decoded.Value(); snap != nil {
		entry.mu.Unlock()
		return snap, true
	}
	snap, err := eventserver.DecodeSnapshot(entry.encoded)
	if err != nil {
		// A corrupt entry should be impossible since we encoded it ourselves.
		// If it ever happens, report a miss so it can be re-processed.
		entry.mu.Unlock()
		logrus.Errorf("Dropping corrupt cache entry for session %q: %v", clusterSessionKey, err)
		s.mu.Lock()
		if current, ok := s.cache.Peek(clusterSessionKey); ok && current == entry {
			s.cache.Remove(clusterSessionKey)
		}
		s.mu.Unlock()
		return nil, false
	}
	// freed by GC once no request holds snap, the next caller decodes again
	entry.decoded = weak.Make(snap)
	entry.mu.Unlock()
	return snap, true
}

// renewTTL extends ExpiresAt for a cache hit.
//
// Must not re-insert after a concurrent byte eviction.
func (s *SessionLoader) renewTTL(clusterSessionKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.cache.Peek(clusterSessionKey); ok {
		s.cache.Add(clusterSessionKey, v)
	}
}

// LoadSession blocks until a dead session is processed and cached or an
// unrecoverable error is observed. Concurrent LoadSession and Reload calls for
// the same session share one load.
func (s *SessionLoader) LoadSession(ctx context.Context, info utils.ClusterInfo) (live bool, err error) {
	return s.load(ctx, info, false)
}

// Reload is LoadSession that ignores any cached snapshot. The old snapshot keeps
// serving until the new one replaces it, so readers never see a miss. Concurrent
// LoadSession and Reload calls for the same session share one load, so calling
// Reload while another load is in flight never processes the session twice.
func (s *SessionLoader) Reload(ctx context.Context, info utils.ClusterInfo) (live bool, err error) {
	return s.load(ctx, info, true)
}

// Revalidate refreshes a snapshot built while its RayCluster was running once
// the cluster is gone, so users see the collector's final upload. It is called
// on every dashboard request: the Kubernetes check and the reload both run in
// the background, and the check happens at most once per livenessCheckInterval
// per entry.
func (s *SessionLoader) Revalidate(clusterSessionKey string) {
	// Peek: a liveness check must not count as a use for LRU ordering.
	entry, ok := s.cache.Peek(clusterSessionKey)
	if !ok {
		return
	}

	entry.livenessMu.Lock()
	due := entry.needsRevalidation && time.Since(entry.lastLivenessCheck) >= livenessCheckInterval
	if due {
		entry.lastLivenessCheck = time.Now()
	}
	entry.livenessMu.Unlock()
	if !due {
		return
	}

	if !s.beginTask() {
		return
	}
	go func() {
		defer s.wg.Done()
		checkCtx, cancel := context.WithTimeout(s.serverCtx, livenessCheckTimeout)
		dead, err := s.processor.IsDead(checkCtx, entry.info)
		cancel()
		if err != nil {
			// Keep seenDead value so a transient failure does not restart the grace period.
			logrus.Warnf("Failed to check cluster state for session %q: %v", clusterSessionKey, err)
			return
		}

		// Reload only on the second consecutive NotFound.
		// By default, Kubernetes sends SIGKILL 30 seconds after a pod receives SIGTERM
		// (terminationGracePeriodSeconds). Waiting another livenessCheckInterval (30s)
		// lets the collector finish uploading to the object store (or be killed) before
		// we reload, so we are unlikely to load partial data.
		entry.livenessMu.Lock()
		secondSighting := dead && entry.seenDead
		entry.seenDead = dead
		entry.livenessMu.Unlock()
		if !secondSighting {
			return
		}

		// Reload is singleflight, so concurrent calls join a single in-flight call.
		// On failure the stale entry keeps seenDead set, so the next interval retries.
		if _, err := s.Reload(s.serverCtx, entry.info); err != nil {
			logrus.Warnf("Background reload of session %q failed, keeping stale snapshot: %v", clusterSessionKey, err)
			return
		}
		s.markFinal(clusterSessionKey)
		logrus.Infof("Reloaded session %q after its RayCluster was deleted", clusterSessionKey)
	}()
}

// markFinal ends revalidation for the entry. Revalidate calls it after reloading
// on the second NotFound sighting, when the collector can no longer be uploading.
func (s *SessionLoader) markFinal(clusterSessionKey string) {
	entry, ok := s.cache.Peek(clusterSessionKey)
	if !ok {
		return
	}
	entry.livenessMu.Lock()
	entry.needsRevalidation = false
	entry.livenessMu.Unlock()
}

// Wait blocks until background reloads and snapshot writes finish. Call at shutdown after
// canceling serverCtx.
func (s *SessionLoader) Wait() {
	// Close admission under the same lock used by beginTask.
	s.mu.Lock()
	if s.serverCtx.Err() != nil {
		s.stopping = true
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// beginTask pairs task admission with shutdown's Wait barrier.
func (s *SessionLoader) beginTask() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.serverCtx.Err() != nil {
		return false
	}
	s.wg.Add(1)
	return true
}

func (s *SessionLoader) load(ctx context.Context, info utils.ClusterInfo, force bool) (live bool, err error) {
	// Fast pre-flight: skip singleflight entirely if ctx is already dead.
	if err := ctx.Err(); err != nil {
		return false, err
	}

	clusterSessionKey := utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
	if !force {
		if entry, ok := s.cache.Get(clusterSessionKey); ok {
			telemetry.Hits.Inc()
			measurement := telemetry.New()
			entry.mu.Lock()
			measurement.SnapshotSize(entry.encodedSize)
			entry.mu.Unlock()
			measurement.Finish(clusterSessionKey, "success", true)
			return false, nil
		}
	}

	telemetry.Misses.Inc()

	// TODO(jiangjiawei1103): No graceful drain on shutdown. When the pod receives
	// SIGTERM, serverCtx is canceled immediately, causing any in-flight cold-load
	// requests to return ctx.Err() and clients to receive HTTP 500.
	ch := s.sf.DoChan(clusterSessionKey, func() (any, error) {
		if !s.beginTask() {
			return nil, s.serverCtx.Err()
		}
		defer s.wg.Done()
		loadCtx, cancel := context.WithTimeout(s.serverCtx, s.processTimeout)
		defer cancel()
		return s.doLoadSession(loadCtx, info, clusterSessionKey, force)
	})

	select {
	case <-ctx.Done():
		// Release the caller; the singleflight winner keeps running and its
		// result will be cached for the next caller for this session.
		//
		// Do NOT sf.Forget(clusterSessionKey) here: a racing new call would kick off a second
		// processor execution in parallel with the still-running one.
		return false, ctx.Err()
	case result := <-ch:
		if result.Err != nil {
			return false, result.Err
		}
		live, _ := result.Val.(bool)
		return live, nil
	}
}

// doLoadSession is the singleflight body invoked by load.
// live is true when the cluster is still alive.
func (s *SessionLoader) doLoadSession(ctx context.Context, info utils.ClusterInfo, clusterSessionKey string, force bool) (live bool, err error) {
	measurement := telemetry.New()
	loadDone := make(chan struct{})
	asyncSummary := false
	ctx = telemetry.WithLoad(ctx, measurement)
	hit := false
	telemetry.InFlight.Inc()
	defer func() {
		telemetry.InFlight.Dec()
		measurement.Complete()
		close(loadDone)
		if asyncSummary {
			return
		}
		outcome := "success"
		if err != nil {
			outcome = "failure"
		}
		measurement.Finish(clusterSessionKey, outcome, hit)
	}()

	if !force {
		if entry, ok := s.cache.Get(clusterSessionKey); ok {
			entry.mu.Lock()
			measurement.SnapshotSize(entry.encodedSize)
			entry.mu.Unlock()
			hit = true
			return false, nil
		}
	}

	fingerprint, restored := s.restoreSnapshot(ctx, info, clusterSessionKey, measurement, force)
	if restored {
		hit = true
		return false, nil
	}

	status, snap, err := s.processor.ProcessSession(ctx, info)
	if err != nil {
		return false, err
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}

	switch status {
	case SessionStatusProcessed, SessionStatusProcessedRunning:
		if snap == nil {
			return false, fmt.Errorf("unexpected nil snapshot for session status %v", status)
		}
		// A snapshot of a running cluster may still grow, so mark it for Revalidate on
		// later requests. A forced reload also keeps the old entry's flag: the CR may
		// be gone while the collector is still uploading, and only Revalidate knows
		// when enough time has passed to call the snapshot final.
		needsRevalidation := status == SessionStatusProcessedRunning
		seenDead := false
		if old, ok := s.cache.Peek(clusterSessionKey); ok && force {
			old.livenessMu.Lock()
			needsRevalidation = needsRevalidation || old.needsRevalidation
			old.livenessMu.Unlock()
			// ProcessSession just saw the CR gone, so this counts as the first
			// sighting and Revalidate reloads after one more interval instead of two.
			seenDead = needsRevalidation && status == SessionStatusProcessed
		}
		entry := s.storeEncodedSnapshot(clusterSessionKey, snap, nil, info, needsRevalidation, seenDead, measurement)
		asyncSummary = true
		s.wg.Go(func() {
			s.encodeSnapshot(clusterSessionKey, fingerprint, entry, snap, measurement, loadDone)
		})
		return false, nil

	case SessionStatusLive:
		return true, nil

	default:
		// The zero-value guard prevents an uninitialized status from being silently
		// treated as Live or Processed.
		return false, fmt.Errorf("unexpected session status %v", status)
	}
}

func (s *SessionLoader) storeEncodedSnapshot(clusterSessionKey string, snap *eventserver.SessionSnapshot, encoded []byte, info utils.ClusterInfo, needsRevalidation, seenDead bool, measurement *telemetry.Load) *cacheEntry {
	storeStart := time.Now()
	defer measurement.Phase("cache_store", storeStart)
	entry := &cacheEntry{
		encoded:           encoded,
		encodedSize:       len(encoded),
		bytes:             len(encoded),
		decoded:           weak.Make(snap),
		info:              info,
		needsRevalidation: needsRevalidation,
		seenDead:          seenDead,
		// ProcessSession just checked liveness, so the first Revalidate waits a full interval.
		lastLivenessCheck: time.Now(),
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if encoded == nil || (s.maxBytes > 0 && len(encoded) > s.maxBytes) {
		entry.encoded = nil
		entry.resident = snap
		entry.bytes = 0
	}
	if encoded == nil {
		entry.previous = s.pending[clusterSessionKey]
		entry.done = make(chan struct{})
		s.pending[clusterSessionKey] = entry.done
	}
	if s.makeRoom(entry.bytes, clusterSessionKey) {
		s.cache.Add(clusterSessionKey, entry)
	}
	return entry
}

// makeRoom runs under mu before publishing bytes, so the cache never exceeds its budget.
func (s *SessionLoader) makeRoom(bytes int, keepKey string) bool {
	if s.maxBytes <= 0 {
		return true
	}
	if bytes > s.maxBytes {
		return false
	}
	used := s.totalBytesLocked()
	if current, ok := s.cache.Peek(keepKey); ok {
		used -= current.bytes
	}
	for _, key := range s.cache.Keys() {
		if used <= s.maxBytes-bytes {
			return true
		}
		if entry, ok := s.cache.Peek(key); ok && key != keepKey && entry.bytes > 0 {
			s.cache.Remove(key)
			used -= entry.bytes
		}
	}
	return used <= s.maxBytes-bytes
}

// totalBytes counts only compressed bytes retained in the cache.
func (s *SessionLoader) totalBytes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalBytesLocked()
}

// totalBytesLocked requires mu.
func (s *SessionLoader) totalBytesLocked() int {
	total := 0
	for _, entry := range s.cache.Values() {
		total += entry.bytes
	}
	return total
}
