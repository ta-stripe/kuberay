package historyserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver"
	"github.com/ray-project/kuberay/historyserver/pkg/telemetry"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

// Increment when snapshot fields or their interpretation change incompatibly.
const snapshotSchemaVersion = 1

var (
	errSnapshotIneligible = errors.New("snapshot ineligible for a live cluster")
	errSnapshotInvalid    = errors.New("snapshot identity, schema, or source fingerprint mismatch")
)

type sourceFingerprinter interface {
	SourceFingerprint(context.Context, utils.ClusterInfo) (string, error)
}

type snapshotHeader struct {
	Version           int    `json:"version"`
	Identity          string `json:"identity"`
	Fingerprint       string `json:"fingerprint"`
	NeedsRevalidation bool   `json:"needsRevalidation"`
	SeenDead          bool   `json:"seenDead"`
}

type snapshotStore struct {
	directory string
	slots     chan struct{}
}

// SetSnapshotDirectory enables optional local persistence. Configure it before
// serving requests. Put this directory on persistent storage to survive restarts.
func (s *SessionLoader) SetSnapshotDirectory(directory string) {
	s.snapshots = &snapshotStore{directory: directory, slots: make(chan struct{}, 1)}
}

func (s *snapshotStore) filename(identity, fingerprint string) string {
	key := sha256.Sum256(fmt.Appendf(nil, "%d\x00%s\x00%s", snapshotSchemaVersion, identity, fingerprint))
	return filepath.Join(s.directory, hex.EncodeToString(key[:])+".snapshot")
}

// read validates the header before the caller attempts decompression. A file is
// published only after an atomic rename, so readers never see an in-progress write.
func (s *snapshotStore) read(identity, fingerprint string) (snapshotHeader, []byte, error) {
	data, err := os.ReadFile(s.filename(identity, fingerprint))
	if err != nil {
		return snapshotHeader{}, nil, err
	}
	separator := bytes.IndexByte(data, '\n')
	if separator < 0 || separator > 64*1024 {
		return snapshotHeader{}, nil, fmt.Errorf("invalid snapshot header")
	}
	var header snapshotHeader
	if err := json.Unmarshal(data[:separator], &header); err != nil {
		return header, nil, err
	}
	if header.Version != snapshotSchemaVersion || header.Identity != identity || header.Fingerprint != fingerprint {
		return header, nil, errSnapshotInvalid
	}
	return header, data[separator+1:], nil
}

func (s *snapshotStore) write(ctx context.Context, header snapshotHeader, encoded []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(s.directory, 0o750); err != nil {
		return err
	}
	file, err := os.CreateTemp(s.directory, ".snapshot-*")
	if err != nil {
		return err
	}
	defer func() { _ = file.Close(); _ = os.Remove(file.Name()) }()
	if err := json.NewEncoder(file).Encode(header); err != nil {
		return err
	}
	// Chunk writes so shutdown cancellation is checked even for a large snapshot.
	for len(encoded) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := min(len(encoded), 1024*1024)
		if _, err := file.Write(encoded[:size]); err != nil {
			return err
		}
		encoded = encoded[size:]
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(file.Name(), s.filename(header.Identity, header.Fingerprint))
}

// restoreSnapshot falls back on every persistence failure; raw event processing
// remains authoritative. A forced reload fingerprints sources but skips reads.
func (s *SessionLoader) restoreSnapshot(ctx context.Context, info utils.ClusterInfo, key string, measurement *telemetry.Load, force bool) (string, bool) {
	if s.snapshots == nil {
		return "", false
	}
	source, ok := s.processor.(sourceFingerprinter)
	if !ok {
		measurement.SnapshotStore("read", "error")
		return "", false
	}
	fingerprint, err := source.SourceFingerprint(ctx, info)
	if errors.Is(err, errSnapshotIneligible) {
		measurement.SnapshotStore("read", "bypass")
		return "", false
	}
	if err != nil || fingerprint == "" {
		measurement.SnapshotStore("read", "error")
		logrus.WithError(err).WithField("session", key).Warn("Cannot fingerprint snapshot source; loading events")
		return "", false
	}
	if force {
		measurement.SnapshotStore("read", "bypass")
		return fingerprint, false
	}
	start := time.Now()
	defer measurement.Phase("snapshot_read", start)
	header, encoded, err := s.snapshots.read(key, fingerprint)
	if err != nil {
		result := "error"
		if errors.Is(err, os.ErrNotExist) {
			result = "miss"
		} else if errors.Is(err, errSnapshotInvalid) {
			result = "invalidated"
		}
		measurement.SnapshotStore("read", result)
		if result == "error" {
			logrus.WithError(err).WithField("session", key).Warn("Cannot read snapshot; loading events")
		}
		return fingerprint, false
	}
	snap, err := eventserver.DecodeSnapshotContext(ctx, encoded)
	if err != nil || snap.SessionKey != key {
		measurement.SnapshotStore("read", "error")
		logrus.WithError(err).WithField("session", key).Warn("Cannot decode snapshot; loading events")
		return fingerprint, false
	}
	s.storeEncodedSnapshot(key, snap, encoded, info, header.NeedsRevalidation, header.SeenDead, measurement)
	measurement.SnapshotSize(len(encoded))
	measurement.SnapshotStore("read", "hit")
	return fingerprint, true
}

// encodeSnapshot serializes background jobs per session before acquiring the encoder slot.
// Eviction can drop the cache entry, but cannot invalidate this immutable snapshot.
func (s *SessionLoader) encodeSnapshot(key, fingerprint string, entry *cacheEntry, snap *eventserver.SessionSnapshot, measurement *telemetry.Load, loadDone <-chan struct{}) {
	defer func() {
		<-loadDone
		measurement.Finish(key, "success", false)
		s.mu.Lock()
		close(entry.done)
		if s.pending[key] == entry.done {
			delete(s.pending, key)
		}
		s.mu.Unlock()
	}()
	// A queue timeout must not release successors ahead of an older write.
	ctx := s.serverCtx
	if entry.previous != nil {
		select {
		case <-entry.previous:
		case <-ctx.Done():
			recordEncodeFailure(key, ctx.Err())
			return
		}
	}
	select {
	case s.encoding <- struct{}{}:
		defer func() { <-s.encoding }()
	case <-ctx.Done():
		recordEncodeFailure(key, ctx.Err())
		return
	}
	ctx, cancel := context.WithTimeout(ctx, s.processTimeout)
	defer cancel()
	start := time.Now()
	encoded, err := s.encode(ctx, snap)
	measurement.Phase("snapshot_encode_background", start)
	if err != nil {
		recordEncodeFailure(key, err)
		return
	}
	telemetry.SnapshotEncodes.WithLabelValues("success").Inc()
	measurement.SnapshotSize(len(encoded))

	s.mu.Lock()
	if current, ok := s.cache.Peek(key); ok && current == entry && (s.maxBytes <= 0 || len(encoded) <= s.maxBytes) {
		s.makeRoom(len(encoded), key)
	}
	entry.mu.Lock()
	entry.encodedSize = len(encoded)
	if s.maxBytes <= 0 || len(encoded) <= s.maxBytes {
		entry.encoded = encoded
		entry.resident = nil
		entry.bytes = len(encoded)
	} else {
		// Keep serving decoded state; retaining oversized compressed bytes would
		// exceed the cache cap, while eviction could race the initial response.
		logrus.WithField("session", key).Warn("Snapshot exceeds compressed cache budget; retaining decoded state")
	}
	entry.mu.Unlock()
	s.mu.Unlock()

	if fingerprint == "" {
		return
	}
	select {
	case s.snapshots.slots <- struct{}{}:
		defer func() { <-s.snapshots.slots }()
	default:
		measurement.SnapshotStore("write", "busy")
		return
	}
	entry.livenessMu.Lock()
	header := snapshotHeader{Version: snapshotSchemaVersion, Identity: key, Fingerprint: fingerprint, NeedsRevalidation: entry.needsRevalidation, SeenDead: entry.seenDead}
	entry.livenessMu.Unlock()
	start = time.Now()
	err = s.snapshots.write(ctx, header, encoded)
	measurement.Phase("snapshot_write", start)
	result := "success"
	if err != nil {
		result = "error"
		logrus.WithError(err).WithField("session", key).Warn("Cannot persist snapshot")
	}
	measurement.SnapshotStore("write", result)
}

func recordEncodeFailure(key string, err error) {
	telemetry.SnapshotEncodes.WithLabelValues("error").Inc()
	logrus.WithError(err).WithField("session", key).Warn("Cannot encode snapshot; keeping decoded cache entry")
}
