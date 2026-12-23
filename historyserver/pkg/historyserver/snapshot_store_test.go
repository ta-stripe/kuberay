package historyserver

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver"
	"github.com/ray-project/kuberay/historyserver/pkg/telemetry"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

type snapshotProcessor struct {
	fakeProcessor
	fingerprint    string
	fingerprintErr error
}

func (p *snapshotProcessor) SourceFingerprint(context.Context, utils.ClusterInfo) (string, error) {
	return p.fingerprint, p.fingerprintErr
}

func newSnapshotProcessor(info utils.ClusterInfo) *snapshotProcessor {
	p := &snapshotProcessor{fingerprint: "source-v1"}
	p.fn = func(context.Context, utils.ClusterInfo) (SessionStatus, *eventserver.SessionSnapshot, error) {
		return SessionStatusProcessedRunning, richSnapshot(utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)), nil
	}
	return p
}

func snapshotTestLoader(p processor, directory string) *SessionLoader {
	loader := NewSessionLoader(context.Background(), p, time.Minute, 10, 0, 0)
	loader.SetSnapshotDirectory(directory)
	return loader
}

func TestPersistedSnapshotsAcrossRestart(t *testing.T) {
	tests := []struct {
		name      string
		mutate    func(*testing.T, *SessionLoader, *snapshotProcessor, string)
		wantLoads int32
		result    string
	}{
		{
			name: "valid hit", wantLoads: 0, result: "hit",
		},
		{
			name: "fingerprint mismatch", wantLoads: 1, result: "miss",
			mutate: func(_ *testing.T, _ *SessionLoader, p *snapshotProcessor, _ string) { p.fingerprint = "source-v2" },
		},
		{
			name: "corrupt body", wantLoads: 1, result: "error",
			mutate: func(t *testing.T, loader *SessionLoader, p *snapshotProcessor, key string) {
				name := loader.snapshots.filename(key, p.fingerprint)
				data, err := os.ReadFile(name)
				require.NoError(t, err)
				data[len(data)-1] ^= 0xff
				overwriteSnapshot(t, loader.snapshots, key, p.fingerprint, data)
			},
		},
		{
			name: "schema mismatch", wantLoads: 1, result: "invalidated",
			mutate: func(t *testing.T, loader *SessionLoader, p *snapshotProcessor, key string) {
				header, encoded, err := loader.snapshots.read(key, p.fingerprint)
				require.NoError(t, err)
				header.Version++
				data, err := json.Marshal(header)
				require.NoError(t, err)
				data = append(append(data, '\n'), encoded...)
				overwriteSnapshot(t, loader.snapshots, key, p.fingerprint, data)
			},
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			directory := t.TempDir()
			info := utils.ClusterInfo{Name: "example", Namespace: "default", SessionName: "session"}
			key := utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
			initial := newSnapshotProcessor(info)
			first := snapshotTestLoader(initial, directory)
			live, err := first.LoadSession(t.Context(), info)
			require.NoError(t, err)
			assert.False(t, live)
			first.Wait()
			require.Equal(t, int32(1), initial.callCount())
			secondProcessor := newSnapshotProcessor(info)
			if testCase.mutate != nil {
				testCase.mutate(t, first, secondProcessor, key)
			}
			before := testutil.ToFloat64(telemetry.SnapshotOperations.WithLabelValues("read", testCase.result))
			restarted := snapshotTestLoader(secondProcessor, directory)
			live, err = restarted.LoadSession(t.Context(), info)
			require.NoError(t, err)
			assert.False(t, live)
			restarted.Wait()
			assert.Equal(t, testCase.wantLoads, secondProcessor.callCount())
			snap, ok := restarted.GetSnapshot(key)
			require.True(t, ok)
			assert.Equal(t, richSnapshot(key), snap)
			entry, ok := restarted.cache.Peek(key)
			require.True(t, ok)
			assert.True(t, entry.needsRevalidation)
			assert.InDelta(t, before+1, testutil.ToFloat64(telemetry.SnapshotOperations.WithLabelValues("read", testCase.result)), 0)
		})
	}
}

func TestSnapshotWriteFailureKeepsMemoryCache(t *testing.T) {
	logger := logrus.StandardLogger()
	oldHooks := logger.ReplaceHooks(make(logrus.LevelHooks))
	t.Cleanup(func() { logger.ReplaceHooks(oldHooks) })
	hook := logrustest.NewGlobal()

	info := utils.ClusterInfo{Name: "example", Namespace: "default", SessionName: "session"}
	p := newSnapshotProcessor(info)
	// A regular file cannot serve as the configured snapshot directory.
	directory := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(directory, []byte("occupied"), 0o600))
	loader := snapshotTestLoader(p, directory)
	before := testutil.ToFloat64(telemetry.SnapshotOperations.WithLabelValues("write", "error"))
	_, err := loader.LoadSession(t.Context(), info)
	require.NoError(t, err)
	loader.Wait()
	_, ok := loader.GetSnapshot(utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName))
	assert.True(t, ok)
	assert.InDelta(t, before+1, testutil.ToFloat64(telemetry.SnapshotOperations.WithLabelValues("write", "error")), 0)
	var summaries []*logrus.Entry
	for _, entry := range hook.AllEntries() {
		if entry.Message == "Session load summary" {
			summaries = append(summaries, entry)
		}
	}
	require.Len(t, summaries, 1)
	assert.Equal(t, "success", summaries[0].Data["outcome"])
	assert.Equal(t, "error", summaries[0].Data["snapshot_write"])
	assert.Equal(t, false, summaries[0].Data["cache_hit"])
}

func TestSnapshotFingerprintFailureAndBusyWriterFallBack(t *testing.T) {
	info := utils.ClusterInfo{Name: "example", Namespace: "default", SessionName: "session"}
	p := newSnapshotProcessor(info)
	p.fingerprintErr = errors.New("listing unavailable")
	loader := snapshotTestLoader(p, t.TempDir())
	_, err := loader.LoadSession(t.Context(), info)
	require.NoError(t, err)
	loader.Wait()
	files, err := os.ReadDir(loader.snapshots.directory)
	require.NoError(t, err)
	assert.Empty(t, files)
	p.fingerprintErr = nil
	// Occupy the sole writer slot: a forced reload must complete without queueing.
	loader.snapshots.slots <- struct{}{}
	before := testutil.ToFloat64(telemetry.SnapshotOperations.WithLabelValues("write", "busy"))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err = loader.Reload(ctx, info)
	require.NoError(t, err)
	loader.Wait()
	<-loader.snapshots.slots
	assert.Equal(t, int32(2), p.callCount())
	assert.InDelta(t, before+1, testutil.ToFloat64(telemetry.SnapshotOperations.WithLabelValues("write", "busy")), 0)
}

func overwriteSnapshot(t *testing.T, store *snapshotStore, key, fingerprint string, data []byte) {
	t.Helper()
	root, err := os.OpenRoot(store.directory)
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()
	require.NoError(t, root.WriteFile(filepath.Base(store.filename(key, fingerprint)), data, 0o600))
}

func TestColdLoadServesBeforeEncodingAndPersists(t *testing.T) {
	tests := []struct {
		name     string
		maxBytes int
	}{
		{
			name:     "compressed cache",
			maxBytes: 1 << 20,
		},
		{
			name:     "oversized decoded cache",
			maxBytes: 1,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			info := testClusterInfo()
			key := testClusterSessionKey()
			p := newSnapshotProcessor(info)
			loader := NewSessionLoader(t.Context(), p, time.Minute, 10, testCase.maxBytes, 0)
			loader.SetSnapshotDirectory(t.TempDir())
			started := make(chan struct{})
			release := make(chan struct{})
			loader.encode = func(ctx context.Context, snap *eventserver.SessionSnapshot) ([]byte, error) {
				close(started)
				select {
				case <-release:
					return eventserver.EncodeSnapshotContext(ctx, snap)
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			t.Cleanup(func() { close(release); loader.Wait() })
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			live, err := loader.LoadSession(ctx, info)
			require.NoError(t, err)
			assert.False(t, live)
			<-started
			snap, ok := loader.GetSnapshot(key)
			require.True(t, ok)
			assert.Equal(t, richSnapshot(key), snap)
			// Requests sharing the pending snapshot still hit the cache.
			_, err = loader.LoadSession(ctx, info)
			require.NoError(t, err)
			assert.Equal(t, int32(1), p.callCount())
			assert.Equal(t, loader.maxBytes, loader.totalBytes())
			_, _, err = loader.snapshots.read(key, p.fingerprint)
			require.ErrorIs(t, err, os.ErrNotExist)

			release <- struct{}{}
			loader.Wait()
			_, encoded, err := loader.snapshots.read(key, p.fingerprint)
			require.NoError(t, err)
			decoded, err := eventserver.DecodeSnapshot(encoded)
			require.NoError(t, err)
			assert.Equal(t, snap, decoded)
			assert.Equal(t, min(len(encoded), loader.maxBytes), loader.totalBytes())
			entry, ok := loader.cache.Peek(key)
			require.True(t, ok)
			assert.LessOrEqual(t, len(entry.encoded), loader.maxBytes)
			assert.Equal(t, len(encoded), entry.encodedSize)
		})
	}
}

func TestBackgroundEncodeEvictionAndShutdown(t *testing.T) {
	tests := []struct {
		name     string
		shutdown bool
	}{
		{name: "eviction"},
		{name: "shutdown", shutdown: true},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			serverCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			info := testClusterInfo()
			key := testClusterSessionKey()
			p := newSnapshotProcessor(info)
			loader := NewSessionLoader(serverCtx, p, time.Minute, 1, 4096, 0)
			loader.SetSnapshotDirectory(t.TempDir())
			started := make(chan struct{})
			release := make(chan struct{})
			loader.encode = func(ctx context.Context, snap *eventserver.SessionSnapshot) ([]byte, error) {
				close(started)
				select {
				case <-release:
					return eventserver.EncodeSnapshotContext(ctx, snap)
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			t.Cleanup(func() { cancel(); loader.Wait() })
			_, err := loader.LoadSession(t.Context(), info)
			require.NoError(t, err)
			<-started
			if testCase.shutdown {
				cancel()
			} else {
				require.NoError(t, loader.putSnapshot("other", testSnapshot("other"), utils.ClusterInfo{}, false, false))
				close(release)
			}
			done := make(chan struct{})
			go func() { loader.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("background encoder did not stop")
			}
			assert.Empty(t, loader.encoding)
			assert.LessOrEqual(t, loader.totalBytes(), loader.maxBytes)
			files, err := os.ReadDir(loader.snapshots.directory)
			require.NoError(t, err)
			if testCase.shutdown {
				assert.Empty(t, files)
			} else {
				_, ok := loader.GetSnapshot(key)
				assert.False(t, ok, "background completion resurrected evicted entry")
				require.Len(t, files, 1)
				_, encoded, err := loader.snapshots.read(key, p.fingerprint)
				require.NoError(t, err)
				_, err = eventserver.DecodeSnapshot(encoded)
				require.NoError(t, err)
			}
		})
	}
}

func TestReloadWaitsForBackgroundEncode(t *testing.T) {
	info := testClusterInfo()
	key := testClusterSessionKey()
	p := newSnapshotProcessor(info)
	p.fn = func(context.Context, utils.ClusterInfo) (SessionStatus, *eventserver.SessionSnapshot, error) {
		snap := richSnapshot(key)
		if p.callCount() > 1 {
			snap.Tasks[0].TaskID = "reloaded"
		}
		return SessionStatusProcessed, snap, nil
	}
	serverCtx, cancel := context.WithCancel(t.Context())
	loader := NewSessionLoader(serverCtx, p, time.Minute, 10, 0, 0)
	loader.SetSnapshotDirectory(t.TempDir())
	started := make(chan struct{})
	release := make(chan struct{})
	first := true // accessed only by the serialized encoder
	loader.encode = func(ctx context.Context, snap *eventserver.SessionSnapshot) ([]byte, error) {
		if first {
			first = false
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return eventserver.EncodeSnapshotContext(ctx, snap)
	}
	t.Cleanup(func() { cancel(); loader.Wait() })
	_, err := loader.LoadSession(t.Context(), info)
	require.NoError(t, err)
	<-started
	// A canceled waiter leaves the singleflight reload queued behind encoding.
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	_, err = loader.Reload(ctx, info)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, int32(1), p.callCount())
	_, err = loader.LoadSession(t.Context(), info)
	require.NoError(t, err)
	close(release)
	loader.Wait()
	assert.Equal(t, int32(2), p.callCount())
	snap, ok := loader.GetSnapshot(key)
	require.True(t, ok)
	assert.Equal(t, "reloaded", snap.Tasks[0].TaskID)
	_, encoded, err := loader.snapshots.read(key, p.fingerprint)
	require.NoError(t, err)
	decoded, err := eventserver.DecodeSnapshot(encoded)
	require.NoError(t, err)
	assert.Equal(t, "reloaded", decoded.Tasks[0].TaskID)
}

func TestBackgroundEncodeFailureKeepsDecodedSnapshot(t *testing.T) {
	info := testClusterInfo()
	loader := snapshotTestLoader(newSnapshotProcessor(info), t.TempDir())
	loader.encode = func(context.Context, *eventserver.SessionSnapshot) ([]byte, error) {
		return nil, errors.New("encoding failed")
	}
	before := testutil.ToFloat64(telemetry.SnapshotEncodes.WithLabelValues("error"))
	_, err := loader.LoadSession(t.Context(), info)
	require.NoError(t, err)
	loader.Wait()
	snap, ok := loader.GetSnapshot(testClusterSessionKey())
	require.True(t, ok)
	assert.Equal(t, richSnapshot(testClusterSessionKey()), snap)
	assert.InDelta(t, before+1, testutil.ToFloat64(telemetry.SnapshotEncodes.WithLabelValues("error")), 0)
	files, err := os.ReadDir(loader.snapshots.directory)
	require.NoError(t, err)
	assert.Empty(t, files)
}
