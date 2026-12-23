package eventserver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
)

func TestSnapshotCodecRoundTrip(t *testing.T) {
	tests := []struct {
		name     string
		snapshot *SessionSnapshot
	}{
		{name: "nil fields", snapshot: &SessionSnapshot{SessionKey: "example"}},
		{name: "empty fields", snapshot: &SessionSnapshot{SessionKey: "example", Tasks: []types.Task{}, Actors: map[string]types.Actor{}, Jobs: map[string]types.Job{}, Nodes: map[string]types.Node{}, LogEventsByJobID: map[string][]types.LogEvent{}}},
		{name: "escaped strings and custom fields", snapshot: &SessionSnapshot{SessionKey: "example", Tasks: []types.Task{{TaskID: "a", JobID: "b", SerializedRuntimeEnv: `{"env_vars":{"EXAMPLE":"<value>"}}`}}, LogEventsByJobID: map[string][]types.LogEvent{"job": {{EventID: "event", CustomFields: map[string]any{"nested": map[string]any{"value": "\"quoted\""}}}}}}},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			encoded, err := EncodeSnapshot(testCase.snapshot)
			require.NoError(t, err)
			decoded, err := DecodeSnapshot(encoded)
			require.NoError(t, err)
			assert.Equal(t, testCase.snapshot, decoded)
			encoded[len(encoded)-1] ^= 0xff
			_, err = DecodeSnapshot(encoded)
			require.Error(t, err)
		})
	}
}

func TestSnapshotEncodeCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := EncodeSnapshotContext(ctx, &SessionSnapshot{SessionKey: "example"})
	require.ErrorIs(t, err, context.Canceled)
}
