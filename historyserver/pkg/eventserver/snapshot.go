package eventserver

import (
	"github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

// SessionSnapshot is the in-memory representation of a dead session's processed
// event state. It is cached and shared across requests, so treat it as
// immutable and clone a field before modifying it.
type SessionSnapshot struct {
	SessionKey string `json:"sessionKey"`

	Tasks            []types.Task                `json:"tasks"`
	Actors           map[string]types.Actor      `json:"actors"`
	Jobs             map[string]types.Job        `json:"jobs"`
	Nodes            map[string]types.Node       `json:"nodes"`
	LogEventsByJobID map[string][]types.LogEvent `json:"logEventsByJobId"`
}

// BuildSnapshot builds a SessionSnapshot from the handler's per-session state.
func (h *EventHandler) BuildSnapshot(session utils.ClusterInfo) *SessionSnapshot {
	clusterSessionKey := utils.BuildClusterSessionKey(session.Name, session.Namespace, session.SessionName)
	return &SessionSnapshot{
		SessionKey:       clusterSessionKey,
		Tasks:            h.getTasks(clusterSessionKey),
		Actors:           h.getActorsMap(clusterSessionKey),
		Jobs:             h.getJobsMap(clusterSessionKey),
		Nodes:            h.getNodeMap(clusterSessionKey),
		LogEventsByJobID: h.getLogEventsByJobID(clusterSessionKey),
	}
}

// TakeSnapshot transfers task and entity state out of a finished, exclusively
// owned handler. The caller must stop ingestion before calling it. Unlike
// BuildSnapshot, this avoids duplicating the large task graph during cold loads.
func (h *EventHandler) TakeSnapshot(session utils.ClusterInfo) *SessionSnapshot {
	key := utils.BuildClusterSessionKey(session.Name, session.Namespace, session.SessionName)
	snap := &SessionSnapshot{SessionKey: key, Tasks: []types.Task{}, Actors: map[string]types.Actor{}, Jobs: map[string]types.Job{}, Nodes: map[string]types.Node{}, LogEventsByJobID: h.getLogEventsByJobID(key)}
	if tasks, ok := h.ClusterTaskMap.ClusterTaskMap[key]; ok {
		count := 0
		for _, attempts := range tasks.TaskMap {
			count += len(attempts)
		}
		snap.Tasks = make([]types.Task, 0, count)
		for id, attempts := range tasks.TaskMap {
			snap.Tasks = append(snap.Tasks, attempts...)
			delete(tasks.TaskMap, id)
		}
		delete(h.ClusterTaskMap.ClusterTaskMap, key)
	}
	if actors, ok := h.ClusterActorMap.ClusterActorMap[key]; ok {
		snap.Actors = actors.ActorMap
		delete(h.ClusterActorMap.ClusterActorMap, key)
	}
	if jobs, ok := h.ClusterJobMap.ClusterJobMap[key]; ok {
		snap.Jobs = jobs.JobMap
		delete(h.ClusterJobMap.ClusterJobMap, key)
	}
	if nodes, ok := h.ClusterNodeMap.ClusterNodeMap[key]; ok {
		snap.Nodes = nodes.NodeMap
		delete(h.ClusterNodeMap.ClusterNodeMap, key)
	}
	h.interned = nil
	return snap
}
