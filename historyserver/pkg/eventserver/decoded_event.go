package eventserver

import (
	"encoding/json"
	"fmt"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
)

type actorLifecycle struct {
	ActorID          string `json:"actorId"`
	StateTransitions []struct {
		State      string `json:"state"`
		Timestamp  string `json:"timestamp"`
		NodeID     string `json:"nodeId"`
		WorkerID   string `json:"workerId"`
		ReprName   string `json:"reprName"`
		DeathCause any    `json:"deathCause"`
	} `json:"stateTransitions"`
}
type jobLifecycle struct {
	JobID            string `json:"jobId"`
	StateTransitions []struct {
		State     string `json:"state"`
		Timestamp string `json:"timestamp"`
	} `json:"stateTransitions"`
}

// decodedEvent decodes the wire envelope and its typed payload in one pass.
type decodedEvent struct {
	EventType           types.EventType          `json:"eventType"`
	TaskDefinition      *types.Task              `json:"taskDefinitionEvent,omitempty"`
	ActorTaskDefinition *types.Task              `json:"actorTaskDefinitionEvent,omitempty"`
	TaskLifecycle       *types.Task              `json:"taskLifecycleEvent,omitempty"`
	ActorDefinition     *types.Actor             `json:"actorDefinitionEvent,omitempty"`
	ActorLifecycle      *actorLifecycle          `json:"actorLifecycleEvent,omitempty"`
	JobDefinition       *types.Job               `json:"driverJobDefinitionEvent,omitempty"`
	JobLifecycle        *jobLifecycle            `json:"driverJobLifecycleEvent,omitempty"`
	NodeDefinition      *types.Node              `json:"nodeDefinitionEvent,omitempty"`
	NodeLifecycle       *types.Node              `json:"nodeLifecycleEvent,omitempty"`
	TaskProfile         *types.TaskProfileEvents `json:"taskProfileEvents,omitempty"`
}

// decodeValue keeps the legacy map-based entry point used by callers and tests.
// The streaming path supplies typed payloads and performs no JSON round trip.
func decodeValue[T any](value any, out *T) error {
	if typed, ok := value.(*T); ok {
		if typed == nil {
			return fmt.Errorf("missing event payload")
		}
		*out = *typed
		return nil
	}
	if value == nil {
		return fmt.Errorf("missing event payload")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func (h *EventHandler) storeDecodedEvent(key string, e decodedEvent) error {
	var task *types.Task
	switch e.EventType {
	case types.TASK_DEFINITION_EVENT:
		task = e.TaskDefinition
	case types.ACTOR_TASK_DEFINITION_EVENT:
		task = e.ActorTaskDefinition
	case types.TASK_LIFECYCLE_EVENT:
		task = e.TaskLifecycle
	}
	if task != nil {
		h.load.Event(string(e.EventType), true)
		if e.EventType == types.TASK_LIFECYCLE_EVENT {
			return h.mergeTaskLifecycle(*task, key)
		}
		return h.mergeTaskDefinition(*task, key, e.EventType == types.ACTOR_TASK_DEFINITION_EVENT)
	}
	// Reuse the existing merges for the less frequent entity types. Payloads are
	// already typed; decodeValue copies them without encoding or decoding again.
	return h.storeEvent(key, map[string]any{
		"eventType":                string(e.EventType),
		"taskDefinitionEvent":      e.TaskDefinition,
		"actorTaskDefinitionEvent": e.ActorTaskDefinition,
		"taskLifecycleEvent":       e.TaskLifecycle,
		"actorDefinitionEvent":     e.ActorDefinition,
		"actorLifecycleEvent":      e.ActorLifecycle,
		"driverJobDefinitionEvent": e.JobDefinition,
		"driverJobLifecycleEvent":  e.JobLifecycle,
		"nodeDefinitionEvent":      e.NodeDefinition,
		"nodeLifecycleEvent":       e.NodeLifecycle,
		"taskProfileEvents":        e.TaskProfile,
	})
}

// Limit the pool so unique identifiers cannot retain an unbounded second index.
func (h *EventHandler) intern(value string) string {
	if value == "" {
		return value
	}
	if cached, ok := h.interned[value]; ok {
		return cached
	}
	if h.interned == nil {
		h.interned = make(map[string]string)
	}
	if len(h.interned) < 65536 {
		h.interned[value] = value
	}
	return value
}

func (h *EventHandler) internTask(t *types.Task) {
	t.SerializedRuntimeEnv = h.intern(t.SerializedRuntimeEnv)
	t.JobID = h.intern(t.JobID)
	t.NodeID = h.intern(t.NodeID)
	t.ActorID = h.intern(t.ActorID)
	t.ParentTaskID = h.intern(t.ParentTaskID)
	t.PlacementGroupID = h.intern(t.PlacementGroupID)
	t.TaskName = h.intern(t.TaskName)
	t.ActorTaskName = h.intern(t.ActorTaskName)
	t.WorkerID = h.intern(t.WorkerID)
	if t.CallSite != nil {
		value := h.intern(*t.CallSite)
		t.CallSite = &value
	}
	for _, descriptor := range []*types.FunctionDescriptor{t.TaskFunc, t.ActorFunc} {
		if descriptor == nil {
			continue
		}
		if p := descriptor.PythonFunctionDescriptor; p != nil {
			p.ModuleName = h.intern(p.ModuleName)
			p.ClassName = h.intern(p.ClassName)
			p.FunctionName = h.intern(p.FunctionName)
			p.FunctionHash = h.intern(p.FunctionHash)
		}
		if p := descriptor.JavaFunctionDescriptor; p != nil {
			p.ClassName = h.intern(p.ClassName)
			p.FunctionName = h.intern(p.FunctionName)
			p.Signature = h.intern(p.Signature)
		}
		if p := descriptor.CppFunctionDescriptor; p != nil {
			p.ClassName = h.intern(p.ClassName)
			p.FunctionName = h.intern(p.FunctionName)
			p.Caller = h.intern(p.Caller)
		}
	}
}
