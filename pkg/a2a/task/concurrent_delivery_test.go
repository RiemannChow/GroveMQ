package task

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
)

func TestTaskConcurrentStateAndArtifacts(t *testing.T) {
	const addr = "org/unit/agent"
	store := NewStore(storage.NewMemStore())
	require.NoError(t, store.Save(addr, NewTask("job", "ctx")))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := store.AddArtifact(addr, "job", Artifact{ArtifactID: fmt.Sprint(i)})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	close(start)
	_, err := store.SetState(addr, "job", TaskStateWorking)
	require.NoError(t, err)
	wg.Wait()
	job, ok := store.Get(addr, "job")
	require.True(t, ok)
	require.Equal(t, TaskStateWorking, job.Status.State)
	require.Len(t, job.Artifacts, 32)
	again, err := store.AddArtifact(addr, "job", Artifact{ArtifactID: "0"})
	require.NoError(t, err)
	require.Len(t, again.Artifacts, 32)
	_, err = store.AddArtifact(addr, "job", Artifact{ArtifactID: "0", Name: "changed"})
	require.Error(t, err)
}

func TestTerminalEventSurvivesFullStream(t *testing.T) {
	const addr = "org/unit/agent"
	h := NewStreamHub(1)
	job := NewTask("job", "ctx")
	s, err := h.Subscribe(addr, job.ID, job)
	require.NoError(t, err)
	require.NoError(t, job.Transition(TaskStateWorking))
	require.NoError(t, h.PublishStatus(addr, job))
	require.NoError(t, job.Transition(TaskStateCompleted))
	require.NoError(t, h.PublishStatus(addr, job))
	require.NoError(t, h.PublishStatus(addr, job))
	select {
	case <-s.Done():
	default:
		t.Fatal("terminal stream still open")
	}
	require.Len(t, s.Events(), 2)
	require.False(t, (<-s.Events()).Final)
	last := <-s.Events()
	require.True(t, last.Final)
	require.Equal(t, TaskStateCompleted, last.Task.Status.State)
}
