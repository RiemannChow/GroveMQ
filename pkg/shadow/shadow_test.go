package shadow

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
)

func TestNestedStateConvergenceAndHistory(t *testing.T) {
	db := storage.NewMemStore()
	s := New(db)
	patch, err := Decode([]byte(`{"version":0,"state":{"motor":{"speed":3,"mode":"idle"},"id":9007199254740993}}`))
	require.NoError(t, err)
	_, err = s.Apply("pump", patch, false)
	require.NoError(t, err)
	s = New(db)
	patch, _ = Decode([]byte(`{"state":{"motor":{"speed":3},"id":9007199254740993,"temp":5}}`))
	v, err := s.Apply("pump", patch, true)
	require.NoError(t, err)
	require.Equal(t, State{"motor": State{"mode": "idle"}}, v.Delta)
	patch, _ = Decode([]byte(`{"version":2,"state":{"motor":{"mode":null}}}`))
	v, err = s.Apply("pump", patch, false)
	require.NoError(t, err)
	require.True(t, v.Converged)
	for i := range 20 {
		_, err = s.Apply("pump", Patch{State: State{"seq": i}}, true)
		require.NoError(t, err)
	}
	history, err := s.History("pump")
	require.NoError(t, err)
	require.Len(t, history, 16)
	require.Equal(t, uint64(23), history[15].Version)
}
func TestExpectedVersionSingleWinner(t *testing.T) {
	s := New(storage.NewMemStore())
	var wg sync.WaitGroup
	wins := make(chan bool, 20)
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var expected uint64
			_, err := s.Apply("motor", Patch{Version: &expected, State: State{"value": i}}, false)
			if err == nil {
				wins <- true
			} else {
				require.ErrorIs(t, err, ErrConflict)
			}
		}()
	}
	wg.Wait()
	require.Len(t, wins, 1)
}
