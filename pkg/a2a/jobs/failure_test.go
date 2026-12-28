package jobs

import (
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
	"testing"
	"time"
)

func TestDeadLetterRecoverAndFenceRedrive(t *testing.T) {
	db := storage.NewMemStore()
	c, err := New(db, "site", agents{}, time.Minute)
	require.NoError(t, err)
	s := spec("j")
	s.MaxAttempts = 2
	_, err = c.Submit(s)
	require.NoError(t, err)
	for i := range 2 {
		j, ok, err := c.Claim("a")
		require.NoError(t, err)
		require.True(t, ok)
		_, err = c.Update(j.ID, "nack", Update{Epoch: j.Epoch, Worker: "a", Reason: "temporary"})
		require.NoError(t, err)
		require.Equal(t, uint64(i+1), j.Epoch)
	}
	c, err = New(db, "site", agents{}, time.Minute)
	require.NoError(t, err)
	_, ok, err := c.Claim("a")
	require.NoError(t, err)
	require.False(t, ok)
	dead, err := c.DeadLetters()
	require.NoError(t, err)
	require.Len(t, dead, 1)
	require.Equal(t, "temporary", dead[0].Reason)
	_, err = c.Redrive("j", 1)
	require.ErrorIs(t, err, ErrConflict)
	_, err = c.Redrive("j", 2)
	require.NoError(t, err)
	_, err = c.Redrive("j", 2)
	require.ErrorIs(t, err, ErrConflict)
	j, ok, err := c.Claim("b")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(3), j.Epoch)
	require.Equal(t, 1, j.Redrives)
}
func TestExpiredFinalLease(t *testing.T) {
	c, err := New(storage.NewMemStore(), "site", agents{}, time.Second)
	require.NoError(t, err)
	s := spec("j")
	s.MaxAttempts = 1
	_, err = c.Submit(s)
	require.NoError(t, err)
	j, ok, err := c.Claim("a")
	require.NoError(t, err)
	require.True(t, ok)
	c.now = func() time.Time { return *j.Deadline }
	dead, err := c.DeadLetters()
	require.NoError(t, err)
	require.Len(t, dead, 1)
	require.Equal(t, "lease expired", dead[0].Reason)
}
