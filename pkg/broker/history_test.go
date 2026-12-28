package broker

import (
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/actor"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestArchiveRecoveryComparisonAndTargetedReplay(t *testing.T) {
	t.Setenv("GROVEMQ_DATA_DIR", t.TempDir())
	t.Setenv("GROVEMQ_HISTORY_PREFIX", "plant/")
	t.Setenv("GROVEMQ_TRACE", "")
	b := New("hist", nil)
	b.archive.limit = 2
	for _, name := range []string{"other", "plant/a", "plant/b", "plant/c"} {
		require.NoError(t, b.processPublish("meter", name, []byte(`{"temp":42}`), 0, false, nil, "", nil, ""))
	}
	require.NoError(t, b.Close())
	b = New("hist", nil)
	defer b.Close()
	mb := actor.NewMailbox(4)
	b.subscribe("plant/#", "live", mb, 0)
	rows, err := b.archive.query(historyQuery{Client: "meter", Compare: []string{"payload.temp > 40", "payload.temp > 45"}})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "plant/b", rows[0].Topic)
	require.Equal(t, []bool{true, false}, rows[0].Matches)
	require.Empty(t, mb.Chan())
	mux := http.NewServeMux()
	b.RegisterHistory(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/api/v5/history/2/replay?client=live", nil))
	require.Equal(t, 202, w.Code)
	require.Len(t, mb.Chan(), 1)
}
