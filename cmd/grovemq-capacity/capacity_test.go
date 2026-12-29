package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLoopbackAndSessionModes(t *testing.T) {
	for _, name := range []string{"GROVEMQ_DATA_DIR", "GROVEMQ_WINDOWS", "GROVEMQ_HISTORY_PREFIX", "GROVEMQ_TRACE"} {
		t.Setenv(name, "")
	}
	r, err := tcp(t.Context(), plan{Count: 12, Rate: 100, Run: "test", Shards: 1, Hold: time.Second})
	require.NoError(t, err)
	require.Equal(t, 12, r.ServerCount)
	require.Equal(t, 12, r.Alive)
	raw, err := json.Marshal(r)
	require.NoError(t, err)
	var copy report
	require.NoError(t, json.Unmarshal(raw, &copy))
	_, err = aggregate([]report{copy}, 12, time.Second)
	require.NoError(t, err)
	_, err = aggregate([]report{copy}, 1000000, time.Second)
	require.Error(t, err)
	sessions, err := sessions(100)
	require.NoError(t, err)
	require.Equal(t, 100, sessions.Verified)
}

// Synthetic reports test the arithmetic only. No sockets are represented
// by these fixtures outside this unit test.
func TestDistributedGate(t *testing.T) {
	when := time.Now().UTC()
	rows := make([]report, 100)
	for i := range rows {
		rows[i] = report{Mode: "tcp", plan: plan{Address: "127.0.0.1:1883", Run: "load", Shard: i, Shards: 100, Count: 10000, Rate: 250, Start: when, Hold: time.Minute},
			Connected: 10000, Alive: 10000, Ready: when.Add(time.Minute), FinalProbe: when.Add(125 * time.Second)}
	}
	summary, err := aggregate(rows, 1000000, time.Minute)
	require.NoError(t, err)
	require.Equal(t, 1000000, summary.Verified)
	require.Equal(t, int64(65000), summary.CommonMS)
	_, err = aggregate(rows[:99], 1000000, time.Minute)
	require.Error(t, err)
	for _, change := range []func(*report){
		func(r *report) { r.Run = "other" }, func(r *report) { r.Shard = 1 },
		func(r *report) { r.Alive-- }, func(r *report) { r.Connected-- },
		func(r *report) { r.Mode = "sessions" }, func(r *report) { r.Failure = "timeout" },
		func(r *report) { r.Ready = r.Ready.Add(time.Minute); r.FinalProbe = r.FinalProbe.Add(time.Minute) },
	} {
		orig := rows[0]
		change(&rows[0])
		_, err = aggregate(rows, 1000000, time.Minute)
		require.Error(t, err)
		rows[0] = orig
	}
}

func TestRejectedConnectionDoesNotCount(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = io.ReadFull(c, make([]byte, 2))
		_, _ = c.Write([]byte{0x20, 2, 0, 5})
	}()
	r, err := tcp(t.Context(), plan{Address: ln.Addr().String(), Count: 1, Rate: 100, Run: "test", Shards: 1, Hold: time.Second})
	require.Error(t, err)
	require.Zero(t, r.Connected)
	require.NotEmpty(t, r.Failure)
}

func TestAbortAndPlan(t *testing.T) {
	p := plan{Run: "trial", Shards: 1, Rate: 100, Hold: time.Second, Count: 20}
	p.Address = "127.0.0.1:1883"
	ctx, stop := context.WithCancel(t.Context())
	stop()
	_, err := tcp(ctx, p)
	require.Error(t, err)
	p.Count = 0
	require.Error(t, p.validate())
	p.Count = 1
	p.Shards = 2
	require.Error(t, p.validate())
	p.Address = "192.0.2.4:1883"
	require.Error(t, p.validate())
	require.Equal(t, latency{3, 5, 5, 5}, percentiles([]int64{2, 5, 4, 1, 3}))
}
