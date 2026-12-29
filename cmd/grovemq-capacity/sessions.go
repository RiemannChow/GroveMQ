package main

import (
	"fmt"
	"runtime"
	"strconv"
	"time"

	"github.com/turtacn/grovemq/pkg/persistent"
	"github.com/turtacn/grovemq/pkg/storage"
)

func heap() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// SessionReport measures the session index only. No network connections are
// opened and these records are deliberately ineligible for TCP aggregation.
type SessionReport struct {
	Mode      string `json:"mode"`
	Sessions  int    `json:"sessions"`
	Verified  int    `json:"verified"`
	OpenMS    int64  `json:"openMs"`
	LookupMS  int64  `json:"lookupMs"`
	HeapBytes int64  `json:"heapBytes"`
	Go        string `json:"go"`
	Platform  string `json:"platform"`
}

func sessions(n int) (SessionReport, error) {
	r := SessionReport{Mode: "sessions", Go: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH}
	if n < 1 || n > 1000000 {
		return r, fmt.Errorf("n must be 1..1000000")
	}
	sm := persistent.NewSessionManager(storage.NewMemStore(), persistent.DefaultConfig())
	defer sm.Close()
	baseline := heap()
	start := time.Now()
	for i := range n {
		_, present, err := sm.OpenSession("probe-"+strconv.Itoa(i), true, 0)
		if err != nil || present {
			return r, fmt.Errorf("open session %d (present=%v): %v", i, present, err)
		}
	}
	r.OpenMS = time.Since(start).Milliseconds()
	r.HeapBytes = heap() - baseline
	sm.ForEachSession(func(s *persistent.PersistentSession) {
		if s.Connected {
			r.Sessions++
		}
	})
	start = time.Now()
	for i := range n {
		id := "probe-" + strconv.Itoa(i)
		if rec := sm.GetSession(id); rec != nil && rec.ClientID == id {
			r.Verified++
		}
	}
	r.LookupMS = time.Since(start).Milliseconds()
	if r.Verified != n || r.Sessions != n {
		return r, fmt.Errorf("session count or lookup mismatch")
	}
	return r, nil
}
