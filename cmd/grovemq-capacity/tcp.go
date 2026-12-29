package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"regexp"
	"runtime"
	"slices"
	"sync"
	"time"
)

type plan struct {
	Address string        `json:"address"`
	Run     string        `json:"run"`
	Shard   int           `json:"shard"`
	Shards  int           `json:"shards"`
	Count   int           `json:"count"`
	Rate    int           `json:"rate"`
	Start   time.Time     `json:"start"`
	Hold    time.Duration `json:"holdNs"`
}

var runName = regexp.MustCompile("^[a-zA-Z0-9]{1,10}$")

func (p plan) validate() error {
	if !runName.MatchString(p.Run) || p.Count < 1 || p.Count > 20000 || p.Shards < 1 || p.Shards > 1000 || p.Shard < 0 || p.Shard >= p.Shards || p.Rate < 1 || p.Rate > 1000 || p.Hold < time.Second || p.Hold > 24*time.Hour {
		return fmt.Errorf("invalid plan: check run ID, shard, rate, count and hold")
	}
	if p.Address == "" {
		if p.Shards != 1 {
			return fmt.Errorf("distributed runs require a test broker address")
		}
	} else {
		a, err := netip.ParseAddrPort(p.Address)
		if err != nil || a.Port() == 0 || (!a.Addr().IsPrivate() && !a.Addr().IsLoopback()) {
			return fmt.Errorf("use a literal private or loopback test address and port")
		}
	}
	if p.Shards > 1 && p.Start.IsZero() {
		return fmt.Errorf("distributed runs require a synchronized start")
	}
	return nil
}

type latency struct {
	Median int64 `json:"p50us"`
	P95    int64 `json:"p95us"`
	P99    int64 `json:"p99us"`
	Worst  int64 `json:"maxUs"`
}

func percentiles(values []int64) latency {
	if len(values) == 0 {
		return latency{}
	}
	slices.Sort(values)
	at := func(n int) int64 { return values[(n*len(values)-1)/100] }
	return latency{at(50), at(95), at(99), at(100)}
}

type report struct {
	Mode string `json:"mode"`
	plan
	Ready       time.Time `json:"ready"`
	FinalProbe  time.Time `json:"finalProbe"`
	Connected   int       `json:"connack"`
	Alive       int       `json:"pingresp"`
	ServerCount int       `json:"brokerConnections,omitempty"`
	HeapBytes   int64     `json:"combinedHeapBytes,omitempty"`
	Connect     latency   `json:"dialAndConnack"`
	Ping        latency   `json:"finalPing"`
	Failure     string    `json:"failure,omitempty"`
	Go          string    `json:"go"`
	Platform    string    `json:"platform"`
}

func exchange(c net.Conn, packet, expected []byte) error {
	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	if _, err := c.Write(packet); err != nil {
		return err
	}
	buf := make([]byte, len(expected))
	if _, err := io.ReadFull(c, buf); err != nil {
		return err
	}
	if !bytes.Equal(buf, expected) {
		return fmt.Errorf("unexpected MQTT reply %x", buf)
	}
	return nil
}

func connect(ctx context.Context, p plan, i int) (net.Conn, error) {
	// MQTT 3.1.1 clean session. No subscription, automatic reconnect or
	// keep-alive timeout. A final PING must succeed on this same connection.
	id := fmt.Sprintf("%s%03d%05d", p.Run, p.Shard, i)
	packet := append([]byte{0x10, byte(12 + len(id)), 0, 4, 'M', 'Q', 'T', 'T', 4, 2, 0, 0, 0, byte(len(id))}, id...)
	d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: -1}
	c, err := d.DialContext(ctx, "tcp", p.Address)
	if err != nil {
		return nil, err
	}
	if err = exchange(c, packet, []byte{0x20, 2, 0, 0}); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// Bound concurrency as well as rate. Abort the stage on the first error.
// Do not retry a lost connection or count a replacement as a survivor.
func stage(ctx context.Context, p plan, fn func(context.Context, int) error) (int, latency, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	values := make([]int64, p.Count)
	work := make(chan int)
	var wg sync.WaitGroup
	for range min(64, p.Count) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				if ctx.Err() != nil {
					return
				}
				begin := time.Now()
				if err := fn(ctx, i); err != nil {
					cancel(fmt.Errorf("client %d: %w", i, err))
					return
				}
				values[i] = max(1, time.Since(begin).Microseconds())
			}
		}()
	}
	tick := time.NewTicker(time.Second / time.Duration(p.Rate))
	defer tick.Stop()
send:
	for i := range p.Count {
		select {
		case <-ctx.Done():
			break send
		case <-tick.C:
		}
		select {
		case <-ctx.Done():
			break send
		case work <- i:
		}
	}
	close(work)
	wg.Wait()
	good := slices.DeleteFunc(values, func(v int64) bool { return v == 0 })
	return len(good), percentiles(good), context.Cause(ctx)
}

func waitUntil(ctx context.Context, at time.Time) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(at)):
		return nil
	}
}

// tcp holds every successful connection open until the last response.
// The overlap interval ends just before the first final PING is sent.
func tcp(ctx context.Context, p plan) (r report, err error) {
	r = report{Mode: "tcp", plan: p, Go: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH}
	defer func() {
		if err != nil {
			r.Failure = err.Error()
		}
	}()
	if err = p.validate(); err != nil {
		return
	}
	var count func() int
	var baseline int64
	if p.Address == "" {
		var stop func()
		p.Address, count, stop, err = loopback(ctx)
		if err != nil {
			return
		}
		defer stop()
		baseline = heap()
	}
	if !p.Start.IsZero() {
		if time.Now().After(p.Start) {
			return r, fmt.Errorf("scheduled start already passed")
		}
		if err = waitUntil(ctx, p.Start); err != nil {
			return
		}
	} else {
		r.Start = time.Now().UTC()
	}
	sockets := make([]net.Conn, p.Count)
	defer func() {
		for _, c := range sockets {
			if c != nil {
				_ = c.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
				_, _ = c.Write([]byte{0xe0, 0})
				_ = c.Close()
			}
		}
	}()
	r.Connected, r.Connect, err = stage(ctx, p, func(ctx context.Context, i int) error {
		c, e := connect(ctx, p, i)
		sockets[i] = c
		return e
	})
	if err != nil {
		return
	}
	r.Ready = time.Now().UTC()
	end := r.Ready.Add(p.Hold)
	if p.Shards > 1 {
		// All hosts hold through the same finish. A late ramp fails explicitly.
		barrier := p.Start.Add(time.Second*time.Duration(p.Count)/time.Duration(p.Rate) + 30*time.Second)
		if r.Ready.After(barrier) {
			return r, fmt.Errorf("missed distributed hold barrier")
		}
		end = barrier.Add(p.Hold)
	}
	if err = waitUntil(ctx, end); err != nil {
		return
	}
	r.FinalProbe = time.Now().UTC()
	r.Alive, r.Ping, err = stage(ctx, p, func(_ context.Context, i int) error {
		return exchange(sockets[i], []byte{0xc0, 0}, []byte{0xd0, 0})
	})
	if err != nil {
		return
	}
	if count != nil {
		r.ServerCount = count()
		r.HeapBytes = heap() - baseline
		if r.ServerCount != p.Count {
			return r, fmt.Errorf("broker count mismatch")
		}
	}
	return
}
