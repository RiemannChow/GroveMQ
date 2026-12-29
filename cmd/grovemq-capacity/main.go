// Command grovemq-capacity measures clean sessions or a fixed population of
// real MQTT connections to an isolated GroveMQ test deployment.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"time"
)

type total struct {
	Mode               string `json:"mode"`
	Run                string `json:"run"`
	Shards             int    `json:"shards"`
	Verified           int    `json:"verified"`
	CommonMS           int64  `json:"commonMs"`
	MaxShardConnectP99 int64  `json:"maxShardDialAndConnackP99us"`
	MaxShardPingP99    int64  `json:"maxShardPingP99us"`
}

func aggregate(rows []report, expected int, hold time.Duration) (total, error) {
	if len(rows) == 0 || len(rows) != rows[0].Shards || expected <= 0 || hold < time.Second {
		return total{}, fmt.Errorf("need a complete shard set, positive expected count and hold >=1s")
	}
	first := rows[0]
	out := total{Mode: "tcp-summary", Run: first.Run, Shards: first.Shards}
	latest, earliest := first.Ready, first.FinalProbe
	seen := make(map[int]bool)
	for _, r := range rows {
		if r.Mode != "tcp" || r.validate() != nil || r.Failure != "" || r.Connected != r.Count || r.Alive != r.Count || r.Start.IsZero() || r.Ready.Before(r.Start) || r.FinalProbe.Sub(r.Ready) < r.Hold || r.Address == "" && r.ServerCount != r.Count {
			return total{}, fmt.Errorf("invalid or incomplete TCP report for shard %d", r.Shard)
		}
		if r.Run != first.Run || r.Shards != first.Shards || r.Count != first.Count || r.Rate != first.Rate || r.Hold != first.Hold || !r.Start.Equal(first.Start) || seen[r.Shard] {
			return total{}, fmt.Errorf("duplicate shard or mismatched plan")
		}
		seen[r.Shard] = true
		if r.Ready.After(latest) {
			latest = r.Ready
		}
		if r.FinalProbe.Before(earliest) {
			earliest = r.FinalProbe
		}
		out.Verified += r.Alive
		out.MaxShardConnectP99 = max(out.MaxShardConnectP99, r.Connect.P99)
		out.MaxShardPingP99 = max(out.MaxShardPingP99, r.Ping.P99)
	}
	out.CommonMS = earliest.Sub(latest).Milliseconds()
	if out.Verified != expected || earliest.Sub(latest) < hold {
		return total{}, fmt.Errorf("got %d sockets and %d ms common hold, below or different from requested gate", out.Verified, out.CommonMS)
	}
	return out, nil
}

func run(ctx context.Context) (any, error) {
	var p plan
	mode := flag.String("mode", "tcp", "tcp, sessions, or summary (JSON files as arguments)")
	expected := flag.Int("expect", 1000000, "exact TCP connection count required by summary")
	flag.IntVar(&p.Count, "n", 1000, "clients per shard (TCP 1..20000, sessions 1..1000000)")
	flag.IntVar(&p.Rate, "rate", 250, "connections or final pings per second per shard (1..1000)")
	flag.DurationVar(&p.Hold, "hold", 30*time.Second, "minimum simultaneous hold")
	flag.StringVar(&p.Address, "addr", "", "private test broker IP:port (default: launch an isolated loopback broker)")
	flag.StringVar(&p.Run, "run", "probe", "unique run prefix, 1..10 alphanumeric characters")
	flag.IntVar(&p.Shards, "shards", 1, "load generator count")
	flag.IntVar(&p.Shard, "shard", 0, "zero-based shard index")
	start := flag.String("start", "", "common future UTC ramp start in RFC3339 for distributed runs")
	flag.Parse()
	if *mode != "summary" && flag.NArg() != 0 {
		return nil, fmt.Errorf("unexpected arguments")
	}
	switch *mode {
	case "sessions":
		return sessions(p.Count)
	case "summary":
		var reports []report
		for _, path := range flag.Args() {
			raw, err := os.ReadFile(path)
			if err != nil {
				return nil, err
			}
			var r report
			if err = json.Unmarshal(raw, &r); err != nil {
				return nil, err
			}
			reports = append(reports, r)
		}
		summary, err := aggregate(reports, *expected, p.Hold)
		if err != nil {
			return nil, err
		}
		return summary, nil
	case "tcp":
		if *start != "" {
			t, err := time.Parse(time.RFC3339, *start)
			if err != nil {
				return nil, err
			}
			p.Start = t.UTC()
		}
		if p.Address == "" {
			// Do not pick up a developer's database, trace capture, or device rules.
			for _, key := range []string{"DATA_DIR", "HISTORY_PREFIX", "TRACE", "WINDOWS", "SHADOWS", "ADAPTIVE"} {
				if err := os.Unsetenv("GROVEMQ_" + key); err != nil {
					return nil, err
				}
			}
		}
		return tcp(ctx, p)
	default:
		return nil, fmt.Errorf("unknown mode")
	}
}
func main() {
	log.SetOutput(io.Discard)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	result, err := run(ctx)
	stop()
	if result != nil {
		if e := json.NewEncoder(os.Stdout).Encode(result); e != nil {
			err = e
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
