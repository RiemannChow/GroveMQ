package broker

import (
	"os"
	"strconv"
	"testing"
	"time"
)

// TestQuickDeliveryChaos injects 100 ms of acknowledgement latency or
// loses every tenth PUBACK by closing the transport before it is sent.
// The normal suite runs a short smoke test. CI sets a sustained duration.
func TestQuickDeliveryChaos(t *testing.T) {
	scenario := os.Getenv("GROVEMQ_CHAOS_SCENARIO")
	seconds, _ := strconv.Atoi(os.Getenv("GROVEMQ_CHAOS_SECONDS"))
	until := time.Now().Add(time.Duration(seconds) * time.Second)
	for round := 0; round == 0 || time.Now().Before(until); round++ {
		if !t.Run(strconv.Itoa(round), func(t *testing.T) {
			b := newPipeBroker(t)
			s, done := pipeClient(t, b, false)
			connectFrame(t, s, 's', 0, 30)
			sendFrame(t, s, []byte{0x82, 6, 0, 1, 0, 1, 'x', 1})
			wantFrame(t, s, 0x90)
			for i := 1; i <= 10; i++ {
				b.RouteToLocalSubscribersWithQoS("x", []byte{byte(i)}, 1)
				msg := wantFrame(t, s, 0x32)
				if msg[len(msg)-1] != byte(i) {
					t.Fatalf("expected payload %d, got %x", i, msg)
				}
				switch scenario {
				case "network-delay":
					time.Sleep(100 * time.Millisecond)
				case "network-loss":
					if i == 10 {
						s.Close()
						<-done
						s, _ = pipeClient(t, b, false)
						if connectFrame(t, s, 's', 0, 30) != 1 {
							t.Fatal("lost session")
						}
						retry := wantFrame(t, s, 0x3a)
						if string(retry[1:]) != string(msg[1:]) {
							t.Fatal("changed retry")
						}
					}
				}
				sendFrame(t, s, []byte{0x40, 2, msg[5], msg[6]})
			}
			sendFrame(t, s, []byte{0xc0, 0})
			wantFrame(t, s, 0xd0)
			if b.persistentSessionMgr.CountInflight("s") != 0 {
				t.Fatal("inflight state leaked")
			}
		}) {
			return
		}
		if seconds > 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
}
