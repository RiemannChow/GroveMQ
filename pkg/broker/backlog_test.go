package broker

import (
	"encoding/binary"
	"testing"
	"time"
)

// Hold the subscriber's PUBACKs until all 101 incoming publishes have
// been acknowledged. A larger mailbox isolates the 100-entry inflight cap.
func TestOnlineSlowSubscriberResumesAfterPuback(t *testing.T) {
	b := newPipeBroker(t)
	b.MailboxSize = 200
	sub, _ := pipeClient(t, b, false)
	connectFrame(t, sub, 's', 0, 30)
	sendFrame(t, sub, []byte{0x82, 6, 0, 1, 0, 1, 'x', 1})
	if reply := wantFrame(t, sub, 0x90); reply[4] != 1 {
		t.Fatalf("unexpected SUBACK %x", reply)
	}
	pub, _ := pipeClient(t, b, false)
	connectFrame(t, pub, 'p', 2, 30)
	for i := 1; i <= 101; i++ {
		sendFrame(t, pub, []byte{0x32, 6, 0, 1, 'x', 0, byte(i), byte(i)})
		if ack := wantFrame(t, pub, 0x40); binary.BigEndian.Uint16(ack[2:]) != uint16(i) {
			t.Fatalf("unexpected PUBACK %x", ack)
		}
	}
	for i := 1; i <= 100; i++ {
		got := wantFrame(t, sub, 0x32)
		if got[len(got)-1] != byte(i) {
			t.Fatalf("missing %d", i)
		}
		sendFrame(t, sub, []byte{0x40, 2, got[5], got[6]})
	}
	msg, err := readFrame(sub, time.Second)
	if err != nil {
		ps := b.persistentSessionMgr.GetSession("s")
		t.Fatalf("publisher ACKs=101, subscriber received=100, inflight=%d, queued=%v, waiting for message 101: %v", b.persistentSessionMgr.CountInflight("s"), ps.HasQueuedMessages(), err)
	}
	if msg[0] != 0x32 || msg[len(msg)-1] != 101 {
		t.Fatalf("expected message 101, got %x", msg)
	}
}
