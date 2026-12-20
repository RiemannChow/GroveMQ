// Copyright 2023 The grovemq Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package broker

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func newPipeBroker(t *testing.T) *Broker {
	t.Setenv("GROVEMQ_DATA_DIR", "")
	b := New("pipe", nil)
	t.Cleanup(func() { b.Close() })
	return b
}

func pipeClient(t *testing.T, b *Broker, secure bool) (net.Conn, chan struct{}) {
	t.Helper()
	x, y := net.Pipe()
	stop := make(chan struct{})
	x.SetDeadline(time.Now().Add(6 * time.Second))
	y.SetDeadline(time.Now().Add(6 * time.Second))
	if secure {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"test.example"}}
		der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		crt, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		roots.AddCert(crt)
		x = tls.Client(x, &tls.Config{RootCAs: roots, ServerName: "test.example"})
		y = tls.Server(y, &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	}
	go func() {
		defer close(stop)
		if secure {
			b.handleTLSConnection(context.Background(), y)
		} else {
			b.handleConnection(context.Background(), y)
		}
	}()
	t.Cleanup(func() {
		x.SetDeadline(time.Now())
		x.Close()
		select {
		case <-stop:
		case <-time.After(2 * time.Second):
			t.Error("handler still running")
		}
	})
	return x, stop
}

func sendFrame(t *testing.T, c net.Conn, p []byte) {
	t.Helper()
	if _, err := c.Write(p); err != nil {
		t.Fatal(err)
	}
}

// The test packets all have a one-byte MQTT Remaining Length.
func readFrame(c net.Conn, d time.Duration) ([]byte, error) {
	c.SetReadDeadline(time.Now().Add(d))
	h := make([]byte, 2)
	if _, err := io.ReadFull(c, h); err != nil {
		return nil, err
	}
	if h[1] >= 128 {
		return nil, io.ErrUnexpectedEOF
	}
	buf := make([]byte, h[1])
	_, err := io.ReadFull(c, buf)
	return append(h, buf...), err
}

func wantFrame(t *testing.T, c net.Conn, kind byte) []byte {
	t.Helper()
	data, err := readFrame(c, 1*time.Second)
	if err != nil || data[0] != kind {
		t.Fatalf("expected %02x got %x err=%v", kind, data, err)
	}
	return data
}

func connectFrame(t *testing.T, c net.Conn, id byte, flags, ka byte) byte {
	t.Helper()
	sendFrame(t, c, []byte{0x10, 13, 0, 4, 'M', 'Q', 'T', 'T', 4, flags, 0, ka, 0, 1, id})
	a := wantFrame(t, c, 0x20)
	if len(a) != 4 || a[3] != 0 {
		t.Fatalf("connack: %x", a)
	}
	return a[2]
}

func subscribeX(t *testing.T, c net.Conn) {
	t.Helper()
	sendFrame(t, c, []byte{0x82, 6, 0, 1, 0, 1, 'x', 0})
	a := wantFrame(t, c, 0x90)
	if len(a) != 5 || a[4] != 0 {
		t.Fatalf("suback: %x", a)
	}
}

func TestQoS1PacketIDReuseAfterPuback(t *testing.T) {
	b := newPipeBroker(t)
	p, _ := pipeClient(t, b, false)
	connectFrame(t, p, 'p', 2, 30)
	s, _ := pipeClient(t, b, false)
	connectFrame(t, s, 's', 2, 30)
	subscribeX(t, s)
	for _, val := range []byte{'A', 'B', 'C'} {
		sendFrame(t, p, []byte{0x32, 6, 0, 1, 'x', 0, 7, val})
		ack := wantFrame(t, p, 0x40)
		data, err := readFrame(s, time.Second)
		t.Logf("message %c ack=%x subscriber=%q err=%v", val, ack, data, err)
		if err != nil || data[len(data)-1] != val {
			t.Errorf("missing %c", val)
		}
	}
}

func TestQoS2DuplicateUntilPubrel(t *testing.T) {
	b := newPipeBroker(t)
	p, _ := pipeClient(t, b, false)
	connectFrame(t, p, 'p', 2, 30)
	s, _ := pipeClient(t, b, false)
	connectFrame(t, s, 's', 2, 30)
	subscribeX(t, s)
	for _, header := range []byte{0x34, 0x3c} {
		sendFrame(t, p, []byte{header, 6, 0, 1, 'x', 0, 8, 'D'})
		wantFrame(t, p, 0x50)
	}
	sendFrame(t, p, []byte{0x62, 2, 0, 8})
	wantFrame(t, p, 0x70)
	// The same identifier now starts a fresh transaction. A duplicated
	// delivery from the first transaction would appear before E.
	sendFrame(t, p, []byte{0x34, 6, 0, 1, 'x', 0, 8, 'E'})
	wantFrame(t, p, 0x50)
	sendFrame(t, p, []byte{0x62, 2, 0, 8})
	wantFrame(t, p, 0x70)
	for _, want := range []byte{'D', 'E'} {
		got := wantFrame(t, s, 0x30)
		if got[len(got)-1] != want {
			t.Fatalf("got %q, want %c", got, want)
		}
	}
}

func TestTLSSubscribeAfterConnect(t *testing.T) {
	b := newPipeBroker(t)
	c, _ := pipeClient(t, b, true)
	connectFrame(t, c, 't', 2, 30)
	subscribeX(t, c)
	b.RouteToLocalSubscribers("x", []byte("T"))
	wantFrame(t, c, 0x30)
	sendFrame(t, c, []byte{0xe0, 0})
	_, _ = readFrame(c, time.Second)
}

func TestKeepAliveTimeoutReleasesSession(t *testing.T) {
	b := newPipeBroker(t)
	b.MaxConnections = 5
	c, done := pipeClient(t, b, false)
	connectFrame(t, c, 't', 2, 1)
	subscribeX(t, c)
	data, err := readFrame(c, 2500*time.Millisecond)
	t.Logf("disconnect=%x err=%v", data, err)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handler still active")
	}
	t.Logf("live connections=%d slots=%d topic subscribers=%d", len(b.GetConnections()), atomic.LoadInt64(&b.activeConns), len(b.topics.GetSubscribers("x")))
	if len(b.GetConnections()) != 0 || atomic.LoadInt64(&b.activeConns) != 0 || len(b.topics.GetSubscribers("x")) != 0 {
		t.Error("stale connection after timeout")
	}
}

func TestConnackSessionPresentOnResume(t *testing.T) {
	b := newPipeBroker(t)
	c, done := pipeClient(t, b, false)
	connectFrame(t, c, 'r', 0, 30)
	subscribeX(t, c)
	sendFrame(t, c, []byte{0xe0, 0})
	<-done
	c2, _ := pipeClient(t, b, false)
	present := connectFrame(t, c2, 'r', 0, 30)
	sendFrame(t, c2, []byte{0xc0, 0})
	wantFrame(t, c2, 0xd0)
	t.Logf("Session Present=%d subscriber count=%d", present, len(b.topics.GetSubscribers("x")))
	if present == 0 || len(b.topics.GetSubscribers("x")) != 1 {
		t.Error("no session present")
	}
}

func TestPingAfterIdleWriteDeadline(t *testing.T) {
	b := newPipeBroker(t)
	b.WriteTimeout = 50 * time.Millisecond
	s, _ := pipeClient(t, b, false)
	connectFrame(t, s, 's', 2, 30)
	subscribeX(t, s)
	b.RouteToLocalSubscribersWithQoS("x", []byte{'A'}, 0)
	wantFrame(t, s, 0x30)
	time.Sleep(120 * time.Millisecond)
	sendFrame(t, s, []byte{0xc0, 0})
	wantFrame(t, s, 0xd0)
}

func TestConnectionTakeoverReusesSlotAndRestoresRoutes(t *testing.T) {
	b := newPipeBroker(t)
	b.MaxConnections = 1
	old, done := pipeClient(t, b, false)
	connectFrame(t, old, 'r', 0, 30)
	subscribeX(t, old)
	next, _ := pipeClient(t, b, false)
	if connectFrame(t, next, 'r', 0, 30) != 1 {
		t.Fatal("replacement did not resume the session")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("previous reader did not exit")
	}
	sendFrame(t, next, []byte{0xc0, 0})
	wantFrame(t, next, 0xd0)
	if len(b.GetConnections()) != 1 || atomic.LoadInt64(&b.activeConns) != 1 || len(b.topics.GetSubscribers("x")) != 1 {
		t.Fatal("replacement must own exactly one slot, connection and subscription")
	}
	b.RouteToLocalSubscribers("x", []byte("after"))
	wantFrame(t, next, 0x30)
}

func TestOutboundQoS2ResumeAtHandshakePhase(t *testing.T) {
	b := newPipeBroker(t)
	s, done := pipeClient(t, b, false)
	connectFrame(t, s, 's', 0, 30)
	sendFrame(t, s, []byte{0x82, 6, 0, 1, 0, 1, 'x', 2})
	if ack := wantFrame(t, s, 0x90); ack[4] != 2 {
		t.Fatalf("unexpected SUBACK %x", ack)
	}
	b.RouteToLocalSubscribersWithFullProperties("x", []byte("v"), 2, nil, "", nil, "")
	first := wantFrame(t, s, 0x34)
	hi, lo := first[5], first[6]
	sendFrame(t, s, []byte{0xe0, 0})
	<-done

	next, done := pipeClient(t, b, false)
	connectFrame(t, next, 's', 0, 30)
	retry := wantFrame(t, next, 0x3c)
	if string(retry[1:]) != string(first[1:]) {
		t.Fatalf("retransmission changed: %x -> %x", first, retry)
	}
	sendFrame(t, next, []byte{0x50, 2, hi, lo})
	wantFrame(t, next, 0x62)
	sendFrame(t, next, []byte{0xe0, 0})
	<-done

	last, _ := pipeClient(t, b, false)
	connectFrame(t, last, 's', 0, 30)
	if rel := wantFrame(t, last, 0x62); rel[2] != hi || rel[3] != lo {
		t.Fatalf("unexpected PUBREL %x", rel)
	}
	sendFrame(t, last, []byte{0x70, 2, hi, lo})
	sendFrame(t, last, []byte{0xc0, 0})
	wantFrame(t, last, 0xd0)
	if b.persistentSessionMgr.CountInflight("s") != 0 {
		t.Fatal("transaction still pending after PUBCOMP")
	}
}
