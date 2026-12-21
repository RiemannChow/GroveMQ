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
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func connectLimited(t *testing.T, c net.Conn, clean byte) {
	t.Helper()
	sendFrame(t, c, []byte{0x10, 17, 0, 4, 'M', 'Q', 'T', 'T', 5, clean, 0, 30, 3, 0x21, 0, 1, 0, 1, 's'})
	ack := wantFrame(t, c, 0x20)
	require.Zero(t, ack[3])
	require.Equal(t, clean == 0, ack[2] == 1)
}

func expectWindowFull(t *testing.T, c net.Conn) {
	t.Helper()
	data, err := readFrame(c, 100*time.Millisecond)
	var timeout net.Error
	require.ErrorAs(t, err, &timeout, "unexpected frame %x", data)
	require.True(t, timeout.Timeout())
}

func TestReceiveMaximumQoS2(t *testing.T) {
	b := newPipeBroker(t)
	c, _ := pipeClient(t, b, false)
	connectLimited(t, c, 2)
	sendFrame(t, c, []byte{0x82, 7, 0, 1, 0, 0, 1, 'x', 2})
	sub := wantFrame(t, c, 0x90)
	require.Equal(t, byte(2), sub[len(sub)-1])
	for _, v := range []string{"A", "B", "C"} {
		b.RouteToLocalSubscribersWithFullProperties("x", []byte(v), 2, nil, "", nil, "")
	}
	first := wantFrame(t, c, 0x34)
	expectWindowFull(t, c)
	sendFrame(t, c, []byte{0x50, 2, first[5], first[6]})
	wantFrame(t, c, 0x62)
	expectWindowFull(t, c)
	sendFrame(t, c, []byte{0x70, 2, first[5], first[6]})
	second := wantFrame(t, c, 0x34)
	require.Equal(t, byte('B'), second[len(second)-1])
	// A negative PUBREC ends the exchange immediately.
	sendFrame(t, c, []byte{0x50, 4, second[5], second[6], 0x80, 0})
	third := wantFrame(t, c, 0x34)
	require.Equal(t, byte('C'), third[len(third)-1])
}

func TestReceiveMaximumOnResume(t *testing.T) {
	b := newPipeBroker(t)
	c, done := pipeClient(t, b, false)
	connectFrame(t, c, 's', 0, 30)
	sendFrame(t, c, []byte{0x82, 6, 0, 1, 0, 1, 'x', 1})
	wantFrame(t, c, 0x90)
	for _, v := range []string{"A", "B"} {
		b.RouteToLocalSubscribersWithFullProperties("x", []byte(v), 1, nil, "", nil, "")
		wantFrame(t, c, 0x32)
	}
	require.NoError(t, c.Close())
	<-done
	c, _ = pipeClient(t, b, false)
	connectLimited(t, c, 0)
	first := wantFrame(t, c, 0x3a)
	require.Equal(t, byte('A'), first[len(first)-1])
	b.RouteToLocalSubscribersWithFullProperties("x", []byte("C"), 1, nil, "", nil, "")
	expectWindowFull(t, c)
	sendFrame(t, c, []byte{0x40, 2, first[5], first[6]})
	second := wantFrame(t, c, 0x3a)
	require.Equal(t, byte('B'), second[len(second)-1])
	expectWindowFull(t, c)
	sendFrame(t, c, []byte{0x40, 2, second[5], second[6]})
	third := wantFrame(t, c, 0x32)
	require.Equal(t, byte('C'), third[len(third)-1])
}
