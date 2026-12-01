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

package session

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/actor"
)

func TestEncodePublishPacketContentType(t *testing.T) {
	const contentType = "application/a2a+json"
	s := New("test-client", &bytes.Buffer{})
	pk := &packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Publish},
		ProtocolVersion: 5,
		TopicName:       "a2a/replies",
		Payload:         []byte("{}"),
		Properties:      packets.Properties{ContentType: contentType},
	}

	var buf bytes.Buffer
	require.NoError(t, s.encodePublishPacket(&buf, pk, 0))

	ct := []byte(contentType)
	encoded := append([]byte{0x03, byte(len(ct) >> 8), byte(len(ct) & 0xFF)}, ct...)
	assert.True(t, bytes.Contains(buf.Bytes(), encoded), "encoded PUBLISH should contain Content Type property 0x03")
}

func TestPublishContentTypeReachesWire(t *testing.T) {
	const contentType = "application/a2a+json"
	var out bytes.Buffer
	s := New("test-client", &out)
	s.SetProtocolVersion(5)
	mb := actor.NewMailbox(10)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Start(ctx, mb) }()

	mb.Send(Publish{
		Topic:       "a2a/replies",
		Payload:     []byte("{}"),
		QoS:         0,
		ContentType: contentType,
	})

	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("session did not stop")
	}

	ct := []byte(contentType)
	encoded := append([]byte{0x03, byte(len(ct) >> 8), byte(len(ct) & 0xFF)}, ct...)
	assert.True(t, bytes.Contains(out.Bytes(), encoded), "session should forward Content Type to the wire")
}
