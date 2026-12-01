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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/session"
)

func TestRouteForwardsContentType(t *testing.T) {
	broker := New("test-broker", nil)
	defer broker.Close()

	mailbox := actor.NewMailbox(10)
	broker.topics.Subscribe("a2a/requests", "agent-1", mailbox, 1)

	const contentType = "application/a2a+json"
	broker.RouteToLocalSubscribersWithFullProperties(
		"a2a/requests",
		[]byte(`{"jsonrpc":"2.0"}`),
		1,
		nil,
		"a2a/replies",
		[]byte("corr-1"),
		contentType,
	)

	select {
	case msg := <-mailbox.Chan():
		pub, ok := msg.(session.Publish)
		require.True(t, ok, "expected session.Publish")
		assert.Equal(t, contentType, pub.ContentType)
		assert.Equal(t, "a2a/replies", pub.ResponseTopic)
		assert.Equal(t, []byte("corr-1"), pub.CorrelationData)
	default:
		t.Fatal("expected a routed message")
	}
}

func TestRouteWithoutContentTypeKeepsBackwardCompatibility(t *testing.T) {
	broker := New("test-broker", nil)
	defer broker.Close()

	mailbox := actor.NewMailbox(10)
	broker.topics.Subscribe("legacy/topic", "client-1", mailbox, 0)

	broker.RouteToLocalSubscribersWithRequestResponse(
		"legacy/topic", []byte("payload"), 0, nil, "", nil,
	)

	select {
	case msg := <-mailbox.Chan():
		pub, ok := msg.(session.Publish)
		require.True(t, ok, "expected session.Publish")
		assert.Empty(t, pub.ContentType)
	default:
		t.Fatal("expected a routed message")
	}
}
