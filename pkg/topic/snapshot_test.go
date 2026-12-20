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

package topic

import (
	"sync"
	"testing"

	"github.com/turtacn/grovemq/pkg/actor"
)

func TestSubscriptionSnapshotDuringResubscribe(t *testing.T) {
	s := NewStore()
	m := actor.NewMailbox(1)
	s.Subscribe("x", "a", m, 1)
	snap := s.GetSubscribers("x")
	s.Subscribe("x", "a", m, 2)
	if snap[0].QoS != 1 {
		t.Errorf("old snapshot QoS changed to %v", snap[0].QoS)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			s.Subscribe("x", "a", m, byte(i%3))
		}
	}()
	for i := 0; i < 1000; i++ {
		sub := s.GetSubscribers("x")[0]
		if sub.QoS > 2 {
			t.Error("invalid qos")
		}
	}
	wg.Wait()
}
