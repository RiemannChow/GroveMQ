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

// Package session provides the actor-based implementation for managing an
// individual MQTT client session. Each connected client is managed by its own
// Session actor, which is responsible for handling the client's state and
// communication, particularly for outbound messages.
package session

import (
	"bytes"
	"context"
	"io"
	"log"
	"sync"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/turtacn/grovemq/pkg/actor"
)

// Publish is an internal message sent to a Session actor, instructing it to
// deliver an MQTT PUBLISH packet to the client it manages.
type Publish struct {
	TraceID string // Broker metadata, never encoded in MQTT.
	// Dup marks a retransmission of an unacknowledged QoS 1 or 2 PUBLISH.
	Dup bool
	// Topic is the MQTT topic for the message.
	Topic string
	// Payload is the content of the message.
	Payload []byte
	// QoS is the Quality of Service level for the message.
	QoS byte
	// Retain indicates whether this is a retained message.
	Retain bool
	// UserProperties contains MQTT 5.0 user-defined properties
	UserProperties map[string][]byte
	// TopicAlias contains MQTT 5.0 topic alias for this message (0 means no alias)
	TopicAlias uint16
	// ResponseTopic contains MQTT 5.0 response topic for request-response pattern
	ResponseTopic string
	// CorrelationData contains MQTT 5.0 correlation data for request-response pattern
	CorrelationData []byte
	// ContentType contains the MQTT 5.0 Content Type property (identifier 0x03).
	ContentType string
	// PacketID is the MQTT packet identifier assigned for QoS 1/2 delivery.
	// For QoS 0 it is 0. The broker assigns a per-subscriber PacketID before
	// routing so that the client can acknowledge the message.
	PacketID uint16
}

// Pubrel continues an outbound QoS 2 transaction after PUBREC.
type Pubrel struct{ PacketID uint16 }

// Stop is an internal message requesting the session actor to terminate.
// It allows the broker to gently shut down a session, e.g. during a takeover.
type Stop struct{}

// Session is an actor that manages the state and network connection for a single
// MQTT client. Its primary responsibility is to receive Publish messages from
// the broker and write the corresponding MQTT PUBLISH packets to the client's
// network connection.
type Session struct {
	// ID is the unique identifier for the client session, typically the MQTT
	// Client ID.
	ID              string
	conn            io.Writer
	protocolVersion byte // MQTT protocol version (3 for 3.1, 4 for 3.1.1, 5 for 5.0)

	// Topic alias management for MQTT 5.0
	mu                    sync.RWMutex
	brokerToClientAliases map[uint16]string // alias -> topic mapping for outbound messages
	nextBrokerAlias       uint16            // next alias number to assign
	topicAliasMaximum     uint16            // maximum topic alias value supported
	// writeTimeout bounds how long a single conn.Write may block. A stalled
	// (but not yet dead) TCP connection will therefore fail fast instead of
	// hanging the session actor indefinitely. 0 disables the deadline.
	writeTimeout time.Duration
	// OnWritable is installed before Start. It wakes a queue paused by a full mailbox.
	OnWritable func()
}

// New creates a new Session instance.
//
// - id: The unique identifier for the client session.
// - conn: The I/O writer for the client's network connection.
func New(id string, conn io.Writer) *Session {
	return &Session{
		ID:                    id,
		conn:                  conn,
		brokerToClientAliases: make(map[uint16]string),
		nextBrokerAlias:       1,
		topicAliasMaximum:     65535, // Default maximum topic alias value
	}
}

// SetTopicAliasMaximum sets the maximum topic alias value for this session
func (s *Session) SetTopicAliasMaximum(maximum uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topicAliasMaximum = maximum
}

// SetProtocolVersion sets the MQTT protocol version for this session
func (s *Session) SetProtocolVersion(version byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.protocolVersion = version
}

// SetWriteTimeout configures the maximum duration a single outbound write may
// block. A stalled connection fails the write (and thus the actor) instead of
// hanging it forever. A zero value disables the deadline.
func (s *Session) SetWriteTimeout(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeTimeout = d
}

// GetWriteTimeout returns the configured write timeout.
func (s *Session) GetWriteTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.writeTimeout
}

// GetProtocolVersion returns the MQTT protocol version for this session
func (s *Session) GetProtocolVersion() byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.protocolVersion == 0 {
		return 4 // Default to MQTT 3.1.1
	}
	return s.protocolVersion
}

// GetTopicAliasMaximum returns the maximum topic alias value for this session
func (s *Session) GetTopicAliasMaximum() uint16 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.topicAliasMaximum
}

// assignTopicAlias assigns a new topic alias for the given topic
// Returns the alias number and whether a new alias was assigned
func (s *Session) assignTopicAlias(topic string) (uint16, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Check if we've reached the maximum
	if s.nextBrokerAlias > s.topicAliasMaximum {
		return 0, false
	}

	// Check if this topic already has an alias
	for alias, existingTopic := range s.brokerToClientAliases {
		if existingTopic == topic {
			return alias, false // Return existing alias
		}
	}

	// Assign a new alias
	alias := s.nextBrokerAlias
	s.brokerToClientAliases[alias] = topic
	s.nextBrokerAlias++
	return alias, true
}

// Start is the entry point and main loop for the Session actor. It conforms to
// the actor.Actor interface. The method continuously waits for messages on its
// mailbox and processes them.
//
// The actor terminates when the provided context is canceled or when an
// unrecoverable error occurs, such as a failure to write to the client's
// connection.
//
// - ctx: The context that controls the actor's lifecycle.
// - mb: The actor's mailbox for receiving messages.
//
// Returns an error if the actor terminates unexpectedly.
func (s *Session) Start(ctx context.Context, mb *actor.Mailbox) error {
	log.Printf("Session actor started for client %s", s.ID)
	for {
		msg, err := mb.Receive(ctx)
		if err != nil {
			log.Printf("Session actor for client %s shutting down: %v", s.ID, err)
			return err
		}

		switch m := msg.(type) {
		case Pubrel:
			pk := packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1},
				PacketID:    m.PacketID, ProtocolVersion: s.GetProtocolVersion(),
			}
			var buf bytes.Buffer
			if err := pk.PubrelEncode(&buf); err != nil {
				return err
			}
			if err := s.writePacket(buf.Bytes()); err != nil {
				return err
			}
			if s.OnWritable != nil {
				s.OnWritable()
			}
		case Publish:
			// When a Publish message is received, create an MQTT PUBLISH packet
			// and write it to the client's connection.
			pk := &packets.Packet{
				FixedHeader: packets.FixedHeader{
					Type:   packets.Publish,
					Qos:    m.QoS,
					Retain: m.Retain,
					Dup:    m.Dup,
				},
				TopicName:       m.Topic,
				Payload:         m.Payload,
				ProtocolVersion: s.GetProtocolVersion(), // Use client's actual protocol version
			}

			// Handle topic aliases for MQTT 5.0
			var useTopicAlias bool
			var topicAlias uint16

			if m.TopicAlias > 0 {
				// Use the provided topic alias
				topicAlias = m.TopicAlias
				useTopicAlias = true

				// If topic alias is provided with empty topic, use alias only
				if m.Topic == "" {
					pk.TopicName = ""
				}
			}
			// Note: Automatic topic alias assignment is disabled for now to maintain
			// compatibility. The broker can still assign aliases by setting TopicAlias
			// in the Publish message explicitly.

			// Set topic alias in properties if we're using one
			if useTopicAlias {
				pk.Properties.TopicAlias = topicAlias
				pk.Properties.TopicAliasFlag = true
			}
			// Add MQTT 5.0 user properties if present
			if len(m.UserProperties) > 0 {
				for key, value := range m.UserProperties {
					pk.Properties.User = append(pk.Properties.User, packets.UserProperty{
						Key: key,
						Val: string(value),
					})
				}
			}

			// Add MQTT 5.0 request-response properties if present
			if m.ResponseTopic != "" {
				pk.Properties.ResponseTopic = m.ResponseTopic
			}
			if len(m.CorrelationData) > 0 {
				pk.Properties.CorrelationData = m.CorrelationData
			}
			if m.ContentType != "" {
				pk.Properties.ContentType = m.ContentType
			}

			// QoS 1 and QoS 2 require a packet ID for acknowledgments.
			// The broker assigns a unique per-subscriber PacketID when routing
			// the message; fall back to 1 only if one was not assigned.
			if m.QoS > 0 {
				if m.PacketID > 0 {
					pk.PacketID = m.PacketID
				} else {
					pk.PacketID = 1
				}
			}
			var buf bytes.Buffer

			// Fixed: Use manual encoding to avoid mochi-mqtt payload prefix issues
			if err := s.encodePublishPacket(&buf, pk, m.QoS); err != nil {
				log.Printf("Error encoding publish packet for %s: %v", s.ID, err)
				continue
			}

			if err := s.writePacket(buf.Bytes()); err != nil {
				log.Printf("Error writing to client %s: %v", s.ID, err)
				// Returning an error will cause the supervisor to treat this as a
				// failure and restart the actor if the strategy allows.
				return err
			}
			if s.OnWritable != nil {
				s.OnWritable()
			}
		case Stop:
			log.Printf("Stopping session actor for client %s", s.ID)
			if closer, ok := s.conn.(io.Closer); ok {
				if err := closer.Close(); err != nil {
					log.Printf("Failed to close connection for client %s: %v", s.ID, err)
				}
			}
			return nil
		default:
			log.Printf("Session actor for %s received unknown message type: %T", s.ID, m)
		}
	}
}

func (s *Session) writePacket(buf []byte) error {
	if wt := s.GetWriteTimeout(); wt > 0 {
		if d, ok := s.conn.(interface{ SetWriteDeadline(time.Time) error }); ok {
			if err := d.SetWriteDeadline(time.Now().Add(wt)); err != nil {
				return err
			}
			defer d.SetWriteDeadline(time.Time{})
		}
	}
	_, err := s.conn.Write(buf)
	return err
}

// encodePublishPacket manually encodes a PUBLISH packet with MQTT 5.0 properties support
func (s *Session) encodePublishPacket(w io.Writer, pk *packets.Packet, qos byte) error {
	// Fixed header
	packetType := byte(3) // PUBLISH
	flags := (qos << 1) & 0x06
	if pk.FixedHeader.Dup && qos > 0 {
		flags |= 0x08
	}
	if pk.FixedHeader.Retain {
		flags |= 0x01
	}
	fixedHeaderByte := (packetType << 4) | flags

	// Variable header
	var vh bytes.Buffer

	// Topic name (UTF-8 string with length prefix)
	topicBytes := []byte(pk.TopicName)
	vh.WriteByte(byte(len(topicBytes) >> 8))
	vh.WriteByte(byte(len(topicBytes) & 0xFF))
	vh.Write(topicBytes)

	// Packet ID (only for QoS > 0)
	if qos > 0 {
		vh.WriteByte(byte(pk.PacketID >> 8))
		vh.WriteByte(byte(pk.PacketID & 0xFF))
	}

	// MQTT 5.0 Properties
	var propsBuf bytes.Buffer
	if pk.ProtocolVersion == 5 {
		// Encode properties
		// Property: Topic Alias (0x23)
		if pk.Properties.TopicAliasFlag && pk.Properties.TopicAlias > 0 {
			propsBuf.WriteByte(0x23) // Topic Alias identifier
			propsBuf.WriteByte(byte(pk.Properties.TopicAlias >> 8))
			propsBuf.WriteByte(byte(pk.Properties.TopicAlias & 0xFF))
		}

		// Property: Content Type (0x03)
		if pk.Properties.ContentType != "" {
			propsBuf.WriteByte(0x03) // Content Type identifier
			ctBytes := []byte(pk.Properties.ContentType)
			propsBuf.WriteByte(byte(len(ctBytes) >> 8))
			propsBuf.WriteByte(byte(len(ctBytes) & 0xFF))
			propsBuf.Write(ctBytes)
		}

		// Property: Response Topic (0x08)
		if pk.Properties.ResponseTopic != "" {
			propsBuf.WriteByte(0x08) // Response Topic identifier
			rtBytes := []byte(pk.Properties.ResponseTopic)
			propsBuf.WriteByte(byte(len(rtBytes) >> 8))
			propsBuf.WriteByte(byte(len(rtBytes) & 0xFF))
			propsBuf.Write(rtBytes)
		}

		// Property: Correlation Data (0x09)
		if len(pk.Properties.CorrelationData) > 0 {
			propsBuf.WriteByte(0x09) // Correlation Data identifier
			propsBuf.WriteByte(byte(len(pk.Properties.CorrelationData) >> 8))
			propsBuf.WriteByte(byte(len(pk.Properties.CorrelationData) & 0xFF))
			propsBuf.Write(pk.Properties.CorrelationData)
		}

		// Property: User Properties (0x26)
		for _, userProp := range pk.Properties.User {
			propsBuf.WriteByte(0x26) // User Property identifier
			// Key
			keyBytes := []byte(userProp.Key)
			propsBuf.WriteByte(byte(len(keyBytes) >> 8))
			propsBuf.WriteByte(byte(len(keyBytes) & 0xFF))
			propsBuf.Write(keyBytes)
			// Value
			valBytes := []byte(userProp.Val)
			propsBuf.WriteByte(byte(len(valBytes) >> 8))
			propsBuf.WriteByte(byte(len(valBytes) & 0xFF))
			propsBuf.Write(valBytes)
		}

		// Write properties length as variable byte integer
		propsLen := propsBuf.Len()
		if propsLen < 128 {
			vh.WriteByte(byte(propsLen))
		} else {
			// Handle multi-byte variable length encoding
			for propsLen > 0 {
				b := byte(propsLen % 128)
				propsLen = propsLen / 128
				if propsLen > 0 {
					b |= 0x80
				}
				vh.WriteByte(b)
			}
		}

		// Write properties
		vh.Write(propsBuf.Bytes())
	} else {
		// For MQTT 3.1.1, no properties section
	}

	// Calculate remaining length
	remainingLength := vh.Len() + len(pk.Payload)

	// Write fixed header
	if _, err := w.Write([]byte{fixedHeaderByte}); err != nil {
		return err
	}

	// Write remaining length as variable byte integer
	if remainingLength < 128 {
		if _, err := w.Write([]byte{byte(remainingLength)}); err != nil {
			return err
		}
	} else {
		// Handle multi-byte remaining length encoding
		for remainingLength > 0 {
			b := byte(remainingLength % 128)
			remainingLength = remainingLength / 128
			if remainingLength > 0 {
				b |= 0x80
			}
			if _, err := w.Write([]byte{b}); err != nil {
				return err
			}
		}
	}

	// Write variable header (including properties for MQTT 5.0)
	if _, err := w.Write(vh.Bytes()); err != nil {
		return err
	}

	// Write payload (without any prefixes)
	if _, err := w.Write(pk.Payload); err != nil {
		return err
	}

	return nil
}
