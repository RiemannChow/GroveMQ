package broker

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/turtacn/grovemq/pkg/edge"
)

// ConfigureEdge is called once during startup, before accepting connections.
// Inbound traffic uses the same retained, routing, rule and offline paths as
// an MQTT publication, without capturing it for a second bridge hop.
func (b *Broker) ConfigureEdge(raw string) (*edge.Sync, error) {
	dir := os.Getenv("GROVEMQ_DATA_DIR")
	if dir == "" {
		return nil, errors.New("GROVEMQ_EDGE_LINKS requires GROVEMQ_DATA_DIR")
	}
	var links []edge.Config
	if err := json.Unmarshal([]byte(raw), &links); err != nil {
		return nil, err
	}
	bridge, err := edge.Open(filepath.Join(dir, b.nodeID), b.nodeID, links, func(peer string, p edge.Publication) error {
		return b.acceptPublish("edge:"+peer, p.Topic, p.Payload, p.QoS, p.Retain, p.Properties, p.ResponseTopic, p.CorrelationData, p.ContentType)
	})
	if err != nil {
		return nil, err
	}
	b.edge = bridge
	return bridge, nil
}
