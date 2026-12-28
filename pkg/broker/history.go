package broker

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/turtacn/grovemq/pkg/cluster"
	"github.com/turtacn/grovemq/pkg/rules"
	bolt "go.etcd.io/bbolt"
)

type archive struct {
	db     *bolt.DB
	prefix string
	limit  uint64
}
type historyEntry struct {
	Sequence uint64              `json:"sequence"`
	At       time.Time           `json:"at"`
	Client   string              `json:"client"`
	Message  cluster.Publication `json:"message"`
}

var events = []byte("events")

func sequenceKey(id uint64) []byte { return binary.BigEndian.AppendUint64(nil, id) }
func openArchive(dir, prefix string) (*archive, error) {
	if dir == "" || prefix == "" || strings.HasPrefix(prefix, "$") {
		return nil, errors.New("history needs a data directory and ordinary prefix")
	}
	db, err := bolt.Open(filepath.Join(dir, "history.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	if err = db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists(events); return err }); err != nil {
		db.Close()
		return nil, err
	}
	return &archive{db, prefix, 4096}, nil
}
func (a *archive) append(client string, p cluster.Publication) error {
	if !strings.HasPrefix(p.Topic, a.prefix) {
		return nil
	}
	if p.TraceID == "" {
		p.TraceID = rand.Text()
	}
	return a.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(events)
		id, err := bucket.NextSequence()
		if err != nil {
			return err
		}
		data, err := json.Marshal(historyEntry{id, time.Now().UTC(), client, p})
		if err != nil {
			return err
		}
		if len(data) > 128<<10 {
			return errors.New("history record exceeds 128 KiB")
		}
		if err = bucket.Put(sequenceKey(id), data); err != nil {
			return err
		}
		if id > a.limit {
			return bucket.Delete(sequenceKey(id - a.limit))
		}
		return nil
	})
}

type historyQuery struct {
	Topic   string    `json:"topic"`
	Client  string    `json:"client"`
	ID      string    `json:"id"`
	After   uint64    `json:"after"`
	From    time.Time `json:"from"`
	Until   time.Time `json:"until"`
	Limit   int       `json:"limit"`
	Compare []string  `json:"compare"`
}
type historyRow struct {
	Sequence uint64    `json:"sequence"`
	At       time.Time `json:"at"`
	ID       string    `json:"id"`
	Topic    string    `json:"topic"`
	Client   string    `json:"client"`
	Matches  []bool    `json:"matches,omitempty"`
}

// query has no action executor or broker reference. Comparing rule predicates
// must not publish, contact connectors or mutate a device.
func (a *archive) query(q historyQuery) ([]historyRow, error) {
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.Limit < 1 || q.Limit > 500 || len(q.Compare) > 2 || q.After == ^uint64(0) {
		return nil, errors.New("invalid history query")
	}
	var filters []rules.SQLCondition
	for _, sql := range q.Compare {
		cond, err := rules.NewSimpleSQLParser().Parse(sql)
		if err != nil {
			return nil, err
		}
		filters = append(filters, cond)
	}
	rows := []historyRow{}
	err := a.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(events).Cursor()
		for k, v := c.Seek(sequenceKey(q.After + 1)); k != nil && len(rows) < q.Limit; k, v = c.Next() {
			var item historyEntry
			if err := json.Unmarshal(v, &item); err != nil {
				return err
			}
			p := item.Message
			if q.Topic != "" && q.Topic != p.Topic || q.ID != "" && q.ID != p.TraceID || q.Client != "" && q.Client != item.Client || item.At.Before(q.From) || !q.Until.IsZero() && !item.At.Before(q.Until) {
				continue
			}
			row := historyRow{Sequence: item.Sequence, At: item.At, ID: p.TraceID, Topic: p.Topic, Client: item.Client}
			headers := map[string]string{}
			for k, v := range p.UserProperties {
				headers[k] = string(v)
			}
			for _, f := range filters {
				ok, err := f.Evaluate(&rules.RuleContext{ClientID: item.Client, Topic: p.Topic, QoS: int(p.QoS), Payload: p.Payload, Timestamp: item.At, Headers: headers})
				if err != nil {
					return err
				}
				row.Matches = append(row.Matches, ok)
			}
			rows = append(rows, row)
		}
		return nil
	})
	return rows, err
}

func (b *Broker) RegisterHistory(mux *http.ServeMux) {
	if b.archive == nil {
		return
	}
	mux.HandleFunc("POST /api/v5/history/query", func(w http.ResponseWriter, r *http.Request) {
		var q historyQuery
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&q) != nil {
			http.Error(w, "invalid query", 400)
			return
		}
		rows, err := b.archive.query(q)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rows)
	})
	mux.HandleFunc("POST /api/v5/history/{seq}/replay", func(w http.ResponseWriter, r *http.Request) {
		seq, err := strconv.ParseUint(r.PathValue("seq"), 10, 64)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		var item historyEntry
		err = b.archive.db.View(func(tx *bolt.Tx) error { return json.Unmarshal(tx.Bucket(events).Get(sequenceKey(seq)), &item) })
		if err != nil {
			http.NotFound(w, r)
			return
		}
		b.replayTo(w, r, deliveryTrace{ID: item.Message.TraceID, Topic: item.Message.Topic, Replayable: true, publication: &item.Message})
	})
}
