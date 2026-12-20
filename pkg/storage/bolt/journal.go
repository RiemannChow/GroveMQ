package bolt

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/turtacn/grovemq/pkg/storage"
	bolt "go.etcd.io/bbolt"
)

// A separate bucket keeps node-local log entries out of replicated snapshots.
// bbolt commits the log synchronously before AppendSessionLog returns.
var walBucket = []byte("session-wal-v1")

func (s *BoltStore) AppendSessionLog(key string, data []byte) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(bucket).Get([]byte(key)) == nil {
			return storage.ErrNotFound
		}
		root, err := tx.CreateBucketIfNotExists(walBucket)
		if err != nil {
			return err
		}
		log, err := root.CreateBucketIfNotExists([]byte(key))
		if err != nil {
			return err
		}
		n, err := log.NextSequence()
		if err != nil {
			return err
		}
		return log.Put(binary.BigEndian.AppendUint64(nil, n), data)
	})
}

func (s *BoltStore) ReplaySessionLog(key string, apply func([]byte) error) error {
	return s.db.View(func(tx *bolt.Tx) error {
		root := tx.Bucket(walBucket)
		if root == nil {
			return nil
		}
		log := root.Bucket([]byte(key))
		if log == nil {
			return nil
		}
		var n uint64
		err := log.ForEach(func(k, v []byte) error {
			n++
			if len(k) != 8 || binary.BigEndian.Uint64(k) != n {
				return fmt.Errorf("out of sequence at entry %d", n)
			}
			return apply(v)
		})
		if err == nil && n != log.Sequence() {
			return errors.New("incomplete session log")
		}
		return err
	})
}

func clearSessionLog(tx *bolt.Tx, key string) error {
	root := tx.Bucket(walBucket)
	if root == nil || root.Bucket([]byte(key)) == nil {
		return nil
	}
	return root.DeleteBucket([]byte(key))
}

// A remote snapshot must never truncate uncheckpointed local deliveries.
func (s *BoltStore) ApplySessionReplica(key string, data []byte, deleted bool) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		if root := tx.Bucket(walBucket); root != nil && root.Bucket([]byte(key)) != nil {
			return errors.New("local session has uncheckpointed changes")
		}
		if deleted {
			return tx.Bucket(bucket).Delete([]byte(key))
		}
		return tx.Bucket(bucket).Put([]byte(key), data)
	})
}
