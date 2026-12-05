// Package index keeps an id -> partition/offset index of Kafka topics.
package index

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"go.etcd.io/bbolt"
	bberrors "go.etcd.io/bbolt/errors"
)

type Position struct {
	Partition         int32
	Offset, Timestamp int64
}

type Entry struct {
	ID string
	Position
}

// Meta describes what a topic's index was built from.
type Meta struct {
	TopicID string `json:"topic_id"`
	Field   string `json:"field"`
	Indexed int64  `json:"indexed"`
	Skipped int64  `json:"skipped"`
}

type Store struct {
	db *bbolt.DB
}

var (
	entriesBucket = []byte("entries") // id 0x00 partition offset -> timestamp
	offsetsBucket = []byte("offsets") // partition -> next offset
	metaBucket    = []byte("meta")
	metaKey       = []byte("meta")
)

const suffix = 1 + 4 + 8 // separator, partition, offset

// Open opens dir/index.db. Only one process can hold it.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "index.db")
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: 2 * time.Second})
	if errors.Is(err, bberrors.ErrTimeout) {
		return nil, fmt.Errorf("%s is locked: is another kg serve already running?", path)
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// Size is the size of the database file in bytes.
func (s *Store) Size() int64 {
	info, err := os.Stat(s.db.Path())
	if err != nil {
		return 0
	}
	return info.Size()
}

type topicTx struct {
	entries, offsets, meta *bbolt.Bucket
}

func (t topicTx) load() (m Meta) {
	if b := t.meta.Get(metaKey); b != nil {
		_ = json.Unmarshal(b, &m)
	}
	return m
}

func (t topicTx) save(m Meta) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return t.meta.Put(metaKey, b)
}

func (s *Store) update(topic string, fn func(topicTx) error) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		root, err := tx.CreateBucketIfNotExists([]byte("t:" + topic))
		if err != nil {
			return err
		}
		var t topicTx
		if t.entries, err = root.CreateBucketIfNotExists(entriesBucket); err != nil {
			return err
		}
		if t.offsets, err = root.CreateBucketIfNotExists(offsetsBucket); err != nil {
			return err
		}
		if t.meta, err = root.CreateBucketIfNotExists(metaBucket); err != nil {
			return err
		}
		return fn(t)
	})
}

// view calls fn only if the topic has an index.
func (s *Store) view(topic string, fn func(topicTx) error) error {
	return s.db.View(func(tx *bbolt.Tx) error {
		root := tx.Bucket([]byte("t:" + topic))
		if root == nil {
			return nil
		}
		return fn(topicTx{root.Bucket(entriesBucket), root.Bucket(offsetsBucket), root.Bucket(metaBucket)})
	})
}

func entryKey(id string, p Position) []byte {
	k := make([]byte, 0, len(id)+suffix)
	k = append(append(k, id...), 0)
	k = binary.BigEndian.AppendUint32(k, uint32(p.Partition))
	return binary.BigEndian.AppendUint64(k, uint64(p.Offset))
}

func keyPosition(k []byte) (partition int32, offset int64) {
	tail := k[len(k)-12:]
	return int32(binary.BigEndian.Uint32(tail)), int64(binary.BigEndian.Uint64(tail[4:]))
}

func partitionKey(p int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(p)) }

// Put stores entries and the partition's next offset in one transaction, so a
// restart resumes exactly where the stored entries end.
func (s *Store) Put(topic string, partition int32, next int64, entries []Entry, skipped int) error {
	return s.update(topic, func(t topicTx) error {
		m := t.load()
		for _, e := range entries {
			k := entryKey(e.ID, e.Position)
			if t.entries.Get(k) == nil {
				m.Indexed++
			}
			if err := t.entries.Put(k, binary.BigEndian.AppendUint64(nil, uint64(e.Timestamp))); err != nil {
				return err
			}
		}
		m.Skipped += int64(skipped)
		if err := t.offsets.Put(partitionKey(partition), binary.BigEndian.AppendUint64(nil, uint64(next))); err != nil {
			return err
		}
		return t.save(m)
	})
}

// Lookup returns every position of id, newest first.
func (s *Store) Lookup(topic, id string) ([]Position, error) {
	var out []Position
	err := s.view(topic, func(t topicTx) error {
		prefix := append([]byte(id), 0)
		c := t.entries.Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			if len(k) != len(id)+suffix {
				continue // a longer id that contains a zero byte
			}
			p, off := keyPosition(k)
			out = append(out, Position{p, off, int64(binary.BigEndian.Uint64(v))})
		}
		return nil
	})
	sort.Slice(out, func(i, j int) bool {
		if out[i].Timestamp != out[j].Timestamp {
			return out[i].Timestamp > out[j].Timestamp
		}
		return out[i].Offset > out[j].Offset
	})
	return out, err
}

// Next returns the first unindexed offset of every indexed partition.
func (s *Store) Next(topic string) (map[int32]int64, error) {
	out := map[int32]int64{}
	err := s.view(topic, func(t topicTx) error {
		return t.offsets.ForEach(func(k, v []byte) error {
			out[int32(binary.BigEndian.Uint32(k))] = int64(binary.BigEndian.Uint64(v))
			return nil
		})
	})
	return out, err
}

func (s *Store) Delete(topic, id string, p Position) error {
	return s.update(topic, func(t topicTx) error {
		k := entryKey(id, p)
		if t.entries.Get(k) == nil {
			return nil
		}
		m := t.load()
		m.Indexed--
		if err := t.entries.Delete(k); err != nil {
			return err
		}
		return t.save(m)
	})
}

// Prune drops entries that retention has removed from the topic.
func (s *Store) Prune(topic string, logStart map[int32]int64) (int, error) {
	var stale [][]byte
	err := s.view(topic, func(t topicTx) error {
		return t.entries.ForEach(func(k, _ []byte) error {
			if p, off := keyPosition(k); off < logStart[p] {
				stale = append(stale, bytes.Clone(k))
			}
			return nil
		})
	})
	if err != nil || len(stale) == 0 {
		return 0, err
	}
	err = s.update(topic, func(t topicTx) error {
		m := t.load()
		for _, k := range stale {
			if t.entries.Get(k) == nil {
				continue
			}
			if err := t.entries.Delete(k); err != nil {
				return err
			}
			m.Indexed--
		}
		return t.save(m)
	})
	return len(stale), err
}

func (s *Store) Meta(topic string) (Meta, error) {
	var m Meta
	err := s.view(topic, func(t topicTx) error { m = t.load(); return nil })
	return m, err
}

// Reset empties a topic's index and records what it will be built from.
func (s *Store) Reset(topic string, m Meta) error {
	err := s.db.Update(func(tx *bbolt.Tx) error {
		err := tx.DeleteBucket([]byte("t:" + topic))
		if errors.Is(err, bberrors.ErrBucketNotFound) {
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	return s.update(topic, func(t topicTx) error { return t.save(m) })
}
