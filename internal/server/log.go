package server

import (
	"fmt"
	"sync"
)

// Log is an in-memory, thread-safe append-only log of records.
type Log struct {
	mu      sync.Mutex
	records []Record
}

func NewLog() *Log {
	return &Log{}
}

// Append adds a new record to the end of the log and returns its assigned offset.
func (c *Log) Append(record Record) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	record.Offset = uint64(len(c.records))
	c.records = append(c.records, record)
	return record.Offset, nil
}

// Read retrieves the record at the given offset, or returns ErrOffsetNotFound
// if the offset does not exist.
func (c *Log) Read(offset uint64) (Record, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if offset >= uint64(len(c.records)) {
		return Record{}, ErrOffsetNotFound
	}

	return c.records[offset], nil
}

type Record struct {
	Value  []byte `json:"value"`
	Offset uint64 `json:"offset"`
}

// ErrOffsetNotFound is returned when reading an offset outside the log's bounds.
var ErrOffsetNotFound = fmt.Errorf("offset not found")
