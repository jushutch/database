package hashindex

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"sync"
	"sync/atomic"
)

type Database struct {
	segments   atomic.Pointer[[]*Segment]
	segmentMu  sync.Mutex
	maxSegSize int64
}

type Segment struct {
	file   *os.File
	index  map[string]int64
	offset int64
	refs   atomic.Uint64
}

func (d *Database) Write(key string, value string) error {
	d.segmentMu.Lock()
	defer d.segmentMu.Unlock()
	segsPtr := d.segments.Load()
	if segsPtr == nil {
		// No segments exist yet, create the first one
		newSegment, err := os.Create("segment-0-file-name") // TODO: permissions, file name scheme
		if err != nil {
			return err
		}
		initialSegs := []*Segment{
			{
				file:   newSegment,
				index:  make(map[string]int64),
				offset: 0,
				refs:   atomic.Uint64{},
			},
		}
		d.segments.Store(&initialSegs)
		segsPtr = &initialSegs
	}

	segs := *segsPtr
	activeSeg := segs[0]
	if int64(len(value))+activeSeg.Length() > d.maxSegSize {
		newSegment, err := os.Create("new-segment-file-name") // TODO: permissions, file name scheme
		if err != nil {
			return err
		}
		newSegs := append([]*Segment{
			{
				file:   newSegment,
				index:  make(map[string]int64),
				offset: 0,
				refs:   atomic.Uint64{},
			},
		}, segs...)
		activeSeg = newSegs[0]
		d.segments.Store(&newSegs)
	}
	return activeSeg.Write(key, value)
}

func (d *Database) Read(key string) (string, error) {
	segs := d.segments.Load()
	if segs == nil {
		return "", os.ErrNotExist
	}
	for _, seg := range *segs {
		if value, err := seg.Read(key); err == nil {
			return value, nil
		}
	}
	return "", os.ErrNotExist
}

func (s *Segment) Write(key string, value string) error {
	if len(value) > math.MaxUint16 {
		return errors.New("value exceeds maximum size")
	}

	numBytes := uint16(len(value))
	err := binary.Write(s.file, binary.LittleEndian, numBytes)
	if err != nil {
		return err
	}

	n, err := s.file.WriteString(value)
	if err != nil {
		return err
	}
	err = s.file.Sync() // ensure data is flushed to disk
	if err != nil {
		return err
	}
	s.index[key] = s.offset
	s.offset += int64(n)
	return nil
}

func (s *Segment) Read(key string) (string, error) {
	if offset, ok := s.index[key]; ok {
		return s.read(offset)
	}
	return "", os.ErrNotExist
}

func (s *Segment) read(offset int64) (string, error) {
	lenBytes := 2
	b := make([]byte, lenBytes)
	n, err := s.file.ReadAt(b, offset)
	if err != nil {
		return "", err
	}

	var valueLen uint16
	err = binary.Read(bytes.NewReader(b), binary.LittleEndian, &valueLen)
	if err != nil {
		return "", err
	}
	b = make([]byte, valueLen)
	n, err = s.file.ReadAt(b, offset+int64(lenBytes))
	if err != nil {
		return "", err
	}
	if n != int(valueLen) {
		return "", errors.New("could not read full value")
	}
	return string(b[:n]), nil
}

func (s *Segment) IsFull() bool {
	return s.offset >= 1024*1024*1 // 1MB segment size
}

func (s *Segment) Length() int64 {
	return s.offset
}

func (d *Database) mergeWorker() {
	// check for segments to merge

	// if there are segments, begin the process of merging them in the background

	// the merging process should create a new file and perform the merge and compaction

	// once the merge is complete, remove the

}

func (d *Database) mergeSegments(seg1, seg2 *os.File) {
	// read from both segments, write to new segment, update hash index

}
