package main

import (
	"context"
	"fmt"
	"io"
	"os"
)

// openSpoolBatch counts records with fixed-size I/O buffers, then leaves the file
// open for a section reader to stream to ClickHouse. A restored or manually
// combined spool file must not become an allocation proportional to file size.
// Count before sending so an early HTTP 400 still accounts for the entire batch.
func openSpoolBatch(path string, stop <-chan struct{}) (*os.File, int64, int64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, 0, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, 0, fmt.Errorf("spool entry is not a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, 0, err
	}
	counter := spoolRowCounter{stop: stop}
	size, err := io.Copy(&counter, f)
	if err != nil {
		_ = f.Close()
		return nil, 0, 0, err
	}
	if counter.inRow {
		counter.rows++
	}
	return f, counter.rows, size, nil
}

type spoolRowCounter struct {
	stop  <-chan struct{}
	rows  int64
	inRow bool
}

func (c *spoolRowCounter) Write(p []byte) (int, error) {
	select {
	case <-c.stop:
		return 0, context.Canceled
	default:
	}
	for _, b := range p {
		switch b {
		case '\n':
			if c.inRow {
				c.rows++
				c.inRow = false
			}
		case ' ', '\t', '\r':
		default:
			c.inRow = true
		}
	}
	return len(p), nil
}
