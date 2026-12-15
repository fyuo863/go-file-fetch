package downloader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const MaxThreads = 16
const minSplit = 128 << 10

// The coordinator owns pending and active. A worker shares only its own
// remaining interval with the coordinator. All ranges are half-open.
type scheduler struct {
	pending []interval
	active  map[*span]struct{}
	limit   int
	control string
}

type span struct {
	mu       sync.Mutex
	left     interval
	cancel   context.CancelFunc
	retiring bool // coordinator only
}

func (s *span) remaining() interval {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.left
}

// A request can have buffered data past its newly shortened boundary.
// Truncate before writing and advance only by the committed byte count.
func (s *span) write(f io.WriterAt, data []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data = data[:min(int64(len(data)), s.left.size())]
	n, err := f.WriteAt(data, s.left[0])
	s.left[0] += int64(n)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return s.left.size() == 0, err
}

func (s *scheduler) missing() []interval {
	left := append([]interval(nil), s.pending...)
	for job := range s.active {
		if part := job.remaining(); part.size() > 0 {
			left = append(left, part)
		}
	}
	return coalesce(left)
}

// Partition queued work before dispatch so initial HTTP requests are disjoint.
// Once the queue empties a free slot can take half of a running request's tail.
func (s *scheduler) next() (interval, bool) {
	if len(s.pending) > 0 {
		for len(s.active)+len(s.pending) < s.limit {
			largest := 0
			for i, part := range s.pending {
				if part.size() > s.pending[largest].size() {
					largest = i
				}
			}
			part := &s.pending[largest]
			if part.size() < 2*minSplit {
				break
			}
			mid := part[0] + part.size()/2
			tail := interval{mid, part[1]}
			part[1] = mid
			s.pending = append(s.pending, tail)
		}
		part := s.pending[0]
		s.pending = s.pending[1:]
		return part, true
	}
	var donor *span
	var largest int64
	for job := range s.active {
		if n := job.remaining().size(); !job.retiring && n > largest {
			donor, largest = job, n
		}
	}
	if donor == nil {
		return interval{}, false
	}
	donor.mu.Lock()
	defer donor.mu.Unlock()
	if donor.left.size() < 2*minSplit {
		return interval{}, false
	}
	mid := donor.left[0] + donor.left.size()/2
	tail := interval{mid, donor.left[1]}
	donor.left[1] = mid
	return tail, true
}

func (s *scheduler) resize() {
	if s.control == "" {
		return
	}
	info, err := os.Stat(s.control)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 32 {
		return
	}
	data, err := os.ReadFile(s.control)
	if err != nil {
		return
	}
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(string(data), "\ufeff")))
	if err != nil || n < 1 || n > MaxThreads || n == s.limit {
		return
	}
	s.limit = n
	fmt.Fprintf(os.Stderr, "目标并发已调整为 %d\n", n)
	keep := n
	for job := range s.active {
		if job.retiring {
			continue
		}
		if keep > 0 {
			keep--
			continue
		}
		job.retiring = true
		job.cancel()
	}
}

type result struct {
	job *span
	err error
}

func (s *scheduler) run(ctx context.Context, fetch func(context.Context, *span) error, save func([]interval) error) (err error) {
	s.active = make(map[*span]struct{})
	results := make(chan result, MaxThreads)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	// Drain all writers before the final snapshot and before file.Close.
	defer func() {
		for job := range s.active {
			job.cancel()
		}
		for range len(s.active) {
			<-results
		}
		err = errors.Join(err, save(s.missing()))
	}()
	s.resize()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for len(s.active) < s.limit {
			part, ok := s.next()
			if !ok {
				break
			}
			child, cancel := context.WithCancel(ctx)
			job := &span{left: part, cancel: cancel}
			s.active[job] = struct{}{}
			go func() { results <- result{job, fetch(child, job)} }()
		}
		if len(s.active) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			s.resize()
			if err := save(s.missing()); err != nil {
				return err
			}
		case res := <-results:
			job := res.job
			job.cancel()
			delete(s.active, job)
			left := job.remaining()
			if left.size() > 0 {
				s.pending = append(s.pending, left)
			}
			if job.retiring && errors.Is(res.err, context.Canceled) {
				continue
			}
			if res.err != nil {
				return res.err
			}
			if left.size() > 0 {
				return io.ErrUnexpectedEOF
			}
		}
	}
}
