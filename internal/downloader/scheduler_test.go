package downloader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-file-fetch/internal/config"
)

func fixture(t *testing.T, size int, handle func(http.ResponseWriter, *http.Request, interval) bool) ([]byte, Options) {
	t.Helper()
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*23 + i/251)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil || start < 0 || start > end || end >= int64(size) {
			t.Errorf("invalid request %q", r.Header.Get("Range"))
			w.WriteHeader(416)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.Header().Set("Content-Length", fmt.Sprint(end-start+1))
		if r.Header.Get("If-Range") != "" && handle != nil && handle(w, r, interval{start, end + 1}) {
			return
		}
		w.WriteHeader(206)
		_, _ = w.Write(data[start : end+1])
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	config.ConfigInit(srv.URL+"/file", 4, dir)
	return data, Options{Threads: 4, Control: filepath.Join(dir, "limit"), Output: filepath.Join(dir, "out"), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
}

func checkFile(t *testing.T, opts Options, data []byte) {
	t.Helper()
	got, err := os.ReadFile(opts.Output)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("output differs, size %d, err %v", len(got), err)
	}
}

func TestIdleWorkerStealsTail(t *testing.T) {
	const size = 4 << 20
	stolen := make(chan struct{})
	var once sync.Once
	data, opts := fixture(t, size, func(_ http.ResponseWriter, r *http.Request, p interval) bool {
		if p[0] == 0 {
			select {
			case <-stolen:
			case <-r.Context().Done():
				return true
			}
		} else if p[0] < size/2 {
			t.Logf("second worker took range %d-%d", p[0], p[1]-1)
			once.Do(func() { close(stolen) })
		}
		return false
	})
	opts.Threads = 2
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := Download(ctx, opts); err != nil {
		t.Fatal(err)
	}
	checkFile(t, opts, data)
}

func TestFailedRangeResumeAtNewLimit(t *testing.T) {
	var failed atomic.Bool
	var sent atomic.Int64
	data, opts := fixture(t, 4<<20+17, func(w http.ResponseWriter, _ *http.Request, p interval) bool {
		if p[0] == 0 && failed.CompareAndSwap(false, true) {
			w.WriteHeader(206)
			_, _ = w.Write(make([]byte, 1)) // byte zero is 0
			return true
		}
		if failed.Load() && p[0] == 0 {
			t.Error("resumed a committed byte")
		}
		sent.Add(p.size())
		return false
	})
	if err := Download(t.Context(), opts); err == nil {
		t.Fatal("truncated response accepted")
	}
	if _, err := os.Stat(opts.Output); !os.IsNotExist(err) {
		t.Fatal("incomplete file published")
	}
	opts.Threads = 16
	if err := Download(t.Context(), opts); err != nil {
		t.Fatal(err)
	}
	checkFile(t, opts, data)
	if sent.Load() == 0 {
		t.Fatal("missing ranges were skipped")
	}
}

func TestFooterMigration(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "legacy")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var buf [footerSize]byte
	n := copy(buf[:], `{"url":"old","total_size":11,"chunks":[{"start":0,"end":1,"current":2},{"start":2,"end":3,"current":3},{"start":5,"end":6,"current":7},{"start":8,"end":10,"current":10}]}`)
	binary.BigEndian.PutUint32(buf[footerSize-4:], uint32(n))
	if _, err := f.WriteAt(buf[:], 11); err != nil {
		t.Fatal(err)
	}
	want := []interval{{3, 5}, {7, 8}, {10, 11}}
	for i := 0; i < 2; i++ {
		got, err := readFooter(f, 11, "old", "key")
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %v, err %v", got, err)
		}
		if err := writeFooter(f, 11, "key", got); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := readFooter(f, 11, "old", "other"); err == nil {
		t.Fatal("changed resource accepted")
	}
	if err := writeFooter(f, 11, "key", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := readFooter(f, 11, "old", "key"); err != nil || len(got) != 0 {
		t.Fatalf("finished footer %v %v", got, err)
	}
}

func TestRejectIgnoredRange(t *testing.T) {
	_, opts := fixture(t, 1<<20, func(w http.ResponseWriter, _ *http.Request, _ interval) bool { w.WriteHeader(200); return true })
	if err := Download(t.Context(), opts); err == nil || !strings.Contains(err.Error(), "分片响应") {
		t.Fatalf("unexpected result %v", err)
	}
	if _, err := os.Stat(opts.Output); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("invalid output published")
	}
}

func TestStreamFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte("stream"))
	}))
	defer srv.Close()
	dir := t.TempDir()
	config.ConfigInit(srv.URL, 16, dir)
	opts := Options{Output: filepath.Join(dir, "stream"), Threads: 16}
	if err := Download(t.Context(), opts); err != nil {
		t.Fatal(err)
	}
	checkFile(t, opts, []byte("stream"))
}

func TestLiveResize(t *testing.T) {
	var active atomic.Int32
	release := make(chan struct{})
	data, opts := fixture(t, 8<<20+37, func(w http.ResponseWriter, r *http.Request, p interval) bool {
		active.Add(1)
		defer active.Add(-1)
		select {
		case <-release:
			return false
		case <-r.Context().Done():
			return true
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	finished := make(chan struct{})
	var downloadErr error
	go func() {
		defer close(finished)
		downloadErr = Download(ctx, opts)
	}()
	defer func() { cancel(); <-finished }()
	waitFor := func(n int32) {
		t.Helper()
		for active.Load() != n {
			select {
			case <-ctx.Done():
				t.Fatalf("expected %d concurrent transfers, got %d", n, active.Load())
			case <-finished:
				t.Fatalf("early exit: %v", downloadErr)
			case <-time.After(10 * time.Millisecond):
			}
		}
		t.Logf("simultaneous transfers: %d", n)
	}
	waitFor(4)
	for _, n := range []int32{16, 4} {
		if err := os.WriteFile(opts.Control, fmt.Appendf(nil, "%d\n", n), 0600); err != nil {
			t.Fatal(err)
		}
		waitFor(n)
	}
	close(release)
	<-finished
	if downloadErr != nil {
		t.Fatal(downloadErr)
	}
	checkFile(t, opts, data)
	if got, err := os.ReadFile(opts.Control); err != nil || string(got) != "4\n" {
		t.Fatal("control file modified by downloader")
	}
}

func TestInFlightWriteClippedToStolenBoundary(t *testing.T) {
	job := &span{left: interval{7, 7 + 2*minSplit}}
	s := scheduler{active: map[*span]struct{}{job: {}}, limit: 2}
	tail, ok := s.next()
	if !ok || tail != (interval{7 + minSplit, 7 + 2*minSplit}) {
		t.Fatalf("stolen tail %v", tail)
	}
	file, err := os.CreateTemp(t.TempDir(), "partial")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	if _, err := file.WriteAt([]byte{99}, tail[0]); err != nil {
		t.Fatal(err)
	}
	done, err := job.write(file, make([]byte, 2*minSplit))
	if !done || err != nil {
		t.Fatalf("write: done=%v err=%v", done, err)
	}
	var marker [1]byte
	if _, err := file.ReadAt(marker[:], tail[0]); err != nil || marker[0] != 99 {
		t.Fatal("donor overwrote the transferred tail")
	}
}

func TestThreadControlValidation(t *testing.T) {
	s := scheduler{limit: 4, control: filepath.Join(t.TempDir(), "limit")}
	for _, value := range []string{"", "0", "17", "NaN", "-1"} {
		if err := os.WriteFile(s.control, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		s.resize()
		if s.limit != 4 {
			t.Fatalf("changed concurrency on %q", value)
		}
	}
}

func TestCanceledJobPreservesAllMissingBytes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := scheduler{limit: 4, pending: []interval{{0, 4 << 20}}}
	var saved []interval
	var started atomic.Int32
	err := s.run(ctx, func(ctx context.Context, job *span) error {
		job.mu.Lock()
		job.left[0] += 17
		job.mu.Unlock()
		if started.Add(1) == 4 {
			cancel()
		}
		<-ctx.Done()
		return ctx.Err()
	}, func(left []interval) error { saved = left; return nil })
	if !errors.Is(err, context.Canceled) || len(saved) != 4 || remaining(saved) != (4<<20)-4*17 {
		t.Fatalf("error=%v saved=%v", err, saved)
	}
}
