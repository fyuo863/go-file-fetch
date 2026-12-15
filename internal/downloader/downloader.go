package downloader

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go-file-fetch/internal/config"
)

type Options struct {
	Threads int
	Control string
	Output  string
	SHA256  string
	Retries int
	Timeout time.Duration
}

func Download(ctx context.Context, opts Options) error {
	if opts.Threads < 1 || opts.Threads > MaxThreads || opts.Retries < 0 || opts.Retries > 10 || opts.Timeout < 0 {
		return errors.New("请检查并发数 (1-16)、重试次数 (0-10) 和超时设置")
	}
	if opts.SHA256 != "" {
		if digest, err := hex.DecodeString(opts.SHA256); err != nil || len(digest) != sha256.Size {
			return errors.New("SHA-256 格式错误")
		}
	}
	HandlerInit()
	defer Client.HTTPClient.CloseIdleConnections()
	if err := retry(ctx, opts.Retries, func() error { return HandleInfo(ctx) }); err != nil {
		return err
	}
	src := config.UI
	target := opts.Output
	if target == "" {
		name := strings.TrimSpace(strings.Map(func(r rune) rune {
			if r < 32 || strings.ContainsRune(`\/:*?"<>|`, r) {
				return -1
			}
			return r
		}, src.FileName))
		if name == "" || name == "." || name == ".." {
			return errors.New("无效文件名，请指定 --output")
		}
		target = filepath.Join(src.DownloadDir, name)
	}
	target, err := filepath.Abs(target)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
		return err
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		return fmt.Errorf("目标已存在或不可访问: %s", target)
	}
	tmp := target + ".tmp"
	unlock, err := lockTarget(tmp + ".lock")
	if err != nil {
		return fmt.Errorf("无法锁定下载目标: %w", err)
	}
	defer unlock()
	if _, err := os.Lstat(tmp + ".meta"); !os.IsNotExist(err) {
		return errors.New("目标含有其他版本的 .tmp.meta 断点，请用原下载器续传")
	}
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err = transfer(ctx, f, opts); err != nil {
		return errors.Join(err, f.Close())
	}
	if err = f.Close(); err != nil {
		return err
	}
	// Publishing via a hard link guarantees another writer's destination is never overwritten.
	if err = os.Link(tmp, target); err != nil {
		return err
	}
	if err = os.Remove(tmp); err != nil {
		fmt.Fprintln(os.Stderr, "临时文件清理失败", err)
	}
	fmt.Println(target)
	return nil
}

func transfer(ctx context.Context, f *os.File, opts Options) error {
	src := config.UI
	st, err := f.Stat()
	if err != nil {
		return err
	}
	ranged := src.AcceptRanges && src.Size > 0
	if src.Size > math.MaxInt64-footerSize {
		return errors.New("文件太大")
	}
	size := src.Size
	if ranged {
		key := sourceKey(src.Url, src.Validator)
		missing := []interval{{0, size}}
		if st.Size() != 0 {
			if st.Size() != size+footerSize {
				return errors.New("临时文件大小不匹配，保留原文件")
			}
			missing, err = readFooter(f, size, src.Url, key)
			if err != nil {
				return err
			}
			fmt.Fprintln(os.Stderr, "恢复已有下载进度")
		} else if err = f.Truncate(size + footerSize); err != nil {
			return err
		}
		if err = writeFooter(f, size, key, missing); err != nil {
			return err
		}
		s := scheduler{pending: missing, limit: opts.Threads, control: opts.Control}
		progress := newProgress(size - remaining(missing))
		save := func(left []interval) error {
			progress(size-remaining(left), size, len(s.active), s.limit)
			return writeFooter(f, size, key, left)
		}
		err = s.run(ctx, func(ctx context.Context, job *span) error {
			return retry(ctx, opts.Retries, func() error { return fetchRange(ctx, f, job) })
		}, save)
	} else {
		if st.Size() != 0 {
			return errors.New("服务器不支持分片，已有临时文件，请指定新目标")
		}
		err = retry(ctx, opts.Retries, func() error {
			if e := f.Truncate(0); e != nil {
				return e
			}
			return stream(ctx, f)
		})
		if err == nil {
			st, err = f.Stat()
			if err == nil {
				size = st.Size()
			}
		}
	}
	if err != nil {
		return err
	}
	if opts.SHA256 != "" {
		hash := sha256.New()
		if _, err = io.CopyN(hash, io.NewSectionReader(f, 0, size), size); err != nil {
			return err
		}
		if !strings.EqualFold(hex.EncodeToString(hash.Sum(nil)), opts.SHA256) {
			return errors.New("SHA-256 不匹配，已保留临时文件")
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return f.Truncate(size)
}

func newProgress(initial int64) func(int64, int64, int, int) {
	started := time.Now()
	last := started
	return func(n, total int64, active, limit int) {
		if time.Since(last) < time.Second {
			return
		}
		last = time.Now()
		speed := float64(n-initial) / last.Sub(started).Seconds()
		line := fmt.Sprintf("已接收 %d B", n)
		if total > 0 {
			line += fmt.Sprintf(" / %d B (%.1f%%)", total, 100*float64(n)/float64(total))
			if speed > 0 {
				line += fmt.Sprintf("，剩余约 %.0fs", float64(total-n)/speed)
			}
		}
		fmt.Fprintf(os.Stderr, "%s，%.2f MiB/s，并发 %d/%d\n", line, speed/(1<<20), active, limit)
	}
}

type transient struct{ error }

func (e transient) Unwrap() error { return e.error }

func retry(ctx context.Context, retries int, attempt func() error) error {
	for i := 0; ; i++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := attempt()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var temporary transient
		if i >= retries || !errors.As(err, &temporary) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond << min(i, 4)):
		}
	}
}

func request(ctx context.Context, part *interval) (*http.Response, error) {
	src := config.UI
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src.Url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", src.UserHeaders.UserAgent)
	req.Header.Set("Sec-CH-UA", src.UserHeaders.SecChUa)
	req.Header.Set("Sec-CH-UA-Mobile", src.UserHeaders.SecChUaMobile)
	req.Header.Set("Sec-CH-UA-Platform", src.UserHeaders.SecChUaPlatform)
	req.Header.Set("Accept-Encoding", "identity")
	if part != nil {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", part[0], part[1]-1))
		if src.Validator != "" {
			req.Header.Set("If-Range", src.Validator)
		}
	}
	resp, err := Client.HTTPClient.Do(req)
	if err != nil {
		return nil, transient{err}
	}
	if resp.StatusCode == 408 || resp.StatusCode == 429 || resp.StatusCode >= 500 {
		_ = resp.Body.Close()
		return nil, transient{fmt.Errorf("HTTP %s", resp.Status)}
	}
	return resp, nil
}

func fetchRange(ctx context.Context, f io.WriterAt, job *span) error {
	part := job.remaining()
	resp, err := request(ctx, &part)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	expected := fmt.Sprintf("bytes %d-%d/%d", part[0], part[1]-1, config.UI.Size)
	if resp.StatusCode != http.StatusPartialContent || resp.Header.Get("Content-Range") != expected || (resp.ContentLength >= 0 && resp.ContentLength != part.size()) {
		return fmt.Errorf("分片响应不匹配，期望 %s，收到 %s %s", expected, resp.Status, resp.Header.Get("Content-Range"))
	}
	if v := validator(resp); v != "" && config.UI.Validator != "" && v != config.UI.Validator {
		return errors.New("下载源版本已改变")
	}
	buf := make([]byte, 32<<10)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			done, err := job.write(f, buf[:n])
			if err != nil || done {
				return err
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				readErr = io.ErrUnexpectedEOF
			}
			return transient{readErr}
		}
	}
}

func stream(ctx context.Context, f *os.File) error {
	resp, err := request(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %s", resp.Status)
	}
	progress := newProgress(0)
	var offset int64
	buf := make([]byte, 32<<10)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, err := f.WriteAt(buf[:n], offset); err != nil {
				return err
			}
			offset += int64(n)
			progress(offset, config.UI.Size, 1, 1)
		}
		if readErr == io.EOF && (config.UI.Size < 0 || offset == config.UI.Size) {
			return nil
		}
		if readErr != nil {
			return transient{readErr}
		}
	}
}
