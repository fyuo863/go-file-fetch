package downloader

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
)

const footerSize = 4096

type interval [2]int64

func (r interval) size() int64 { return r[1] - r[0] }

func coalesce(parts []interval) []interval {
	sort.Slice(parts, func(i, j int) bool { return parts[i][0] < parts[j][0] })
	out := parts[:0]
	for _, p := range parts {
		if len(out) > 0 && out[len(out)-1][1] == p[0] {
			out[len(out)-1][1] = p[1]
		} else {
			out = append(out, p)
		}
	}
	return out
}

// v2 records only missing ranges. Completed segments cost no footer space.
// Bind the checkpoint to the resource without storing signed URLs in plaintext.
type checkpoint struct {
	Version   int        `json:"version"`
	Key       string     `json:"key"`
	Total     int64      `json:"total_size"`
	Missing   []interval `json:"missing"`
	Remaining int64      `json:"remaining"`
}

func sourceKey(url, validator string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(url+"\x00"+validator)))
}

func remaining(parts []interval) int64 {
	var n int64
	for _, p := range parts {
		n += p.size()
	}
	return n
}

func writeFooter(f *os.File, total int64, key string, missing []interval) error {
	if missing == nil {
		missing = []interval{}
	}
	data, err := json.Marshal(checkpoint{2, key, total, missing, remaining(missing)})
	if err != nil {
		return err
	}
	var buf [footerSize]byte
	if len(data) > len(buf)-4 {
		return errors.New("检查点超过 4 KiB")
	}
	copy(buf[:], data)
	binary.BigEndian.PutUint32(buf[len(buf)-4:], uint32(len(data)))
	_, err = f.WriteAt(buf[:], total)
	return err
}

func validateCheckpoint(cp checkpoint, total int64, key string) ([]interval, error) {
	if cp.Version != 2 || cp.Total != total || cp.Key != key || cp.Missing == nil {
		return nil, errors.New("断点版本、下载源或文件大小不匹配")
	}
	var end int64
	for _, part := range cp.Missing {
		if part[0] < end || part[1] <= part[0] || part[1] > total {
			return nil, errors.New("断点区间越界或重叠")
		}
		end = part[1]
	}
	if remaining(cp.Missing) != cp.Remaining {
		return nil, errors.New("断点剩余长度不匹配")
	}
	return cp.Missing, nil
}

func readFooter(f *os.File, total int64, url, key string) ([]interval, error) {
	var buf [footerSize]byte
	if _, err := f.ReadAt(buf[:], total); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(buf[footerSize-4:])
	if n == 0 || n > footerSize-4 {
		return nil, errors.New("无效的断点长度")
	}
	var cp checkpoint
	if err := json.Unmarshal(buf[:n], &cp); err != nil {
		return nil, err
	}
	if cp.Total != total {
		return nil, errors.New("断点文件大小不匹配")
	}
	if cp.Version == 0 {
		return legacyMissing(buf[:n], total, url)
	}
	return validateCheckpoint(cp, total, key)
}

// The original inclusive-end layout could leave a one-byte gap on uneven
// division. Treat any gap as missing, even if both neighbours finished.
func legacyMissing(data []byte, total int64, url string) ([]interval, error) {
	var old struct {
		URL    string `json:"url"`
		Chunks []struct {
			Start   int64 `json:"start"`
			End     int64 `json:"end"`
			Current int64 `json:"current"`
		} `json:"chunks"`
	}
	if err := json.Unmarshal(data, &old); err != nil {
		return nil, err
	}
	if old.URL != url || len(old.Chunks) == 0 {
		return nil, errors.New("旧断点与当前下载源不匹配")
	}
	var end int64
	var missing []interval
	for _, c := range old.Chunks {
		if c.Start < 0 || c.Start < end || c.End < c.Start || c.End >= total || c.Current < c.Start || c.Current > c.End+1 {
			return nil, errors.New("旧断点区间无效")
		}
		if end < c.Start {
			missing = append(missing, interval{end, c.Start})
		}
		end = c.End + 1
		if c.Current < end {
			missing = append(missing, interval{c.Current, end})
		}
	}
	if end < total {
		missing = append(missing, interval{end, total})
	}
	return coalesce(missing), nil
}
