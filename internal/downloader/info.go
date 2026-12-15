package downloader

import (
	"context"
	"fmt"
	"go-file-fetch/internal/config"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
)

func validator(resp *http.Response) string {
	tag := resp.Header.Get("ETag")
	if len(tag) >= 2 && strings.HasPrefix(tag, `"`) && strings.HasSuffix(tag, `"`) {
		return tag
	}
	if date := resp.Header.Get("Last-Modified"); date != "" {
		if _, err := http.ParseTime(date); err == nil {
			return date
		}
	}
	return ""
}

func HandleInfo(ctx context.Context) error {
	config.UI.Validator = ""
	resp, err := request(ctx, &interval{0, 1})
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	src := config.UI
	src.Validator = validator(resp)
	src.AcceptRanges = false
	switch resp.StatusCode {
	case http.StatusPartialContent:
		raw, ok := strings.CutPrefix(resp.Header.Get("Content-Range"), "bytes 0-0/")
		size, err := strconv.ParseInt(raw, 10, 64)
		if !ok || err != nil || size <= 0 {
			return fmt.Errorf("无效 Content-Range: %s", raw)
		}
		src.Size = size
		src.AcceptRanges = src.Validator != ""
	case http.StatusOK:
		src.Size = resp.ContentLength
	case http.StatusRequestedRangeNotSatisfiable:
		if resp.Header.Get("Content-Range") != "bytes */0" {
			return fmt.Errorf("HTTP %s", resp.Status)
		}
		src.Size = 0
	default:
		return fmt.Errorf("HTTP %s", resp.Status)
	}
	getFileName(resp)
	return nil
}

func getFileName(resp *http.Response) {
	// 🔧 修复：trim 掉命令行残留的双引号，防止污染文件名
	config.UI.Url = strings.Trim(config.UI.Url, "\"")

	// 1. 优先尝试从 Header 获取 (最准确，因为带后缀)
	contentDisposition := resp.Header.Get("Content-Disposition")
	if contentDisposition != "" {
		parts := strings.Split(contentDisposition, "filename=")
		if len(parts) > 1 {
			name := strings.Trim(parts[1], "\"")

			// 尝试对 Header 里的名称进行 Unescape
			if decodedName, err := url.QueryUnescape(name); err == nil {
				config.UI.FileName = decodedName
			} else {
				config.UI.FileName = name
			}

			// 核心：既然从 Header 拿到了，就直接结束函数，不要让后面的 URL 逻辑覆盖它！
			if config.UI.FileName != "" {
				return
			}
		}
	}

	// 2. 如果 Header 没提供，再从 URL 路径提取
	u, err := url.Parse(config.UI.Url)
	var rawFileName string
	if err == nil {
		rawFileName = path.Base(u.Path)
	} else {
		rawFileName = path.Base(config.UI.Url)
	}

	// 将路径中的 %20 等字符转换为正常文本
	decodedName, err := url.PathUnescape(rawFileName)
	if err != nil {
		config.UI.FileName = rawFileName
	} else {
		config.UI.FileName = decodedName
	}

	// 3. 兜底保护：如果捞出来的名字为空或者是点（比如根目录），给个默认名
	if config.UI.FileName == "" || config.UI.FileName == "." {
		config.UI.FileName = "downloaded_file.bin"
	}
}
