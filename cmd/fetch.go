package cmd

import (
	"context"
	"os"
	"os/signal"
	"strings"

	"github.com/spf13/cobra"
	"go-file-fetch/internal/config"
	"go-file-fetch/internal/downloader"
	"go-file-fetch/pkg/log"
)

func init() {
	log.LogSetting()
	var opts downloader.Options
	var dir string
	fetch := &cobra.Command{
		Use:          "fetch [url]",
		Short:        "通过 URL 下载文件",
		Args:         cobra.ExactArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			if opts.Timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
				defer cancel()
			}
			config.ConfigInit(strings.Trim(args[0], "\"' \t\r\n"), opts.Threads, dir)
			return downloader.Download(ctx, opts)
		},
	}
	flags := fetch.Flags()
	flags.IntVarP(&opts.Threads, "threads", "t", 4, "初始并发数 (1-16)")
	flags.StringVar(&opts.Control, "threads-file", "", "运行时读取目标并发数的文件 (1-16)")
	flags.StringVarP(&dir, "dir", "d", ".", "下载保存目录")
	flags.StringVarP(&opts.Output, "output", "o", "", "完整输出路径")
	flags.StringVar(&opts.SHA256, "sha256", "", "预期 SHA-256")
	flags.IntVar(&opts.Retries, "retries", 3, "临时下载错误重试次数 (0-10)")
	flags.DurationVar(&opts.Timeout, "timeout", 0, "下载总时限，例如 2h")
	rootCmd.AddCommand(fetch)
}
