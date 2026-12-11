// Command bench measures LogKV and prints a markdown report.
//
//	go run ./bench                    # everything, with the default sizes
//	go run ./bench -only storage      # one section: storage, recovery, compaction, cluster, failover
//	go run ./bench -quick             # smaller sizes, for a fast sanity check
//	go run ./bench -out bench/results/results.md
//
// Every number printed is measured by this program on the machine running it.
// All cluster nodes run inside this one process and talk over localhost HTTP,
// so cluster numbers include real HTTP, JSON, fsync and Raft, but no real
// network latency.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"time"
)

type options struct {
	quick       bool
	clusterTime time.Duration
	clients     int
	failovers   int
}

func main() {
	only := flag.String("only", "", "run one section: storage, recovery, compaction, cluster, failover")
	quick := flag.Bool("quick", false, "use smaller sizes (a sanity check, not for reporting)")
	out := flag.String("out", "", "also write the report to this file")
	clusterTime := flag.Duration("cluster-time", 8*time.Second, "how long each cluster write run lasts")
	clients := flag.Int("clients", 32, "concurrent clients in the cluster write benchmark")
	failovers := flag.Int("failovers", 10, "leader kills measured per cluster size")
	flag.Parse()

	opts := options{quick: *quick, clusterTime: *clusterTime, clients: *clients, failovers: *failovers}
	if opts.quick {
		opts.clusterTime = 2 * time.Second
		opts.failovers = 3
	}

	var w io.Writer = os.Stdout
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			fatal(err)
		}
		defer f.Close()
		w = io.MultiWriter(os.Stdout, f)
	}

	sections := []struct {
		name string
		run  func(io.Writer, options) error
	}{
		{"storage", benchStorage},
		{"recovery", benchRecovery},
		{"compaction", benchCompaction},
		{"cluster", benchCluster},
		{"failover", benchFailover},
	}

	fmt.Fprintf(w, "# LogKV benchmark results\n\n")
	fmt.Fprintf(w, "- Run: %s\n- Go: %s, %s/%s, %d CPUs\n", time.Now().Format("2006-01-02 15:04 MST"), runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	if opts.quick {
		fmt.Fprintf(w, "- **Quick mode: sizes are reduced, do not quote these numbers.**\n")
	}
	fmt.Fprintln(w)

	ran := false
	for _, s := range sections {
		if *only != "" && *only != s.name {
			continue
		}
		ran = true
		fmt.Fprintf(os.Stderr, "running %s...\n", s.name)
		if err := s.run(w, opts); err != nil {
			fatal(fmt.Errorf("%s: %w", s.name, err))
		}
	}
	if !ran {
		fatal(fmt.Errorf("unknown section %q", *only))
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "bench:", err)
	os.Exit(1)
}

func table(w io.Writer, header ...string) {
	fmt.Fprintf(w, "| %s |\n|%s\n", strings.Join(header, " | "), strings.Repeat("---|", len(header)))
}

func row(w io.Writer, cells ...any) {
	parts := make([]string, len(cells))
	for i, c := range cells {
		parts[i] = fmt.Sprint(c)
	}
	fmt.Fprintf(w, "| %s |\n", strings.Join(parts, " | "))
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGT"[exp])
}
