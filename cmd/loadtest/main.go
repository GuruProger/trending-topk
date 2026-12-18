package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

type loadConfig struct {
	url          string
	duration     time.Duration
	concurrency  int
	rate         int
	timeout      time.Duration
	maxErrorRate float64
}

func (c *loadConfig) validate() error {
	u, err := url.ParseRequestURI(c.url)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("некорректный URL %q: нужен http(s) URL", c.url)
	}
	if c.duration <= 0 {
		return errors.New("duration должна быть положительной")
	}
	if c.concurrency < 1 {
		return errors.New("concurrency должна быть >= 1")
	}
	if c.rate < 0 {
		return errors.New("rate не может быть отрицательным")
	}
	if c.timeout <= 0 {
		return errors.New("timeout должен быть положительным")
	}
	if c.maxErrorRate < 0 || c.maxErrorRate > 1 {
		return errors.New("max-error-rate должен быть в диапазоне 0..1")
	}
	return nil
}

type loadResult struct {
	total     int
	failed    int
	statuses  map[int]int
	latencies []time.Duration
	elapsed   time.Duration
}

func (r *loadResult) errorRate() float64 {
	if r.total == 0 {
		return 1
	}
	return float64(r.failed) / float64(r.total)
}

func (r *loadResult) rps() float64 {
	if r.elapsed <= 0 {
		return 0
	}
	return float64(r.total) / r.elapsed.Seconds()
}

type workerResult struct {
	total     int
	failed    int
	statuses  map[int]int
	latencies []time.Duration
}

func runLoad(ctx context.Context, cfg loadConfig, client *http.Client) (*loadResult, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, cfg.duration)
	defer cancel()

	var pace <-chan time.Time
	if cfg.rate > 0 {
		interval := time.Second / time.Duration(cfg.rate)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		pace = ticker.C
	}

	results := make(chan workerResult, cfg.concurrency)
	start := time.Now()

	var wg sync.WaitGroup
	for i := 0; i < cfg.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- runWorker(ctx, cfg, client, pace)
		}()
	}
	wg.Wait()
	close(results)

	res := &loadResult{
		statuses: make(map[int]int),
		elapsed:  time.Since(start),
	}
	for part := range results {
		res.total += part.total
		res.failed += part.failed
		res.latencies = append(res.latencies, part.latencies...)
		for status, count := range part.statuses {
			res.statuses[status] += count
		}
	}
	return res, nil
}

func runWorker(ctx context.Context, cfg loadConfig, client *http.Client, pace <-chan time.Time) workerResult {
	res := workerResult{statuses: make(map[int]int)}
	for {
		if pace != nil {
			select {
			case <-ctx.Done():
				return res
			case <-pace:
			}
		} else if ctx.Err() != nil {
			return res
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.url, nil)
		if err != nil {
			res.total++
			res.failed++
			return res
		}

		start := time.Now()
		resp, err := client.Do(req)
		latency := time.Since(start)

		if err != nil {
			// Отмена по завершении теста — не ошибка сервиса.
			if ctx.Err() != nil {
				return res
			}
			res.total++
			res.failed++
			continue
		}

		_, copyErr := io.Copy(io.Discard, resp.Body)
		closeErr := resp.Body.Close()

		res.total++
		res.latencies = append(res.latencies, latency)
		res.statuses[resp.StatusCode]++
		if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices ||
			copyErr != nil || closeErr != nil {
			res.failed++
		}
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func printSummary(w io.Writer, res *loadResult, cfg loadConfig) {
	latencies := append([]time.Duration(nil), res.latencies...)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	statuses := make([]int, 0, len(res.statuses))
	for status := range res.statuses {
		statuses = append(statuses, status)
	}
	sort.Ints(statuses)
	parts := make([]string, 0, len(statuses))
	for _, status := range statuses {
		parts = append(parts, fmt.Sprintf("%d=%d", status, res.statuses[status]))
	}

	_, _ = fmt.Fprintf(w, "\nРезультаты нагрузочного теста\n")
	_, _ = fmt.Fprintf(w, "  URL:          %s\n", cfg.url)
	_, _ = fmt.Fprintf(w, "  Requests:     %d (ok=%d, errors=%d)\n", res.total, res.total-res.failed, res.failed)
	_, _ = fmt.Fprintf(w, "  Rate:         %.1f req/s\n", res.rps())
	_, _ = fmt.Fprintf(w, "  Error rate:   %.2f%%\n", res.errorRate()*100)
	_, _ = fmt.Fprintf(w, "  Statuses:     %s\n", strings.Join(parts, " "))
	_, _ = fmt.Fprintf(w, "  Latency:      p50=%s p95=%s p99=%s max=%s\n",
		percentile(latencies, 50).Round(time.Microsecond),
		percentile(latencies, 95).Round(time.Microsecond),
		percentile(latencies, 99).Round(time.Microsecond),
		percentile(latencies, 100).Round(time.Microsecond),
	)
}

func main() {
	cfg := loadConfig{}
	flag.StringVar(&cfg.url, "url", "http://localhost:8080/api/v1/trending?limit=10", "URL API для нагрузки")
	flag.DurationVar(&cfg.duration, "duration", 30*time.Second, "Длительность теста")
	flag.IntVar(&cfg.concurrency, "concurrency", 50, "Количество параллельных воркеров")
	flag.IntVar(&cfg.rate, "rate", 0, "Общий лимит RPS (0 — без лимита)")
	flag.DurationVar(&cfg.timeout, "timeout", 2*time.Second, "Таймаут одного HTTP-запроса")
	flag.Float64Var(&cfg.maxErrorRate, "max-error-rate", 0.01, "Допустимая доля ошибок (0..1)")
	flag.Parse()

	if err := cfg.validate(); err != nil {
		log.Printf("Ошибка аргументов: %v", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = cfg.concurrency
	client := &http.Client{Timeout: cfg.timeout, Transport: transport}

	res, err := runLoad(ctx, cfg, client)
	if err != nil {
		log.Printf("Ошибка нагрузочного теста: %v", err)
		os.Exit(1)
	}
	if res.total == 0 {
		log.Println("За время теста не выполнено ни одного запроса")
		os.Exit(1)
	}

	printSummary(os.Stdout, res, cfg)
	if res.errorRate() > cfg.maxErrorRate {
		log.Printf("Доля ошибок %.2f%% превышает допустимую %.2f%%", res.errorRate()*100, cfg.maxErrorRate*100)
		os.Exit(1)
	}
}
