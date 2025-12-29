package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	chi "github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	redis "github.com/redis/go-redis/v9"
)

type Config struct {
	Port          string
	RedisAddr     string
	RedisPassword string
	RedisDB       int
	RedisKey      string
	RedisTTL      time.Duration

	WindowSize  int
	ZThreshold  float64
	QueueSize   int
	WriteTimout time.Duration
	ReadTimeout time.Duration
}

func getenv(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}

func mustIntEnv(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func mustFloatEnv(key string, def float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return f
}

func mustDurationEnv(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func loadConfig() Config {
	return Config{
		Port:          getenv("PORT", "8080"),
		RedisAddr:     getenv("REDIS_ADDR", "redis-master:6379"),
		RedisPassword: getenv("REDIS_PASSWORD", ""),
		RedisDB:       mustIntEnv("REDIS_DB", 0),
		RedisKey:      getenv("REDIS_KEY", "summary:last"),
		RedisTTL:      mustDurationEnv("REDIS_TTL", 60*time.Second),

		WindowSize:  mustIntEnv("WINDOW_SIZE", 50),
		ZThreshold:  mustFloatEnv("Z_THRESHOLD", 2.0),
		QueueSize:   mustIntEnv("QUEUE_SIZE", 5000),
		WriteTimout: mustDurationEnv("WRITE_TIMEOUT", 3*time.Second),
		ReadTimeout: mustDurationEnv("READ_TIMEOUT", 3*time.Second),
	}
}

type IngestRequest struct {
	CPU float64 `json:"cpu"` // 0..100 (assumption)
	RPS float64 `json:"rps"` // >=0
	TS  int64   `json:"ts,omitempty"`
}

type Summary struct {
	WindowSize int   `json:"windowSize"`
	Count      int   `json:"count"`
	UpdatedAt  int64 `json:"updatedAtUnix"`

	CPULast     float64 `json:"cpuLast"`
	CPURollAvg  float64 `json:"cpuRollingAvg"`
	CPUStd      float64 `json:"cpuStd"`
	CPUZScore   float64 `json:"cpuZScore"`
	CPUAnomaly  bool    `json:"cpuAnomaly"`
	RPSLast     float64 `json:"rpsLast"`
	RPSRollAvg  float64 `json:"rpsRollingAvg"`
	RPSStd      float64 `json:"rpsStd"`
	RPSZScore   float64 `json:"rpsZScore"`
	RPSAnomaly  bool    `json:"rpsAnomaly"`
	RedisSource bool    `json:"redisSource"`
}

type Ring struct {
	buf   []float64
	size  int
	idx   int
	cap   int
	mutex sync.Mutex
}

func NewRing(capacity int) *Ring {
	return &Ring{
		buf: make([]float64, capacity),
		cap: capacity,
	}
}

func (r *Ring) Add(v float64) []float64 {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.buf[r.idx] = v
	r.idx = (r.idx + 1) % r.cap
	if r.size < r.cap {
		r.size++
	}

	out := make([]float64, r.size)
	start := (r.idx - r.size + r.cap) % r.cap
	for i := 0; i < r.size; i++ {
		out[i] = r.buf[(start+i)%r.cap]
	}
	return out
}

func meanStd(vals []float64) (mean float64, std float64) {
	if len(vals) == 0 {
		return 0, 0
	}
	var sum float64
	for _, v := range vals {
		sum += v
	}
	mean = sum / float64(len(vals))

	var variance float64
	for _, v := range vals {
		d := v - mean
		variance += d * d
	}
	variance /= float64(len(vals))
	std = math.Sqrt(variance)
	return mean, std
}

func zscore(last, mean, std float64) float64 {
	if std == 0 {
		return 0
	}
	return (last - mean) / std
}

var (
	ingestRequests = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ingest_requests_total",
		Help: "Total number of /ingest requests",
	})
	ingestDropped = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ingest_dropped_total",
		Help: "Total number of dropped ingest events due to full channel",
	})
	analyzeRequests = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "analyze_requests_total",
		Help: "Total number of /analyze requests",
	})
	ingestLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "ingest_latency_seconds",
		Help:    "Latency of /ingest handler",
		Buckets: prometheus.DefBuckets,
	})
	analyzeLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "analyze_latency_seconds",
		Help:    "Latency of /analyze handler",
		Buckets: prometheus.DefBuckets,
	})

	cpuRollingAvg = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cpu_rolling_avg",
		Help: "CPU rolling average over window",
	})
	cpuZ = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cpu_zscore",
		Help: "CPU z-score of last sample vs window mean/std",
	})
	cpuAnom = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cpu_anomaly",
		Help: "CPU anomaly flag (1/0)",
	})

	rpsRollingAvg = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "rps_rolling_avg",
		Help: "RPS rolling average over window",
	})
	rpsZ = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "rps_zscore",
		Help: "RPS z-score of last sample vs window mean/std",
	})
	rpsAnom = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "rps_anomaly",
		Help: "RPS anomaly flag (1/0)",
	})

	windowCount = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "window_count",
		Help: "Number of samples currently in the rolling window",
	})
)

func registerMetrics() {
	prometheus.MustRegister(
		ingestRequests, ingestDropped, analyzeRequests,
		ingestLatency, analyzeLatency,
		cpuRollingAvg, cpuZ, cpuAnom,
		rpsRollingAvg, rpsZ, rpsAnom,
		windowCount,
	)
}

type App struct {
	cfg   Config
	rdb   *redis.Client
	queue chan IngestRequest

	summaryMu sync.RWMutex
	summary   Summary

	redisOK atomic.Bool
}

func NewApp(cfg Config) *App {
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	return &App{
		cfg:   cfg,
		rdb:   rdb,
		queue: make(chan IngestRequest, cfg.QueueSize),
		summary: Summary{
			WindowSize: cfg.WindowSize,
			Count:      0,
			UpdatedAt:  time.Now().Unix(),
		},
	}
}

func (a *App) RunAggregator(ctx context.Context) {
	cpuRing := NewRing(a.cfg.WindowSize)
	rpsRing := NewRing(a.cfg.WindowSize)

	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-a.queue:
			cpuVals := cpuRing.Add(ev.CPU)
			rpsVals := rpsRing.Add(ev.RPS)

			cpuMean, cpuStd := meanStd(cpuVals)
			rpsMean, rpsStd := meanStd(rpsVals)

			cZ := zscore(ev.CPU, cpuMean, cpuStd)
			rZ := zscore(ev.RPS, rpsMean, rpsStd)

			cAn := math.Abs(cZ) > a.cfg.ZThreshold
			rAn := math.Abs(rZ) > a.cfg.ZThreshold

			s := Summary{
				WindowSize: a.cfg.WindowSize,
				Count:      len(cpuVals),
				UpdatedAt:  time.Now().Unix(),

				CPULast:    ev.CPU,
				CPURollAvg: cpuMean,
				CPUStd:     cpuStd,
				CPUZScore:  cZ,
				CPUAnomaly: cAn,

				RPSLast:    ev.RPS,
				RPSRollAvg: rpsMean,
				RPSStd:     rpsStd,
				RPSZScore:  rZ,
				RPSAnomaly: rAn,
			}

			a.summaryMu.Lock()
			a.summary = s
			a.summaryMu.Unlock()

			cpuRollingAvg.Set(cpuMean)
			cpuZ.Set(cZ)
			if cAn {
				cpuAnom.Set(1)
			} else {
				cpuAnom.Set(0)
			}
			rpsRollingAvg.Set(rpsMean)
			rpsZ.Set(rZ)
			if rAn {
				rpsAnom.Set(1)
			} else {
				rpsAnom.Set(0)
			}
			windowCount.Set(float64(len(cpuVals)))

			a.writeSummaryToRedis(ctx, s)
		}
	}
}

func (a *App) writeSummaryToRedis(parent context.Context, s Summary) {
	ctx, cancel := context.WithTimeout(parent, 800*time.Millisecond)
	defer cancel()

	b, _ := json.Marshal(s)
	err := a.rdb.Set(ctx, a.cfg.RedisKey, string(b), a.cfg.RedisTTL).Err()
	if err != nil {
		a.redisOK.Store(false)
		return
	}
	a.redisOK.Store(true)
}

func (a *App) redisHealthLoop(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
			err := a.rdb.Ping(c).Err()
			cancel()
			a.redisOK.Store(err == nil)
		}
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (a *App) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ok := a.redisOK.Load()
	if !ok {
		writeJSON(w, 503, map[string]any{
			"ok":     false,
			"redis":  false,
			"status": "degraded",
		})
		return
	}
	writeJSON(w, 200, map[string]any{
		"ok":     true,
		"redis":  true,
		"status": "ready",
	})
}

func (a *App) handleIngest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { ingestLatency.Observe(time.Since(start).Seconds()) }()
	ingestRequests.Inc()

	var req IngestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, map[string]any{"error": "invalid json"})
		return
	}
	if !(req.CPU >= 0 && req.CPU <= 100) {
		writeJSON(w, 400, map[string]any{"error": "cpu must be in [0..100]"})
		return
	}
	if req.RPS < 0 {
		writeJSON(w, 400, map[string]any{"error": "rps must be >= 0"})
		return
	}
	if req.TS == 0 {
		req.TS = time.Now().Unix()
	}

	select {
	case a.queue <- req:
		writeJSON(w, 202, map[string]any{"status": "accepted"})
	default:
		ingestDropped.Inc()
		writeJSON(w, 429, map[string]any{"error": "queue full"})
	}
}

func (a *App) handleAnalyze(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { analyzeLatency.Observe(time.Since(start).Seconds()) }()
	analyzeRequests.Inc()

	source := r.URL.Query().Get("source")
	if subtle.ConstantTimeCompare([]byte(source), []byte("redis")) == 1 {
		s, err := a.readSummaryFromRedis(r.Context())
		if err != nil {
			writeJSON(w, 502, map[string]any{"error": "redis read failed", "details": err.Error()})
			return
		}
		s.RedisSource = true
		writeJSON(w, 200, s)
		return
	}

	a.summaryMu.RLock()
	s := a.summary
	a.summaryMu.RUnlock()

	writeJSON(w, 200, s)
}

func (a *App) readSummaryFromRedis(parent context.Context) (Summary, error) {
	ctx, cancel := context.WithTimeout(parent, 800*time.Millisecond)
	defer cancel()

	raw, err := a.rdb.Get(ctx, a.cfg.RedisKey).Result()
	if err != nil {
		return Summary{}, err
	}
	var s Summary
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		return Summary{}, err
	}
	return s, nil
}

func routes(a *App) http.Handler {
	r := chi.NewRouter() //
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(10 * time.Second))
	r.Use(middleware.Logger)

	r.Get("/healthz", a.handleHealthz)
	r.Post("/ingest", a.handleIngest)
	r.Get("/analyze", a.handleAnalyze)
	r.Get("/metrics", promhttp.Handler().ServeHTTP)

	return r
}

func main() {
	cfg := loadConfig()
	registerMetrics()

	app := NewApp(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go app.RunAggregator(ctx)
	go app.redisHealthLoop(ctx)

	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      routes(app),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimout,
	}

	go func() {
		log.Printf("server listening on :%s", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("shutdown...")
	cancel()

	shCtx, shCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shCancel()
	_ = srv.Shutdown(shCtx)
	_ = app.rdb.Close()

	log.Println("bye")
}
