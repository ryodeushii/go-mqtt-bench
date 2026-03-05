package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// ────────────────────────────────────────────────────────────
// Configuration
// ────────────────────────────────────────────────────────────

type Config struct {
	Broker string

	// Target
	Topic       string
	Payload     string // static; empty → random base64 per-message
	PayloadSize int

	// Scale
	NumClients  int
	NumMessages int // per client; 0 = publish forever until Ctrl-C

	// Rate controls
	ConnectRate int // max new connections / second  (0 = unlimited)
	MsgRate     int // max total messages / second across ALL clients (0 = unlimited)

	// MQTT
	QoS         byte
	Retain      bool
	KeepAlive   int
	CleanSession bool

	// Auth / TLS
	Username    string
	Password    string
	ClientIDPfx string

	// Timeouts
	ConnTimeout time.Duration
	PubTimeout  time.Duration

	Verbose bool
}

// ────────────────────────────────────────────────────────────
// Atomic statistics
// ────────────────────────────────────────────────────────────

type Stats struct {
	Connected    int64
	ConnErrors   int64
	Published    int64
	PubErrors    int64
	TotalLatNs   int64
	MinLatNs     int64
	MaxLatNs     int64
}

func newStats() *Stats {
	return &Stats{MinLatNs: int64(^uint64(0) >> 1)}
}

func (s *Stats) recordPub(ns int64) {
	atomic.AddInt64(&s.Published, 1)
	atomic.AddInt64(&s.TotalLatNs, ns)
	for {
		cur := atomic.LoadInt64(&s.MinLatNs)
		if ns >= cur || atomic.CompareAndSwapInt64(&s.MinLatNs, cur, ns) {
			break
		}
	}
	for {
		cur := atomic.LoadInt64(&s.MaxLatNs)
		if ns <= cur || atomic.CompareAndSwapInt64(&s.MaxLatNs, cur, ns) {
			break
		}
	}
}

// ────────────────────────────────────────────────────────────
// Token-bucket rate limiter (thread-safe, non-blocking fill)
// ────────────────────────────────────────────────────────────
//
// We pre-fill a buffered channel with tokens at a steady rate using a
// goroutine.  Consumers call Acquire() which blocks until a token is
// available.  When rate == 0 the limiter is disabled (Acquire returns
// immediately).

type RateLimiter struct {
	tokens chan struct{}
	done   chan struct{}
}

func NewRateLimiter(ctx context.Context, ratePerSec int) *RateLimiter {
	rl := &RateLimiter{done: make(chan struct{})}
	if ratePerSec <= 0 {
		rl.tokens = nil
		return rl
	}
	// Buffer up to 1 second worth of burst
	buf := ratePerSec
	if buf > 4096 {
		buf = 4096 // cap channel size to avoid excessive memory use
	}
	rl.tokens = make(chan struct{}, buf)

	go func() {
		interval := time.Second / time.Duration(ratePerSec)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				select {
				case rl.tokens <- struct{}{}:
				default: // bucket full – drop the token
				}
			}
		}
	}()
	return rl
}

// Acquire blocks until a token is available or the context is cancelled.
// Returns false when the context is done.
func (rl *RateLimiter) Acquire(ctx context.Context) bool {
	if rl.tokens == nil {
		return true
	}
	select {
	case <-rl.tokens:
		return true
	case <-ctx.Done():
		return false
	}
}

// ───��────────────────────────────────────────────────────────
// Helpers
// ────────────────────────────────────────────────────────────

func generatePayload(size int) []byte {
	raw := make([]byte, size)
	if _, err := rand.Read(raw); err != nil {
		log.Fatalf("crypto/rand: %v", err)
	}
	enc := base64.StdEncoding.EncodeToString(raw)
	if len(enc) > size {
		enc = enc[:size]
	}
	return []byte(enc)
}

func clientID(prefix string, idx int) string {
	return fmt.Sprintf("%s-%07d", prefix, idx)
}

func buildOpts(cfg *Config, id string) *mqtt.ClientOptions {
	o := mqtt.NewClientOptions()
	o.AddBroker(cfg.Broker)
	o.SetClientID(id)
	o.SetConnectTimeout(cfg.ConnTimeout)
	o.SetKeepAlive(time.Duration(cfg.KeepAlive) * time.Second)
	o.SetCleanSession(cfg.CleanSession)
	o.SetAutoReconnect(false)
	o.SetOrderMatters(false) // crucial for concurrency at scale
	o.SetWriteTimeout(cfg.PubTimeout)
	if cfg.Username != "" {
		o.SetUsername(cfg.Username)
	}
	if cfg.Password != "" {
		o.SetPassword(cfg.Password)
	}
	o.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		if cfg.Verbose {
			log.Printf("[%s] connection lost: %v", id, err)
		}
	})
	return o
}

// ────────────────────────────────────────────────────────────
// Publisher goroutine
// ────────────────────────────────────────────────────────────

func runPublisher(
	ctx context.Context,
	cfg *Config,
	idx int,
	stats *Stats,
	msgRL *RateLimiter, // shared global msg rate limiter
	connSem chan struct{}, // connection-rate semaphore
	staticPayload []byte,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	id := clientID(cfg.ClientIDPfx, idx)

	// ── Connection rate control ─────────────────────────────
	// Acquire a slot; the feeder goroutine releases slots at connRate/s.
	select {
	case <-connSem:
	case <-ctx.Done():
		return
	}

	// ── Connect ─────────────────────────────────────────────
	client := mqtt.NewClient(buildOpts(cfg, id))
	tok := client.Connect()
	if !tok.WaitTimeout(cfg.ConnTimeout) || tok.Error() != nil {
		err := tok.Error()
		if err == nil {
			err = fmt.Errorf("timeout")
		}
		if cfg.Verbose {
			log.Printf("[%s] connect error: %v", id, err)
		}
		atomic.AddInt64(&stats.ConnErrors, 1)
		return
	}
	atomic.AddInt64(&stats.Connected, 1)
	defer func() {
		client.Disconnect(100)
		atomic.AddInt64(&stats.Connected, -1)
	}()

	// ── Publish loop ─────────────────────────────────────────
	for i := 0; cfg.NumMessages == 0 || i < cfg.NumMessages; i++ {
		// Respect global message rate
		if !msgRL.Acquire(ctx) {
			return // context cancelled
		}
		if ctx.Err() != nil {
			return
		}

		msg := staticPayload
		if msg == nil {
			msg = generatePayload(cfg.PayloadSize)
		}

		t0 := time.Now()
		pub := client.Publish(cfg.Topic, cfg.QoS, cfg.Retain, msg)
		if !pub.WaitTimeout(cfg.PubTimeout) || pub.Error() != nil {
			atomic.AddInt64(&stats.PubErrors, 1)
			if cfg.Verbose {
				e := pub.Error()
				if e == nil {
					e = fmt.Errorf("publish timeout")
				}
				log.Printf("[%s] publish error: %v", id, e)
			}
			continue
		}
		stats.recordPub(time.Since(t0).Nanoseconds())
	}
}

// ────────────────────────────────────────────────────────────
// Progress reporter
// ────────────────────────────────────────────────────────────

func startReporter(ctx context.Context, stats *Stats, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var prevPub int64
		prevT := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				conn := atomic.LoadInt64(&stats.Connected)
				connErr := atomic.LoadInt64(&stats.ConnErrors)
				pub := atomic.LoadInt64(&stats.Published)
				pubErr := atomic.LoadInt64(&stats.PubErrors)
				dt := now.Sub(prevT).Seconds()
				rate := float64(pub-prevPub) / dt
				prevPub = pub
				prevT = now
				fmt.Printf("\r[%s]  active=%6d  conn_err=%d  published=%8d  pub_err=%d  rate=%8.0f msg/s   ",
					now.Format("15:04:05"), conn, connErr, pub, pubErr, rate)
			}
		}
	}()
}

// ────────────────────────────────────────────────────────────
// Banner & Result
// ────────────────────────────────────────────────────────────

func printBanner(cfg *Config) {
	fmt.Println("╔═══════════════════════════════════════════════════╗")
	fmt.Println("║          MQTT High-Scale Performance Bench        ║")
	fmt.Println("╚═══════════════════════════════════════════════════╝")
	fmt.Printf("  Broker         : %s\n", cfg.Broker)
	fmt.Printf("  Topic          : %s\n", cfg.Topic)
	fmt.Printf("  Clients        : %d\n", cfg.NumClients)
	if cfg.NumMessages == 0 {
		fmt.Println("  Messages       : ∞ (run until Ctrl-C)")
	} else {
		fmt.Printf("  Messages       : %d / client  (total %d)\n",
			cfg.NumMessages, cfg.NumClients*cfg.NumMessages)
	}
	fmt.Printf("  QoS            : %d\n", cfg.QoS)
	fmt.Printf("  Payload        : ")
	if cfg.Payload != "" {
		fmt.Printf("%d bytes (static)\n", len(cfg.Payload))
	} else {
		fmt.Printf("%d bytes (random base64)\n", cfg.PayloadSize)
	}
	if cfg.ConnectRate > 0 {
		fmt.Printf("  Connect rate   : %d conn/s\n", cfg.ConnectRate)
	} else {
		fmt.Println("  Connect rate   : unlimited")
	}
	if cfg.MsgRate > 0 {
		fmt.Printf("  Msg rate (total): %d msg/s\n", cfg.MsgRate)
	} else {
		fmt.Println("  Msg rate (total): unlimited")
	}
	fmt.Println()
}

func printResult(stats *Stats, elapsed time.Duration, totalTarget int) {
	pub := atomic.LoadInt64(&stats.Published)
	pubErr := atomic.LoadInt64(&stats.PubErrors)
	connErr := atomic.LoadInt64(&stats.ConnErrors)
	totalNs := atomic.LoadInt64(&stats.TotalLatNs)
	minNs := atomic.LoadInt64(&stats.MinLatNs)
	maxNs := atomic.LoadInt64(&stats.MaxLatNs)

	var avgLat, minLat, maxLat time.Duration
	if pub > 0 {
		avgLat = time.Duration(totalNs / pub)
		minLat = time.Duration(minNs)
		maxLat = time.Duration(maxNs)
	}
	throughput := float64(pub) / elapsed.Seconds()

	fmt.Println()
	fmt.Println("══════════════════════ Results ══════════════════════")
	fmt.Printf("  Total duration  : %s\n", elapsed.Round(time.Millisecond))
	if totalTarget > 0 {
		fmt.Printf("  Published       : %d / %d\n", pub, totalTarget)
	} else {
		fmt.Printf("  Published       : %d\n", pub)
	}
	fmt.Printf("  Pub errors      : %d\n", pubErr)
	fmt.Printf("  Conn errors     : %d\n", connErr)
	fmt.Printf("  Throughput      : %.2f msg/s\n", throughput)
	fmt.Printf("  Avg latency     : %s\n", avgLat.Round(time.Microsecond))
	fmt.Printf("  Min latency     : %s\n", minLat.Round(time.Microsecond))
	fmt.Printf("  Max latency     : %s\n", maxLat.Round(time.Microsecond))
	fmt.Println("═════════════════════════════════════════════════════")
}

// ────────────────────────────────────────────────────────────
// Connection-rate semaphore feeder
// ────────────────────────────────────────────────────────────
//
// connSem is a buffered channel of capacity 1.  A feeder goroutine
// sends one token per (1s / connectRate) interval, so we never open
// more than connectRate connections per second.  When connectRate==0
// the channel is pre-filled with numClients tokens so all goroutines
// connect immediately.

func makeConnSem(ctx context.Context, connectRate, numClients int) chan struct{} {
	if connectRate <= 0 {
		ch := make(chan struct{}, numClients)
		for i := 0; i < numClients; i++ {
			ch <- struct{}{}
		}
		return ch
	}
	ch := make(chan struct{}, connectRate) // burst = 1s worth
	go func() {
		interval := time.Second / time.Duration(connectRate)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		sent := 0
		for sent < numClients {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				select {
				case ch <- struct{}{}:
					sent++
				default:
				}
			}
		}
	}()
	return ch
}

// ────────────────────────────────────────────────────────────
// main
// ────────────────────────────────────────────────────────────

func main() {
	runtime.GOMAXPROCS(runtime.NumCPU())

	cfg := &Config{}

	flag.StringVar(&cfg.Broker, "broker", "tcp://localhost:1883",
		"MQTT broker URL  (tcp:// | ssl:// | ws://)")
	flag.StringVar(&cfg.Topic, "topic", "bench/test", "Publish topic")
	flag.StringVar(&cfg.Payload, "payload", "",
		"Static payload string; omit for random base64")
	flag.IntVar(&cfg.PayloadSize, "size", 256,
		"Payload size in bytes (ignored when -payload is set)")
	flag.IntVar(&cfg.NumClients, "clients", 1000,
		"Total number of MQTT clients to connect")
	flag.IntVar(&cfg.NumMessages, "messages", 0,
		"Messages per client (0 = unlimited, run until Ctrl-C)")
	flag.IntVar(&cfg.ConnectRate, "connect-rate", 500,
		"Max new connections per second (0 = unlimited)")
	flag.IntVar(&cfg.MsgRate, "msg-rate", 0,
		"Max total publish rate across ALL clients, msg/s (0 = unlimited)")
	qos := flag.Int("qos", 0, "MQTT QoS level: 0, 1, or 2")
	flag.BoolVar(&cfg.Retain, "retain", false, "Set MQTT retain flag")
	flag.IntVar(&cfg.KeepAlive, "keepalive", 60, "MQTT keepalive in seconds")
	flag.BoolVar(&cfg.CleanSession, "clean-session", true, "MQTT clean session")
	flag.StringVar(&cfg.Username, "username", "", "MQTT username")
	flag.StringVar(&cfg.Password, "password", "", "MQTT password")
	flag.StringVar(&cfg.ClientIDPfx, "client-prefix", "mqttbench",
		"Prefix for auto-generated client IDs")
	connTO := flag.Int("conn-timeout", 30, "Connection timeout in seconds")
	pubTO := flag.Int("pub-timeout", 10, "Per-publish timeout in seconds")
	flag.BoolVar(&cfg.Verbose, "verbose", false,
		"Log per-client errors (high volume at scale – use sparingly)")

	flag.Parse()

	cfg.QoS = byte(*qos)
	cfg.ConnTimeout = time.Duration(*connTO) * time.Second
	cfg.PubTimeout = time.Duration(*pubTO) * time.Second

	if cfg.QoS > 2 {
		log.Fatal("-qos must be 0, 1, or 2")
	}
	if cfg.NumClients <= 0 {
		log.Fatal("-clients must be > 0")
	}

	var staticPayload []byte
	if cfg.Payload != "" {
		staticPayload = []byte(cfg.Payload)
		cfg.PayloadSize = len(staticPayload)
	}

	// ── Context & signal handling ─────────────────────────────
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\n[!] Caught signal – draining …")
		cancel()
	}()

	printBanner(cfg)

	// ── Rate limiters ─────────────────────────────────────────
	msgRL := NewRateLimiter(ctx, cfg.MsgRate)
	connSem := makeConnSem(ctx, cfg.ConnectRate, cfg.NumClients)

	// ── Stats & progress reporter ─────────────────────────────
	stats := newStats()
	startReporter(ctx, stats, time.Second)

	// ── Launch all publisher goroutines ───────────────────────
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(cfg.NumClients)

	for i := 0; i < cfg.NumClients; i++ {
		go runPublisher(ctx, cfg, i, stats, msgRL, connSem, staticPayload, &wg)
	}

	wg.Wait()
	elapsed := time.Since(start)

	var totalTarget int
	if cfg.NumMessages > 0 {
		totalTarget = cfg.NumClients * cfg.NumMessages
	}
	printResult(stats, elapsed, totalTarget)
}