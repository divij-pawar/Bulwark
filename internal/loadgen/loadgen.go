// Package loadgen drives the gateway with an open-loop order stream and
// records latency with HDR histograms.
//
// Open loop means orders are scheduled at a fixed rate whatever the server
// does, and latency is measured from each order's intended send time. A
// closed-loop tester that waits for responses slows down exactly when the
// server stalls, hiding the stall from its percentiles (coordinated
// omission).
package loadgen

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/client"
	"github.com/bulwark-rms/bulwark/internal/domain"
)

// Phase is a period of constant target rate.
type Phase struct {
	Name     string        `json:"name"`
	RPS      int           `json:"rps"`
	Duration time.Duration `json:"duration"`
}

// Options configures a run.
type Options struct {
	Peers        []string
	ConnsPerPeer int
	Workers      int
	Phases       []Phase
	Accounts     int
	Prefix       string
	Symbols      []string
	RefPrices    map[string]float64
	PricesURL    string  // optional simulator /v1/prices for live reference prices
	BadOrderPct  float64 // share of deliberately bad orders (fat finger, oversize)
	Stream       bool    // use StreamOrders instead of unary CheckOrder
	Seed         uint64
	ReportEvery  time.Duration
	Out          string // JSON results path
}

// Result is a run summary.
type Result struct {
	Started    time.Time         `json:"started"`
	Phases     []PhaseResult     `json:"phases"`
	Total      PhaseResult       `json:"total"`
	Timeline   []Sample          `json:"timeline"`
	Rejections map[string]int64  `json:"rejections"`
	Options    map[string]any    `json:"options"`
	Host       map[string]string `json:"host"`
}

// PhaseResult summarizes one phase.
type PhaseResult struct {
	Name        string    `json:"name"`
	TargetRPS   int       `json:"target_rps"`
	AchievedRPS float64   `json:"achieved_rps"`
	Sent        int64     `json:"sent"`
	Accepted    int64     `json:"accepted"`
	Rejected    int64     `json:"rejected"`
	Errors      int64     `json:"errors"`
	Dropped     int64     `json:"dropped"`
	Latency     Quantiles `json:"latency_us"`
	Service     Quantiles `json:"server_pipeline_us"`
	DurationSec float64   `json:"duration_s"`
}

// Quantiles in microseconds.
type Quantiles struct {
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	P999 float64 `json:"p999"`
	Max  float64 `json:"max"`
	Mean float64 `json:"mean"`
}

// Sample is one reporting interval.
type Sample struct {
	T     float64 `json:"t_s"`
	Phase string  `json:"phase"`
	RPS   float64 `json:"rps"`
	P50   float64 `json:"p50_us"`
	P99   float64 `json:"p99_us"`
	Errs  int64   `json:"errors"`
}

func quantiles(h *hdrhistogram.Histogram) Quantiles {
	return Quantiles{
		P50: float64(h.ValueAtQuantile(50)), P90: float64(h.ValueAtQuantile(90)),
		P99: float64(h.ValueAtQuantile(99)), P999: float64(h.ValueAtQuantile(99.9)),
		Max: float64(h.Max()), Mean: math.Round(h.Mean()*10) / 10,
	}
}

func newHist() *hdrhistogram.Histogram { return hdrhistogram.New(1, 60_000_000, 3) }

type job struct {
	intended time.Time
	order    *pb.Order
}

type recorder struct {
	mu       sync.Mutex
	lat, svc *hdrhistogram.Histogram
	win      *hdrhistogram.Histogram
	accepted int64
	rejected int64
	errs     int64
	winCount int64
	winErrs  int64
	rejects  map[string]int64
}

func newRecorder() *recorder {
	return &recorder{lat: newHist(), svc: newHist(), win: newHist(), rejects: map[string]int64{}}
}

func (r *recorder) record(intended time.Time, d *pb.Decision, err error) {
	us := time.Since(intended).Microseconds()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.winCount++
	if err != nil {
		r.errs++
		r.winErrs++
		return
	}
	_ = r.lat.RecordValue(max(us, 1))
	_ = r.win.RecordValue(max(us, 1))
	_ = r.svc.RecordValue(max(d.LatencyNs/1000, 1))
	if d.Accepted {
		r.accepted++
	} else {
		r.rejected++
		r.rejects[pb.RejectReason_name[int32(d.Reason)]]++
	}
}

// Run executes every phase and returns the summary.
func Run(ctx context.Context, o Options) (*Result, error) {
	c, err := client.Dial(o.Peers, o.ConnsPerPeer)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	if o.ReportEvery == 0 {
		o.ReportEvery = time.Second
	}
	prices := newPriceBook(o.RefPrices)
	if o.PricesURL != "" {
		go prices.follow(ctx, o.PricesURL)
	}

	res := &Result{Started: time.Now(), Rejections: map[string]int64{}, Host: hostInfo(),
		Options: map[string]any{"peers": o.Peers, "workers": o.Workers, "conns_per_peer": o.ConnsPerPeer, "stream": o.Stream,
			"accounts": o.Accounts, "bad_order_pct": o.BadOrderPct}}
	total := newRecorder()
	var totalSent, totalDropped int64
	start := time.Now()

	for _, ph := range o.Phases {
		rec := newRecorder()
		jobs := make(chan job, o.Workers*4)
		var wg sync.WaitGroup
		for range o.Workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var ss *streamSender
				if o.Stream {
					ss = newStreamSender(c)
					defer ss.close()
				}
				for j := range jobs {
					var d *pb.Decision
					var err error
					if ss != nil {
						d, err = ss.check(ctx, j.order)
					} else {
						cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
						d, err = c.Check(cctx, j.order)
						cancel()
					}
					rec.record(j.intended, d, err)
					total.record(j.intended, d, err)
				}
			}()
		}

		// Reporter.
		stopRep := make(chan struct{})
		repDone := make(chan struct{})
		go func() {
			defer close(repDone)
			t := time.NewTicker(o.ReportEvery)
			defer t.Stop()
			for {
				select {
				case <-stopRep:
					return
				case <-t.C:
					rec.mu.Lock()
					s := Sample{T: time.Since(start).Seconds(), Phase: ph.Name,
						RPS: float64(rec.winCount) / o.ReportEvery.Seconds(),
						P50: float64(rec.win.ValueAtQuantile(50)), P99: float64(rec.win.ValueAtQuantile(99)), Errs: rec.winErrs}
					rec.win.Reset()
					rec.winCount, rec.winErrs = 0, 0
					rec.mu.Unlock()
					res.Timeline = append(res.Timeline, s)
					fmt.Fprintf(os.Stderr, "[%6.1fs] %-8s %8.0f orders/s  p50 %7.0fµs  p99 %8.0fµs  errors %d\n",
						s.T, ph.Name, s.RPS, s.P50, s.P99, s.Errs)
				}
			}
		}()

		// Open-loop scheduler: send times are fixed in advance. If workers
		// fall behind, jobs queue (and their latency includes the wait); if
		// the queue is full the order is counted as dropped.
		gen := newGenerator(o, prices, o.Seed+uint64(len(res.Phases)))
		phStart := time.Now()
		interval := time.Second / time.Duration(max(ph.RPS, 1))
		var sent, dropped int64
		next := phStart
		for time.Since(phStart) < ph.Duration && ctx.Err() == nil {
			now := time.Now()
			for !next.After(now) {
				select {
				case jobs <- job{intended: next, order: gen.next()}:
					sent++
				default:
					dropped++
				}
				next = next.Add(interval)
			}
			time.Sleep(time.Until(next))
		}
		close(jobs)
		wg.Wait()
		close(stopRep)
		<-repDone
		el := time.Since(phStart).Seconds()
		rec.mu.Lock()
		pr := PhaseResult{
			Name: ph.Name, TargetRPS: ph.RPS, Sent: sent, Dropped: dropped,
			Accepted: rec.accepted, Rejected: rec.rejected, Errors: rec.errs,
			AchievedRPS: math.Round(float64(rec.accepted+rec.rejected)/el*10) / 10,
			Latency:     quantiles(rec.lat), Service: quantiles(rec.svc), DurationSec: math.Round(el*100) / 100,
		}
		rec.mu.Unlock()
		res.Phases = append(res.Phases, pr)
		totalSent += sent
		totalDropped += dropped
	}
	el := time.Since(start).Seconds()
	res.Total = PhaseResult{
		Name: "total", Sent: totalSent, Dropped: totalDropped, Accepted: total.accepted, Rejected: total.rejected,
		Errors: total.errs, AchievedRPS: math.Round(float64(total.accepted+total.rejected)/el*10) / 10,
		Latency: quantiles(total.lat), Service: quantiles(total.svc), DurationSec: math.Round(el*100) / 100,
	}
	res.Rejections = total.rejects
	if o.Out != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(o.Out, b, 0o644); err != nil {
			return res, err
		}
	}
	return res, nil
}

// --- order generation ----------------------------------------------------------

type priceBook struct {
	mu sync.RWMutex
	px map[string]float64 // keyed by symbol
	ul map[string]float64 // simulator underlyings
}

func newPriceBook(ref map[string]float64) *priceBook {
	p := &priceBook{px: map[string]float64{}, ul: map[string]float64{}}
	for k, v := range ref {
		p.px[k] = v
	}
	return p
}

func (p *priceBook) get(sym string) float64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for u, v := range p.ul {
		if len(sym) > len(u) && sym[:len(u)] == u && sym[len(u)] == '-' {
			return v
		}
	}
	return p.px[sym]
}

func (p *priceBook) follow(ctx context.Context, url string) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		if resp, err := http.Get(url); err == nil { //nolint:noctx // short-lived poll
			var m map[string]float64
			if json.NewDecoder(resp.Body).Decode(&m) == nil {
				p.mu.Lock()
				p.ul = m
				p.mu.Unlock()
			}
			resp.Body.Close()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

type generator struct {
	o      Options
	prices *priceBook
	mu     sync.Mutex
	rng    *rand.Rand
	seq    atomic.Int64
}

func newGenerator(o Options, p *priceBook, seed uint64) *generator {
	return &generator{o: o, prices: p, rng: rand.New(rand.NewPCG(seed, seed^0xabcdef))}
}

// next builds a realistic order: small notional ($200-$5,000), random side,
// 70% market / 30% limit near the mark, plus a configurable share of bad
// orders that the gateway must reject.
func (g *generator) next() *pb.Order {
	g.mu.Lock()
	defer g.mu.Unlock()
	acct := fmt.Sprintf("%s-%d", g.o.Prefix, g.rng.IntN(g.o.Accounts))
	sym := g.o.Symbols[g.rng.IntN(len(g.o.Symbols))]
	ref := g.prices.get(sym)
	if ref <= 0 {
		ref = 1
	}
	side := pb.Side_SIDE_BUY
	if g.rng.IntN(2) == 0 {
		side = pb.Side_SIDE_SELL
	}
	notional := 200 + g.rng.Float64()*4800
	qty := domain.FromFloat(notional / ref)
	o := &pb.Order{
		ClientOrderId: fmt.Sprintf("lg-%d", g.seq.Add(1)),
		AccountId:     acct, Symbol: sym, Side: side, Type: pb.OrderType_ORDER_TYPE_MARKET, Qty: int64(max(qty, 1)),
	}
	if g.rng.Float64() < 0.3 {
		o.Type = pb.OrderType_ORDER_TYPE_LIMIT
		off := 1 + (g.rng.Float64()-0.5)*0.004
		o.Price = int64(domain.FromFloat(ref * off))
	}
	if g.rng.Float64()*100 < g.o.BadOrderPct {
		if g.rng.IntN(2) == 0 { // fat finger: 30% away from the market
			o.Type = pb.OrderType_ORDER_TYPE_LIMIT
			o.Price = int64(domain.FromFloat(ref * 1.3))
		} else { // far too large
			o.Qty = int64(domain.FromFloat(5_000_000 / ref))
		}
	}
	return o
}

func hostInfo() map[string]string {
	h := map[string]string{}
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range splitLines(string(b)) {
			if len(line) > 10 && line[:10] == "model name" {
				h["cpu"] = trimAfterColon(line)
				break
			}
		}
	}
	h["cores"] = fmt.Sprint(numCPU())
	return h
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := range s {
		if s[i] == '\n' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return out
}

func trimAfterColon(s string) string {
	for i := range s {
		if s[i] == ':' {
			j := i + 1
			for j < len(s) && s[j] == ' ' {
				j++
			}
			return s[j:]
		}
	}
	return s
}

// SortedRejections returns rejection counts in descending order.
func (r *Result) SortedRejections() []string {
	keys := make([]string, 0, len(r.Rejections))
	for k := range r.Rejections {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return r.Rejections[keys[i]] > r.Rejections[keys[j]] })
	return keys
}
