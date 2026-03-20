// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cache

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	namespace = "elasticsearch"
	subsystem = "collector_cache"
)

var (
	// ErrInitialFetchTimeout is returned if the initial data fetch timed out
	ErrInitialFetchTimeout = errors.New("initial data fetch timed out")
	initialTimeout         = 30 * time.Second
)

// FetchFunc is a function that fetches data of type T
type FetchFunc[T any] func(context.Context) (T, error)

// OnSuccessFunc is called after a successful fetch with the fetched data
type OnSuccessFunc[T any] func(T)

// OnErrorFunc is called after a failed fetch with the error
type OnErrorFunc func(error)

// Fetcher provides async data fetching with caching for slow data sources.
// When interval > 0, it runs a background goroutine that periodically fetches data
// and caches it. Consumers can then read from the cache without blocking.
// When interval = 0, it falls back to synchronous fetching on each call.
type Fetcher[T any] struct {
	name     string
	interval time.Duration
	logger   *slog.Logger

	fetchFunc      FetchFunc[T]
	onSuccess      OnSuccessFunc[T]
	onError        OnErrorFunc
	disableMetrics bool

	mu      sync.RWMutex
	data    T
	hasData bool

	sync chan struct{}

	// metrics (nil if disableMetrics is true)
	up            *prometheus.GaugeVec
	lastSuccessTs *prometheus.GaugeVec
	lastErrorTs   *prometheus.GaugeVec
	fetchDuration *prometheus.GaugeVec
}

// NewFetcher creates a new cached fetcher.
// If interval is 0, the fetcher will not run a background loop and will fetch data synchronously.
func NewFetcher[T any](logger *slog.Logger, name string, interval time.Duration, fetchFunc FetchFunc[T]) *Fetcher[T] {
	return newFetcher(logger, name, interval, fetchFunc, false)
}

// NewFetcherWithoutMetrics creates a new cached fetcher without built-in metrics.
// Use this when you want to provide your own metrics externally.
func NewFetcherWithoutMetrics[T any](logger *slog.Logger, name string, interval time.Duration, fetchFunc FetchFunc[T]) *Fetcher[T] {
	return newFetcher(logger, name, interval, fetchFunc, true)
}

func newFetcher[T any](logger *slog.Logger, name string, interval time.Duration, fetchFunc FetchFunc[T], disableMetrics bool) *Fetcher[T] {
	f := &Fetcher[T]{
		name:           name,
		interval:       interval,
		logger:         logger,
		fetchFunc:      fetchFunc,
		disableMetrics: disableMetrics,
		sync:           make(chan struct{}, 1),
	}

	if !disableMetrics {
		f.up = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: prometheus.BuildFQName(namespace, subsystem, "up"),
				Help: "Whether the last data fetch was successful",
			},
			[]string{"collector"},
		)
		f.lastSuccessTs = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: prometheus.BuildFQName(namespace, subsystem, "last_fetch_success_ts"),
				Help: "Timestamp of the last successful data fetch",
			},
			[]string{"collector"},
		)
		f.lastErrorTs = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: prometheus.BuildFQName(namespace, subsystem, "last_fetch_error_ts"),
				Help: "Timestamp of the last failed data fetch",
			},
			[]string{"collector"},
		)
		f.fetchDuration = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: prometheus.BuildFQName(namespace, subsystem, "fetch_duration_seconds"),
				Help: "Duration of the last data fetch",
			},
			[]string{"collector"},
		)
	}

	return f
}

// Describe implements prometheus.Collector
func (f *Fetcher[T]) Describe(ch chan<- *prometheus.Desc) {
	if f.disableMetrics {
		return
	}
	f.up.Describe(ch)
	f.lastSuccessTs.Describe(ch)
	f.lastErrorTs.Describe(ch)
	f.fetchDuration.Describe(ch)
}

// Collect implements prometheus.Collector
func (f *Fetcher[T]) Collect(ch chan<- prometheus.Metric) {
	if f.disableMetrics {
		return
	}
	f.up.Collect(ch)
	f.lastSuccessTs.Collect(ch)
	f.lastErrorTs.Collect(ch)
	f.fetchDuration.Collect(ch)
}

// IsCachingEnabled returns true if async caching is enabled (interval > 0)
func (f *Fetcher[T]) IsCachingEnabled() bool {
	return f.interval > 0
}

// SetOnSuccess sets a callback that is called after each successful fetch
func (f *Fetcher[T]) SetOnSuccess(fn OnSuccessFunc[T]) {
	f.onSuccess = fn
}

// SetOnError sets a callback that is called after each failed fetch
func (f *Fetcher[T]) SetOnError(fn OnErrorFunc) {
	f.onError = fn
}

// Get returns the cached data. If caching is disabled (interval = 0),
// it fetches data synchronously.
func (f *Fetcher[T]) Get(ctx context.Context) (T, bool, error) {
	// If caching is disabled, fetch synchronously
	if !f.IsCachingEnabled() {
		data, err := f.fetchFunc(ctx)
		return data, err == nil, err
	}

	// Return cached data
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.data, f.hasData, nil
}

// Run starts the background fetch loop. It blocks until the first fetch completes
// or times out. Returns ErrInitialFetchTimeout if the initial fetch takes too long.
// If interval is 0, this is a no-op.
func (f *Fetcher[T]) Run(ctx context.Context) error {
	if !f.IsCachingEnabled() {
		f.logger.Info("caching disabled for collector, fetching synchronously", "collector", f.name)
		return nil
	}

	startupComplete := make(chan struct{})

	// Start the fetch loop
	go func(ctx context.Context) {
		for {
			select {
			case <-ctx.Done():
				f.logger.Info(
					"context cancelled, exiting fetch loop",
					"collector", f.name,
					"err", ctx.Err(),
				)
				return
			case <-f.sync:
				f.logger.Debug("fetching data", "collector", f.name)
				start := time.Now()
				data, err := f.fetchFunc(ctx)
				duration := time.Since(start)

				if !f.disableMetrics {
					f.fetchDuration.WithLabelValues(f.name).Set(duration.Seconds())
				}

				if err != nil {
					f.logger.Error(
						"failed to fetch data",
						"collector", f.name,
						"err", err,
						"duration", duration,
					)
					if !f.disableMetrics {
						f.up.WithLabelValues(f.name).Set(0)
						f.lastErrorTs.WithLabelValues(f.name).Set(float64(time.Now().Unix()))
					}
					if f.onError != nil {
						f.onError(err)
					}
					continue
				}

				f.mu.Lock()
				f.data = data
				f.hasData = true
				f.mu.Unlock()

				if !f.disableMetrics {
					f.up.WithLabelValues(f.name).Set(1)
					f.lastSuccessTs.WithLabelValues(f.name).Set(float64(time.Now().Unix()))
				}

				f.logger.Debug("data fetched successfully", "collector", f.name, "duration", duration)

				if f.onSuccess != nil {
					f.onSuccess(data)
				}

				// Signal startup complete
				select {
				case <-startupComplete:
				default:
					close(startupComplete)
				}
			}
		}
	}(ctx)

	// Trigger initial fetch
	f.logger.Info("triggering initial data fetch", "collector", f.name)
	f.sync <- struct{}{}

	// Start ticker for periodic fetches
	go func(ctx context.Context) {
		ticker := time.NewTicker(f.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				f.logger.Info(
					"context cancelled, exiting ticker loop",
					"collector", f.name,
					"err", ctx.Err(),
				)
				return
			case <-ticker.C:
				f.logger.Debug("triggering periodic fetch", "collector", f.name)
				select {
				case f.sync <- struct{}{}:
				default:
					// Previous fetch still in progress, skip
					f.logger.Debug("skipping fetch, previous still in progress", "collector", f.name)
				}
			}
		}
	}(ctx)

	// Wait for initial fetch to complete
	select {
	case <-startupComplete:
		f.logger.Info("initial fetch completed", "collector", f.name, "interval", f.interval)
		return nil
	case <-time.After(initialTimeout):
		f.logger.Warn("initial fetch timed out, continuing with empty cache", "collector", f.name)
		return ErrInitialFetchTimeout
	case <-ctx.Done():
		return nil
	}
}

// Update triggers an immediate data fetch (non-blocking)
func (f *Fetcher[T]) Update() {
	select {
	case f.sync <- struct{}{}:
	default:
		// Channel full, update already pending
	}
}
