// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT
package actions

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/modules/setting"

	"github.com/prometheus/client_golang/prometheus"
)

const artifactMetricsPrefix = "gitea_actions_artifact_compression_"

type compressionOutcome uint8

const (
	outcomeFailed compressionOutcome = iota
	outcomeDisabled
	outcomeIneligible
	outcomeSize
	outcomeSlot
	outcomeScratch
	outcomeSavings
	outcomeCancelled
	outcomeCandidate
	outcomeCount
)

var compressionOutcomeLabels = [...]string{"failed", "disabled", "ineligible", "size_limit", "slot_limit", "scratch_limit", "insufficient_savings", "cancelled", "candidate_verified"}

type artifactCompressionMetrics struct {
	outcomes                                         *prometheus.CounterVec
	outcomeCounters                                  [outcomeCount]prometheus.Counter
	duration                                         prometheus.Histogram
	verification                                     *prometheus.CounterVec
	verificationCounters                             [3]prometheus.Counter
	published, logicalBytes, storedBytes, savedBytes prometheus.Counter
	peakActive, peakScratch                          atomic.Int64
}

func newArtifactCompressionMetrics() *artifactCompressionMetrics {
	m := &artifactCompressionMetrics{
		outcomes:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: artifactMetricsPrefix + "attempts_total", Help: "Compression attempts by outcome; a verified candidate is not yet a committed artifact."}, []string{"outcome"}),
		duration:     prometheus.NewHistogram(prometheus.HistogramOpts{Name: artifactMetricsPrefix + "attempt_duration_seconds", Help: "Wall time of compression attempts including validation and storage I/O.", Buckets: []float64{0.001, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60}}),
		verification: prometheus.NewCounterVec(prometheus.CounterOpts{Name: artifactMetricsPrefix + "verification_total", Help: "Successful candidate integrity verifications by method."}, []string{"method"}),
		published:    prometheus.NewCounter(prometheus.CounterOpts{Name: artifactMetricsPrefix + "published_total", Help: "Compressed artifact publications confirmed by the database in this process."}),
		logicalBytes: prometheus.NewCounter(prometheus.CounterOpts{Name: artifactMetricsPrefix + "published_logical_bytes_total", Help: "Cumulative original bytes of confirmed compressed publications; not current inventory."}),
		storedBytes:  prometheus.NewCounter(prometheus.CounterOpts{Name: artifactMetricsPrefix + "published_stored_bytes_total", Help: "Cumulative encoded bytes of confirmed compressed publications; not current inventory."}),
		savedBytes:   prometheus.NewCounter(prometheus.CounterOpts{Name: artifactMetricsPrefix + "published_saved_bytes_total", Help: "Cumulative logical minus encoded bytes of confirmed compressed publications; not current inventory."}),
	}
	for i, label := range compressionOutcomeLabels {
		m.outcomeCounters[i] = m.outcomes.WithLabelValues(label)
	}
	for i, label := range []string{"readback", "s3_checksum", "readback_missing_proof"} {
		m.verificationCounters[i] = m.verification.WithLabelValues(label)
	}
	return m
}

var artifactMetrics = newArtifactCompressionMetrics()

// RegisterArtifactCompressionMetrics adds process-local compression metrics to the existing metrics endpoint.
func RegisterArtifactCompressionMetrics(reg prometheus.Registerer) { artifactMetrics.register(reg) }

func (m *artifactCompressionMetrics) register(reg prometheus.Registerer) {
	reg.MustRegister(m.outcomes, m.duration, m.verification, m.published, m.logicalBytes, m.storedBytes, m.savedBytes,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: artifactMetricsPrefix + "active", Help: "Current admitted compression operations."}, func() float64 { return float64(artifactCompressionActive.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: artifactMetricsPrefix + "scratch_reserved_bytes", Help: "Current reserved compression scratch capacity, not actual disk occupancy."}, func() float64 { return float64(artifactCompressionTempReserved.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: artifactMetricsPrefix + "peak_active", Help: "Highest observed admitted compression concurrency since process start."}, func() float64 { return float64(m.peakActive.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: artifactMetricsPrefix + "peak_scratch_reserved_bytes", Help: "Highest observed scratch reservation since process start."}, func() float64 { return float64(m.peakScratch.Load()) }),
	)
}

func updateCompressionPeak(peak *atomic.Int64, value int64) {
	for old := peak.Load(); value > old; old = peak.Load() {
		if peak.CompareAndSwap(old, value) {
			return
		}
	}
}

func (m *artifactCompressionMetrics) observe(outcome compressionOutcome, started time.Time, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		outcome = outcomeCancelled
	}
	m.outcomeCounters[outcome].Inc()
	m.duration.Observe(time.Since(started).Seconds())
}

// RecordCompressedArtifactPublication is called only after a confirmed database publication.
// Counters deliberately exclude candidates, failed publications, and raw or legacy gzip objects.
func RecordCompressedArtifactPublication(art *actions_model.ActionArtifact) {
	if !setting.Metrics.Enabled || art == nil || !art.IsZstdSeekable() || art.FileSize <= 0 || art.FileCompressedSize <= 0 || art.FileCompressedSize >= art.FileSize {
		return
	}
	artifactMetrics.published.Inc()
	artifactMetrics.logicalBytes.Add(float64(art.FileSize))
	artifactMetrics.storedBytes.Add(float64(art.FileCompressedSize))
	artifactMetrics.savedBytes.Add(float64(art.FileSize - art.FileCompressedSize))
}
