// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT
package actions

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"testing"
	"time"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/test"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestArtifactCompressionMetrics(t *testing.T) {
	defer test.MockVariableValue(&setting.Metrics.Enabled, true)()
	defer test.MockVariableValue(&artifactMetrics, newArtifactCompressionMetrics())()
	m := artifactMetrics
	reg := prometheus.NewPedanticRegistry()
	m.register(reg)
	st := newTestLocalStorage(t)
	data := bytes.Repeat([]byte("metrics fixture line\n"), 10000)
	a := &actions_model.ActionArtifact{StoragePath: "private-artifact", FileSize: int64(len(data))}
	open := func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil }
	call := func(ctx context.Context, art *actions_model.ActionArtifact, policy setting.ArtifactCompressionPolicy, opener func() (io.ReadCloser, error)) (*CompressArtifactResult, error) {
		return CompressArtifactFromReader(ctx, st, art, policy, opener, "")
	}
	_, err := call(t.Context(), a, setting.ArtifactCompressionNone, open)
	require.NoError(t, err)
	_, err = call(t.Context(), nil, setting.ArtifactCompressionAdaptive, open)
	require.NoError(t, err)
	small := *a
	small.FileSize = 1
	_, err = call(t.Context(), &small, setting.ArtifactCompressionAdaptive, open)
	require.NoError(t, err)
	func() {
		defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionConcurrency, 0)()
		_, err := call(t.Context(), a, setting.ArtifactCompressionAdaptive, open)
		require.NoError(t, err)
	}()
	func() {
		defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionTempBudget, int64(1))()
		_, err := call(t.Context(), a, setting.ArtifactCompressionAdaptive, open)
		require.NoError(t, err)
	}()
	random := make([]byte, len(data))
	r := rand.New(rand.NewPCG(1, 2))
	for i := range random {
		random[i] = byte(r.Uint32())
	}
	_, err = call(t.Context(), a, setting.ArtifactCompressionAdaptive, func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(random)), nil })
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = call(ctx, a, setting.ArtifactCompressionAdaptive, open)
	require.ErrorIs(t, err, context.Canceled)
	_, err = call(t.Context(), a, setting.ArtifactCompressionAdaptive, func() (io.ReadCloser, error) { return nil, errors.New("injected private filename") })
	require.Error(t, err)
	res, err := call(t.Context(), a, setting.ArtifactCompressionAdaptive, open)
	require.NoError(t, err)
	require.True(t, res.Compressed)
	families, err := reg.Gather()
	require.NoError(t, err)
	count := 0
	for _, f := range families {
		switch f.GetName() {
		case artifactMetricsPrefix + "attempts_total":
			require.Len(t, f.Metric, int(outcomeCount))
			for _, v := range f.Metric {
				require.Len(t, v.Label, 1)
				require.Equal(t, "outcome", v.Label[0].GetName())
				require.Contains(t, compressionOutcomeLabels, v.Label[0].GetValue())
				require.InDelta(t, float64(1), v.GetCounter().GetValue(), 0)
				count++
			}
		case artifactMetricsPrefix + "attempt_duration_seconds":
			require.EqualValues(t, outcomeCount, f.Metric[0].GetHistogram().GetSampleCount())
		case artifactMetricsPrefix + "published_total":
			require.Zero(t, f.Metric[0].GetCounter().GetValue())
		case artifactMetricsPrefix + "active", artifactMetricsPrefix + "scratch_reserved_bytes":
			require.Zero(t, f.Metric[0].GetGauge().GetValue())
		case artifactMetricsPrefix + "peak_active":
			require.InDelta(t, float64(1), f.Metric[0].GetGauge().GetValue(), 0)
		case artifactMetricsPrefix + "peak_scratch_reserved_bytes":
			require.Positive(t, f.Metric[0].GetGauge().GetValue())
		}
	}
	require.EqualValues(t, outcomeCount, count)
	require.NoError(t, st.Delete(res.NewPath))
}

func BenchmarkArtifactCompressionMetrics(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		b.Run(name, func(b *testing.B) {
			defer test.MockVariableValue(&setting.Metrics.Enabled, enabled)()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, err := CompressArtifactFromReader(context.Background(), nil, nil, setting.ArtifactCompressionNone, nil, "")
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	b.Run("observe", func(b *testing.B) {
		m := newArtifactCompressionMetrics()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			m.observe(outcomeCandidate, time.Now(), nil)
		}
	})
}
