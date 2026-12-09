# Upload component timing and compression-slot qualification

Adaptive buffer reuse at 4278b6702f19c800609d39799ba537bbb434565f versus 5bda3fbd1dafe5ad11709b16e0265630c4fc13c4. Same isolated loopback Gitea binaries and synthetic corpus as the previous evidence. GOMAXPROCS=2, local SQLite and local object storage, no CPU affinity. Twelve rounds per fresh instance. Each round has 1-second idle, a standalone 120-request browse workload, then three artifact uploads (with optional concurrent browse) and exact full/range downloads. Measure client-side HTTP phases separately (create, PUT, client hash, finalize, sign), and observe process-wide compression attempt duration and outcomes. No secrets or production data in result files. All eleven instances completed, 396 publications, 396 exact full downloads, 4752 exact ranges; counters reconciled with DB and reservations returned to zero.

## One-slot before/after

Three instances per binary; alternating paired order before/after, after/before, before/after. Two upload workers, two concurrent browse clients. Pooled 108 upload observations per binary; medians and p95 using the harness's discrete percentile. Medians of phases need not sum to median total. The earlier 48.3% median upload increase did not reproduce. Concurrent instance median totals before 254.29/124.65/134.46 ms vs after 144.49/146.88/141.07 ms; paired directions vary. Create, PUT and finalize all contributed to observed differences; no proof of a particular DB or scheduler cause. The compression duration counter per attempt includes skipped attempts and is not isolated codec CPU.

| Metric | Before | After |
|---|---:|---:|
| Create median ms | 59.76 | 40.40 |
| PUT median ms | 28.61 | 21.46 |
| Finalize median ms | 34.63 | 27.82 |
| Signed URL median ms | 1.37 | 1.28 |
| Total median ms | 154.02 | 143.21 |
| Total p95 ms | 399.36 | 318.15 |
| Compression counter ms/attempt | 7.015 | 5.628 |
| Verified compressed candidates | 72 | 69 |
| Slot-limit skips | 2 | 6 |

Three fewer compressible candidates stored compressed after reuse; one after instance stored 36,990,223 bytes rather than 25,194,336, while the other two had identical savings to before. All attempts preserved original bytes. Storage gains under contention are not guaranteed. Serial control: one fresh instance per binary, one upload worker and no concurrent browse, 36 uploads each; median total 88.68 -> 81.01 ms, finalize 27.93 -> 25.22 ms, compression duration 7.369 -> 5.674 ms/attempt; identical storage, no skips. This is a single control pair, not a statistically strong estimate. Do not claim the previously observed regression is fully eliminated or attributed to a proven root cause.

## Existing configuration: two slots

Three fresh current-binary instances, same concurrent workload, run after the one-slot trials (not interleaved). Set ARTIFACT_STORAGE_COMPRESSION_CONCURRENCY=2. Peak active exactly two in all three. Slot skips 6 -> 0, verified candidates 69 -> 72, each instance stored 25,194,336 of 107,965,824 logical bytes, consistent 76.66% reduction. Total median upload 143.21 -> 136.02 ms, p95 318.15 -> 324.34 ms, mixed wall 1.0445 -> 1.0436 s, browse p95 (median of rounds) 34.66 -> 34.70 ms, CPU .64 -> .65 s. Peak scratch reservations up to 6,647,295 vs 4,655,000 bytes. Median post-round RSS 249670 -> 242572 KiB, not a guarantee that higher concurrency reduces memory. Finalize p95 135.22 -> 166.88 ms. Existing one-slot default remains appropriate for conservative resource budgets; two slots is a measured option for this small local workload, not a universal recommendation. Do not add unbounded waiting or increase default limits on this evidence.

## Reproduce

Use the same two binaries and environment variables as ../adaptive-buffer-reuse, set BENCH_ROUNDS=12. For paired runs use BENCH_BROWSE=true BENCH_UPLOAD_WORKERS=2 BENCH_SLOTS=1; serial controls use false/1/1; two-slot trials use true/2/2. Output paths per condition must differ. Earlier raw JSONs omit newly added explicit worker/slot fields or have stale corpus description text; all before/after trials used two workers and one slot, serial trials one worker and one slot, two-slots trials two workers and two slots. Raw files are preserved; the portable harness description was corrected. Summary.json contains aggregate results. AI-assisted qualification.
