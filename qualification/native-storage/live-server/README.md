# Live Gitea mixed workload and metrics qualification

Tested implementation: `5bda3fbd1dafe5ad11709b16e0265630c4fc13c4`; binary SHA-256 `e207f2fc302a0c8abbf1ef29fbab5db3b727476eb1c254f6efb7166f61798772`. Linux Ryzen 9 5950X, GOMAXPROCS=2 (not CPU affinity), local SQLite/local object storage, fresh loopback-only server per instance, 1 compression slot, metrics enabled with random bearer token. Three instances per policy; order adaptive/none, none/adaptive, adaptive/none. Each instance has five content commits and a workflow commit, a registered test runner, a real fetched task and server-issued artifact token. No external runner execution or production data. Six instances, 18 mixed rounds, 4320 repository API requests, 54 published artifacts, 54 full downloads and 648 exact range downloads. Metrics authorization and database reconciliation passed; active work and scratch reservations returned to zero.

Per instance: 26,991,456 logical bytes; uncompressed stored bytes 26,991,456, adaptive 6,298,584 (76.66% reduction, database-recorded representation sizes, not filesystem allocated blocks or entire server disk usage). Eighteen of 27 adaptive candidates verified; nine incompressible candidates skipped. No failed/cancelled attempts. The dataset is deliberately synthetic and compressible, not a representative production distribution. Mixed rounds contain 120 repository requests alongside three uploads (two upload workers plus browse worker), followed by sequential full/range downloads. Upload duration includes create, upload, finalize, signed URL acquisition; download p95 pools full and range requests within each round. Reported round-level medians are not pooled percentiles; upload median is across the 27 observations per policy. CPU is process CPU from /proc, child CPU separate; RSS/heap are post-workload snapshots, not peak allocations; disk writes are process write_bytes, not total system writes. Kernel read_bytes zero under warm cache; no claim of reduced physical reads. Five-second idle windows do not establish sustained idle cost. First adaptive JSON's corpus description incorrectly says three seconds and omits mixed traffic; the raw measured rows show five seconds and mixed traffic, and the remaining five reports have corrected metadata. Raw JSON files intentionally retained unchanged.

| Metric | None | Adaptive |
|---|---:|---:|
| Mixed round median wall seconds | 0.9251 | 0.9392 |
| Process CPU seconds | 0.49 | 0.55 |
| Reaped child CPU seconds | 0.80 | 0.80 |
| RSS KiB | 208556 | 229324 |
| Post-round heap bytes | 80387448 | 101501880 |
| Process write_bytes | 18681856 | 13369344 |
| Repository p95 ms | 30.3713 | 31.4112 |
| Artifact upload median ms | 112.5912 | 144.2016 |
| Download p95 ms | 1.4539 | 2.9354 |

Storage and write traffic improve at the cost of more CPU, memory and artifact latency. Keep compression opt-in. No generalized production performance or cost claim. Need larger real archive corpus, remote backends, longer idle intervals, SQL counts and representative concurrent download traffic.

## Reproduce

Build the exact tested commit (with Gitea assets available). Use Python 3.9+ and an empty directory on the desired fast filesystem. The harness starts and stops only its own isolated server, creates synthetic repositories and credentials, binds loopback, and removes its temporary instance. The published harness parameterizes the original local paths and revision label; its workload is unchanged.

```sh
export BENCH_GITEA_BINARY=/absolute/path/to/gitea
export BENCH_OUTPUT_DIR=/absolute/path/to/benchmark-output
export BENCH_SHA=$(git rev-parse HEAD)
BENCH_POLICY=adaptive BENCH_TRIAL=0 python3 live_mixed_server.py
BENCH_POLICY=none BENCH_TRIAL=0 python3 live_mixed_server.py
BENCH_POLICY=none BENCH_TRIAL=1 python3 live_mixed_server.py
BENCH_POLICY=adaptive BENCH_TRIAL=1 python3 live_mixed_server.py
BENCH_POLICY=adaptive BENCH_TRIAL=2 python3 live_mixed_server.py
BENCH_POLICY=none BENCH_TRIAL=2 python3 live_mixed_server.py
```

See `live-mixed-summary.json` and six raw instance files for resource snapshots, outcome counters, peak reservations and exact check counts. AI-assisted qualification.
