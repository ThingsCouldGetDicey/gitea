# Native compression-aware storage — #40736

Evidence branch only, based on code head `c532dae91b5c1a23b08d702db503d5f9e97d0ba6`. No production changes beyond that head. See the prototype issue https://github.com/go-gitea/gitea/issues/40736.

## Read benchmark

`GOMAXPROCS=2 taskset -c 0,1 go test -p 2 -run '^$' -bench '^BenchmarkStorageReader$' -benchtime=100x -count=3 ./modules/zstd`

Results in `reader-bench.txt`. The benchmark compares the previous one-frame reader to the native reader on a controlled in-memory source (not network or end-to-end HTTP). Alternating access occurs within a single open reader. Sequential small reads in this benchmark fit within one frame; no full-file throughput claim. Cold open creates a new logical reader per operation.

## Real data write benchmark

Use the same corpus-generation instructions and input digest list as the earlier [#40700 qualification](https://github.com/ThingsCouldGetDicey/gitea/tree/9d88b3aca802d89cdc64bd4e661ddaafdf0fe36e/qualification/40700). Use the original corpus generated on that revision, not new source archives from this branch. Build the opt-in test binary and run it from services/actions with QUAL_CORPUS set to one of those files and QUAL_POLICY=balanced or adaptive. See the previous qualification README for the exact commands; use three separate process repetitions per corpus/policy. Same two-core affinity, GOMAXPROCS=2, nice 12, one compression slot, 256 MiB eligible-size cap and isolated local storage. Each trial verifies the full SHA-256 and 30 independently opened 4 KiB range reads. The process peak RSS includes setup, corpus, compression, full digest and range verification; it is not per-request peak memory or production server RSS. Results in adaptive-results.json.

All 18 process trials passed; the source and compiled Git inputs trade modestly larger encoded outputs for lower compression-attempt time; the deflated archive remains raw in adaptive mode. This opt-in heuristic does not guarantee a faster result on every corpus. Existing policy defaults remain unchanged. Active baseline caches and temporary buffers still depend on concurrent readers; the enhanced cache has eight slots and shared decoder concurrency is at most two. Full aggregate resource bounds, sustained mixed-workload tail latency and additional subsystems remain open.

AI-assisted qualification.
