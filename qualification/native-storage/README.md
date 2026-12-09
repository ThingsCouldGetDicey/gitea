# Mixed foreground/background storage qualification — #40736

Evidence-only branch. Implementation tested at `89add489ae0ae93420a259621b7985da5d128e96`. The test harness is the one used to collect the results, with formatting and an opt-in guard added afterwards. No change to the production compression policy.

## Workload

- Input: the previously generated `source-stored.zip` from [#40700 qualification](https://github.com/ThingsCouldGetDicey/gitea/tree/9d88b3aca802d89cdc64bd4e661ddaafdf0fe36e/qualification/40700), 8,635,918 bytes, SHA-256 `41e862038d30e93f7e9e52e16354414dd1ba5889edcaeefc29fdee736667277b`.
- One balanced compressed foreground artifact; every read opens a fresh reader, seeks to a deterministic offset, reads 4096 bytes and checks exact content. 160 operations with a 1 ms sleep between operations. Each background workload compresses eight independent copies in batches of 1, 2 or 4 jobs, including stored-byte verification. No compression fallback occurred. Active-job counts and staging reservations returned to zero.
- 3 fresh test processes for each of seven conditions (none/0, balanced/1,2,4, adaptive/1,2,4). Linux, two CPU cores, GOMAXPROCS=2, nice 12, local storage. Default aggregate scratch reservation 512 MiB. No real server or production data used.
- Timing is for a closed-loop fixture (sleep after each completed read); it does not model a fixed arrival rate or queueing latency. The number of reads sampled while compression is active varies between conditions. Per-trial p99 is the nearest rank of 160 samples; reported medians are across three trials, not a pooled percentile. Process peak RSS includes setup, database fixture, corpus, all verification and readers. It is not a per-request or production server memory measurement.

## Reproduce

From repository root, set QUAL_CORPUS to the absolute path to the original source-stored ZIP (see earlier qualification). Use CPU IDs available on the test host.

```sh
export QUAL_CORPUS=/absolute/path/to/source-stored.zip
export GOMAXPROCS=2
export QUAL_BINARY=$(mktemp)
go test -p 2 -c -o "$QUAL_BINARY" ./services/actions
cd services/actions
for condition in none:0 balanced:1 balanced:2 balanced:4 adaptive:1 adaptive:2 adaptive:4; do
 for trial in 1 2 3; do
  QUAL_POLICY="${condition%:*}" QUAL_SLOTS="${condition#*:}" /usr/bin/time -f 'MIX_RSS %M user=%U system=%S' taskset -c 0,1 nice -n 12 "$QUAL_BINARY" -test.run='^TestQualificationMixedStorage$' -test.count=1 -test.v
 done
done
rm "$QUAL_BINARY"
```

## Results (median across three processes)

| Mode | Slots | Read p99 (ms) | Eight-job batch (ms) | Whole process peak RSS (MiB) |
|---|---:|---:|---:|---:|
| no background compression | 0 | 1.608 | — | 111.8 |
| balanced | 1 | 1.224 | 464.494 | 128.5 |
| balanced | 2 | 2.411 | 291.780 | 143.6 |
| balanced | 4 | 6.650 | 282.495 | 156.6 |
| adaptive | 1 | 2.435 | 457.165 | 119.1 |
| adaptive | 2 | 9.750 | 361.916 | 136.8 |
| adaptive | 4 | 21.887 | 254.541 | 143.7 |

All 21 trials and 3,360 foreground checks passed. 144 background compression attempts were verified and completed. Keep one slot as the conservative default; high concurrency is not always beneficial, and adaptive mode can worsen tail latency under saturation despite reduced process peak RSS. None of these measurements guarantees performance on another corpus, hardware or storage backend. A future foreground-aware admission/scheduling design needs fixed-arrival qualification and larger workloads before changing defaults.

AI-assisted qualification.
