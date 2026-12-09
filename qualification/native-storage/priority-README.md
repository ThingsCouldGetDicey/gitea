# Foreground-priority compression qualification — #40736

Evidence-only branch. Tested implementation is f6a543847f9925154dcdfcef0a749fbf5352aefe (only lint-inferred variable declaration and additional tests changed after measurements). This opt-in policy yields at frame-sized source/verification byte boundaries for at most 2 ms when an actual foreground compressed read is active. It does not preempt codecs, guarantee priority or bound storage/network calls. The verification reader does not count as a foreground read.

## Reproduce

Use the original stored source ZIP from #40700 qualification, 8,635,918 bytes, SHA-256 `41e862038d30e93f7e9e52e16354414dd1ba5889edcaeefc29fdee736667277b`. From the repository root on Linux:

```sh
export QUAL_CORPUS=/absolute/path/to/source-stored.zip
export GOMAXPROCS=2
export QUAL_BINARY=$(mktemp)
go test -p 2 -c -o "$QUAL_BINARY" ./services/actions
cd services/actions
for condition in balanced:1 balanced:4 adaptive:4; do
 for trial in 0 1 2; do
  if [ "$trial" = 1 ]; then order='true false'; else order='false true'; fi
  for priority in $order; do
   QUAL_PRIORITY="$priority" QUAL_POLICY="${condition%:*}" QUAL_SLOTS="${condition#*:}" /usr/bin/time -f 'MIX_RSS %M user=%U system=%S' taskset -c 0,1 nice -n 12 "$QUAL_BINARY" -test.run='^TestQualificationPriorityStorage$' -test.count=1 -test.v
  done
 done
done
rm "$QUAL_BINARY"
```

Use accessible CPU IDs and an appropriate temporary/cache directory. 320 foreground operations per process scheduled at 2 ms intervals; one serial foreground consumer catches up if behind, opening a fresh balanced-encoded reader, reading 4 KiB at deterministic offsets and checking bytes. Reported arrival-to-completion latency includes scheduling delay and accumulated backlog, not just service time. Eight background compressions per process; three repeats per condition and setting, alternating paired order. A local synthetic arrival schedule does not represent multi-client production HTTP traffic. Total 18 trials, 5,760 exact foreground checks and 144 verified background compression jobs. No output-size change within each policy. All reservations and active job counts returned to zero.

| Policy/slots | Arrival p99 off/on (ms) | Read service p99 off/on (ms) | 8-job time off/on (ms) | Peak test RSS off/on (KiB) |
|---|---:|---:|---:|---:|
| balanced/1 | 6.615 / 5.564 | 2.129 / 2.122 | 520.026 / 574.755 | 128884 / 129760 |
| balanced/4 | 41.953 / 33.715 | 12.453 / 2.920 | 274.916 / 300.408 | 170832 / 156456 |
| adaptive/4 | 44.701 / 19.390 | 12.847 / 3.204 | 254.206 / 267.607 | 154204 / 153184 |

Medians of three trial-level values, not pooled percentiles. Arrival p99 improves in these conditions while background completion slows 5.3–10.5%; retain the opt-in setting disabled by default. Further qualification on larger corpora, concurrent foreground clients, remote storage and varied CPU budgets is needed. Keep conservative default one compression slot. Complete measurements in priority-results.json.

AI-assisted qualification.
