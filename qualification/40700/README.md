# Issue #40700 — opt-in real corpus qualification

This fork-only branch is reproducibility evidence, not a proposed production change or a competing PR. Tested code: 774d1a7346a309f4ac6e0818009ae4d1724c2107 (PR #40705 head ea163b515d9f12055d48dc1949529a694500b2e6 merged with main 55f879977e1f280f3b2eca5fd08675af6e8ebe4c). Compression, codec, storage and Actions setting sources are identical to the PR head. Test added here after the run; only the opt-in skip guard and formatting differ from the executed fixture.

## Reproduction

Run from repository root on Linux, with Go and GNU time. Prepare a directory outside the checkout. The source corpus comprises tracked .go files from models, modules and services in git ls-files order, until at least 8 MiB of file contents have been collected. Make one ZIP using ZIP_STORED and one using ZIP_DEFLATED, and copy the local Git executable into the corpus directory. The exact input sizes and SHA-256 digests are below; different repository revisions or executables can change results.

```sh
export GOMAXPROCS=2
export QUAL_DIR=$(mktemp -d)
python3 - <<'PY'
import os, pathlib, subprocess, zipfile, shutil
out=pathlib.Path(os.environ['QUAL_DIR'])
files=[];total=0
for name in subprocess.check_output(['git','ls-files','models','modules','services'],text=True).splitlines():
 p=pathlib.Path(name)
 if p.suffix!='.go' or total>=8*1024*1024:continue
 files.append(p);total+=p.stat().st_size
for name,method in [('source-stored.zip',zipfile.ZIP_STORED),('source-deflated.zip',zipfile.ZIP_DEFLATED)]:
 with zipfile.ZipFile(out/name,'w',compression=method) as z:
  for p in files:z.write(p,str(p))
shutil.copyfile(shutil.which('git'),out/'git-elf.bin')
PY
go test -p 2 -c -o "$QUAL_DIR/actions.test" ./services/actions
cd services/actions
for f in "$QUAL_DIR"/*.zip "$QUAL_DIR"/*.bin; do
 for policy in none balanced maximum; do
  for trial in 1 2 3; do
   QUAL_CORPUS="$f" QUAL_POLICY="$policy" /usr/bin/time -f 'QUAL_RSS %M user=%U system=%S' taskset -c 0,1 "$QUAL_DIR/actions.test" -test.run='^TestQualificationRealArtifactCorpus$' -test.count=1 -test.v
  done
 done
done
```

Use available CPU IDs if 0,1 are not accessible. Set TMPDIR, GOCACHE and the corpus directory to appropriate storage. The test uses a new local storage fixture for each process; it does not change a running Gitea instance. This run used two CPU cores, GOMAXPROCS=2, default one compression slot, 256 MiB cap, and nice 12. SHA-256 and all 30 deterministic 4 KiB reads are verified for each process. Range timing includes open/seek/read/close on a warm local filesystem, not HTTP or remote storage. RSS is the peak of the entire test process including initialization, corpus, full verification and range reads, not incremental production heap. Allocation counts are cumulative bytes allocated during the compression attempt. None is a no-op compression attempt, not an end-to-end upload baseline.

| Input | Bytes | SHA-256 |
|---|---:|---|
| git-elf.bin | 5942936 | 3fb0340259cfa27b52d785f79e698314e0981d66046b8dd7c4b4a0da2379bde6 |
| source-deflated.zip | 2831012 | d19f4ceb76d05842c03793feab1167d0519fb115d496cdd2b17796b9222c048c |
| source-stored.zip | 8635918 | 41e862038d30e93f7e9e52e16354414dd1ba5889edcaeefc29fdee736667277b |

All 27 trials passed full digest and 30 range checks (810 total). Exact trial data in results.json. An already-compressed ZIP was retained compressed because it exceeded the meaningful savings threshold on this corpus; truly incompressible data is covered by the original regression suite. No universal storage or production memory/latency estimate is implied.

AI-assisted qualification.
