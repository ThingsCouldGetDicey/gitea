import urllib.parse, random, collections, base64, concurrent.futures, hashlib, http.client, json, os, pathlib, secrets, signal, socket, statistics, subprocess, tempfile, time, shutil
base=pathlib.Path(os.environ['BENCH_OUTPUT_DIR']).resolve()
base.mkdir(parents=True,exist_ok=True)
binary=pathlib.Path(os.environ['BENCH_GITEA_BINARY']).resolve()
assert binary.is_file() and os.access(binary,os.X_OK)
root=pathlib.Path(tempfile.mkdtemp(prefix='isolated-server-',dir=base))
with socket.socket() as s:
 s.bind(('127.0.0.1',0));port=s.getsockname()[1]
password=secrets.token_urlsafe(32)
metrics_token=secrets.token_urlsafe(32)
policy=os.environ.get('BENCH_POLICY','adaptive')
trial=os.environ.get('BENCH_TRIAL','0')
rounds=int(os.environ.get('BENCH_ROUNDS','12'))
browse_mode=os.environ.get('BENCH_BROWSE','true')=='true'
upload_workers=int(os.environ.get('BENCH_UPLOAD_WORKERS','2' if browse_mode else '1'))
slots=int(os.environ.get('BENCH_SLOTS','1'))
conf=root/'app.ini'
conf.write_text(f'''APP_NAME = Resource benchmark
RUN_MODE = prod
RUN_USER = {os.environ['USER']}
WORK_PATH = {root}
[server]
HTTP_ADDR = 127.0.0.1
HTTP_PORT = {port}
ROOT_URL = http://127.0.0.1:{port}/
APP_DATA_PATH = {root}/data
STATIC_ROOT_PATH = {os.environ.get('BENCH_STATIC_ROOT', str(binary.parent))}
DISABLE_SSH = true
OFFLINE_MODE = true
[database]
DB_TYPE = sqlite3
PATH = {root}/data/gitea.db
[repository]
ROOT = {root}/repos
[security]
INSTALL_LOCK = true
SECRET_KEY = {secrets.token_hex(32)}
[service]
DISABLE_REGISTRATION = true
[mailer]
ENABLED = false
[log]
MODE = console
LEVEL = Warn
[actions]
ENABLED = true
ARTIFACT_STORAGE_COMPRESSION = {policy}
ARTIFACT_STORAGE_COMPRESSION_CONCURRENCY = {slots}
[metrics]
ENABLED = true
TOKEN = {metrics_token}
''');conf.chmod(0o600)
env=os.environ.copy();env.update(GOMAXPROCS='2',GIT_CONFIG_NOSYSTEM='1',GIT_CONFIG_GLOBAL=str(root/'home'/'gitconfig'),HOME=str(root/'home'));(root/'home').mkdir()
cmd=[str(binary),'--work-path',str(root),'--config',str(conf),'--custom-path',str(root/'custom')]
basic='Basic '+base64.b64encode(('benchmark:'+password).encode()).decode();token=None
stage='initialization'
def run(args,extra=None):
 result=subprocess.run(args,env=env if extra is None else env|extra,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=30)
 if result.returncode:raise RuntimeError(f'command failed in {stage}: exit {result.returncode}')
 return result
def request(method,path,body=None,auth=True,headers=None):
 c=http.client.HTTPConnection('127.0.0.1',port,timeout=5);h={'Content-Type':'application/json'}
 if auth:h['Authorization']='token '+token if token else basic
 if headers:h.update(headers)
 if path.startswith('http'):
  parsed=urllib.parse.urlsplit(path);assert parsed.hostname=='127.0.0.1' and parsed.port==port;path=parsed.path+('?' + parsed.query if parsed.query else '')
 try:
  start=time.perf_counter();c.request(method,path,body if isinstance(body,bytes) else json.dumps(body) if body is not None else None,h);res=c.getresponse();data=res.read();return res.status,data,(time.perf_counter()-start)*1000
 finally:c.close()
def snap(pid):
 p=pathlib.Path('/proc')/str(pid);stat=(p/'stat').read_text().rsplit(')',1)[1].split();status={l.split(':',1)[0]:l.split(':',1)[1].strip() for l in (p/'status').read_text().splitlines() if ':' in l};io={k:int(v) for k,v in [l.split(':') for l in (p/'io').read_text().splitlines()]};hz=os.sysconf('SC_CLK_TCK');return {'cpu_seconds':(int(stat[11])+int(stat[12]))/hz,'child_cpu_seconds':(int(stat[13])+int(stat[14]))/hz,'rss_kib':int(status['VmRSS'].split()[0]),'hwm_kib':int(status['VmHWM'].split()[0]),'threads':int(status['Threads']),'io':io}
def measure(label,work):
 before=snap(proc.pid);start=time.monotonic();details=work();duration=time.monotonic()-start;after=snap(proc.pid);return {'workload':label,'seconds':duration,'cpu_seconds':after['cpu_seconds']-before['cpu_seconds'],'child_cpu_seconds':after['child_cpu_seconds']-before['child_cpu_seconds'],'rss_kib':after['rss_kib'],'high_water_kib':after['hwm_kib'],'threads':after['threads'],'io_delta':{k:after['io'][k]-before['io'][k] for k in before['io']},**details}
proc=None
try:
 stage='database migration';run(cmd+['migrate']);stage='user creation';run(cmd+['admin','user','create','--username','benchmark','--email','benchmark@example.invalid','--password',password,'--admin','--must-change-password=false'])
 with (root/'server.log').open('wb') as logfile:
  stage='server startup';proc=subprocess.Popen(cmd+['web'],env=env,stdout=logfile,stderr=subprocess.STDOUT,start_new_session=True)
  for i in range(100):
   if proc.poll() is not None:raise RuntimeError('server exited during startup')
   try:
    if request('GET','/api/v1/version',auth=False)[0]==200:break
   except OSError:pass
   time.sleep(.1)
  else:raise RuntimeError('server did not start')
  stage='token creation';status,body,_=request('POST','/api/v1/users/benchmark/tokens',{'name':'resource-benchmark','scopes':['all']});assert status==201,status;token=json.loads(body)['sha1']
  stage='fixture repository';status,_,_=request('POST','/api/v1/user/repos',{'name':'fixture','private':True,'auto_init':True});assert status==201,status
  repo=root/'checkout';git_env={'GIT_CONFIG_COUNT':'1','GIT_CONFIG_KEY_0':'http.extraHeader','GIT_CONFIG_VALUE_0':'Authorization: '+basic,'GIT_TERMINAL_PROMPT':'0'}
  run(['git','-c','credential.helper=','clone',f'http://127.0.0.1:{port}/benchmark/fixture.git',str(repo)],git_env)
  for commit in range(5):
   for i in range(20):
    data='\n'.join(f'fixture {commit} file {i} line {j} {hashlib.sha256(f"{commit}/{i}/{j}".encode()).hexdigest()[:16]}' for j in range(64))+'\n';(repo/f'file-{i:02d}.txt').write_text(data)
   run(['git','-C',str(repo),'add','.']);run(['git','-C',str(repo),'-c','user.name=Benchmark','-c','user.email=benchmark@example.invalid','commit','-m',f'Fixture {commit}'])
  stage='enable actions';assert request('PATCH','/api/v1/repos/benchmark/fixture',{'has_actions':True})[0]==200
  workflow=repo/'.gitea/workflows/benchmark.yml';workflow.parent.mkdir(parents=True);workflow.write_text('name: benchmark\non: [push]\njobs:\n  benchmark:\n    runs-on: bench\n    steps:\n      - run: echo fixture\n');run(['git','-C',str(repo),'add','.']);run(['git','-C',str(repo),'-c','user.name=Benchmark','-c','user.email=benchmark@example.invalid','commit','-m','Benchmark workflow'])
  run(['git','-C',str(repo),'push','origin','HEAD'],git_env)
  time.sleep(1)
  routes=['/api/v1/repos/benchmark/fixture','/api/v1/repos/benchmark/fixture/branches','/api/v1/repos/benchmark/fixture/commits?limit=10','/api/v1/repos/benchmark/fixture/contents/file-00.txt']
  def load():
   def one(i):
    status,body,ms=request('GET',routes[i%len(routes)]);assert status==200,(routes[i%len(routes)],status);return ms,len(body)
   with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:out=list(pool.map(one,range(120)))
   ms=sorted(x[0] for x in out);return {'requests':len(ms),'p50_ms':statistics.median(ms),'p95_ms':ms[int(.95*(len(ms)-1))],'response_bytes':sum(x[1] for x in out)}
  stage='runner registration'
  def rpc(path,body,headers=None):
   status,raw,_=request('POST',path,body,auth=False,headers=headers);assert status==200,(path,status);return json.loads(raw)
  status,raw,_=request('POST','/api/v1/repos/benchmark/fixture/actions/runners/registration-token');assert status==200,status
  reg=json.loads(raw)['token'];runner=rpc('/api/actions/runner.v1.RunnerService/Register',{'name':'benchmark','token':reg,'version':'v1.0.0','labels':['bench']})['runner'];rh={'x-runner-uuid':runner['uuid'],'x-runner-token':runner['token']}
  stage='task fetch'
  for i in range(100):
   task=rpc('/api/actions/runner.v1.RunnerService/FetchTask',{'tasksVersion':'0'},rh).get('task')
   if task:break
   time.sleep(.1)
  else:raise RuntimeError('no fixture task')
  runtime=task['context']['gitea_runtime_token'];claims=json.loads(base64.urlsafe_b64decode(runtime.split('.')[1]+'==='));ids={'workflowRunBackendId':str(claims['RunID']),'workflowJobRunBackendId':str(claims['JobID'])};ah={'Authorization':'Bearer '+runtime};prefix='/twirp/github.actions.results.api.v1.ArtifactService/'
  def art_rpc(method,body):return rpc(prefix+method,ids|body,ah)
  def metrics():
   status,body,_=request('GET','/metrics',auth=False,headers={'Authorization':'Bearer '+metrics_token});assert status==200,status
   out={}
   for line in body.decode().splitlines():
    if line.startswith('gitea_actions_artifact_compression_') or line.startswith(('go_goroutines ','go_memstats_heap_alloc_bytes ','go_memstats_alloc_bytes_total ','process_resident_memory_bytes ')):
     key,val=line.rsplit(' ',1);out[key]=float(val)
   assert 'gitea_actions_artifact_compression_published_total' in out
   return out
  stage='metrics authorization';assert request('GET','/metrics',auth=False)[0]==401;assert request('GET','/metrics',auth=False,headers={'Authorization':'Bearer incorrect'})[0]==401
  rng=random.Random(812);payloads=[(b'benchmark deterministic compressible source line\n'*100000),rng.randbytes(2*1024*1024),b'fixture secondary report\n'*80000]
  def upload(name,payload):
   start=time.perf_counter();created=art_rpc('CreateArtifact',{'version':4,'name':name,'mimeType':'application/zip'});assert created['ok'];url=created['signedUploadUrl'];created_at=time.perf_counter()
   status,_,_=request('PUT',url+'&comp=appendBlock',payload,auth=False,headers={'Content-Type':'application/octet-stream'});assert status==201,status;put_at=time.perf_counter()
   checksum='sha256:'+hashlib.sha256(payload).hexdigest();hash_at=time.perf_counter()
   final=art_rpc('FinalizeArtifact',{'name':name,'size':str(len(payload)),'hash':checksum});assert final['ok'];final_at=time.perf_counter()
   signed=art_rpc('GetSignedArtifactURL',{'name':name})['signedUrl'];end=time.perf_counter()
   return signed,{'create':(created_at-start)*1000,'put':(put_at-created_at)*1000,'client_hash':(hash_at-put_at)*1000,'finalize':(final_at-hash_at)*1000,'sign':(end-final_at)*1000,'total':(end-start)*1000}
  stage='measurements';results=[];initial=metrics()
  for i in range(rounds):
   before=metrics();row=measure('idle',lambda:(time.sleep(1) or {}));row['metrics_before']=before;row['metrics_after']=metrics();results.append(row)
   before=metrics();row=measure('API repository browse',load);row['metrics_before']=before;row['metrics_after']=metrics();results.append(row)
   def mixed():
    def reads():return load()
    with concurrent.futures.ThreadPoolExecutor(max_workers=upload_workers+int(browse_mode)) as pool:
     browse=pool.submit(reads) if browse_mode else None;uploads=[pool.submit(upload,f'trial-{i}-{j}',p) for j,p in enumerate(payloads)];urls=[f.result() for f in uploads];report=browse.result() if browse else {}
    ranges=0;full=0;lat=[]
    for (url,ms),payload in zip(urls,payloads):
     status,raw,elapsed=request('GET',url,auth=False);assert status==200 and raw==payload;full+=1;lat.append(elapsed)
     for k in range(12):
      off=(k*524287)%(len(payload)-4096);status,raw,elapsed=request('GET',url,auth=False,headers={'Range':f'bytes={off}-{off+4095}'});assert status==206 and raw==payload[off:off+4096];ranges+=1;lat.append(elapsed)
    return report|{'artifact_upload_ms':[m['total'] for _,m in urls],'upload_phases_ms':[m for _,m in urls],'full_checks':full,'range_checks':ranges,'download_p50_ms':statistics.median(lat),'download_p95_ms':sorted(lat)[int(.95*(len(lat)-1))]}
   before=metrics();row=measure('mixed browse and artifact publication/download',mixed);row['metrics_before']=before;row['metrics_after']=metrics();results.append(row)
  final=metrics();prefixm='gitea_actions_artifact_compression_';assert final[prefixm+'active']==0 and final[prefixm+'scratch_reserved_bytes']==0
  logical=final[prefixm+'published_logical_bytes_total'];stored=final[prefixm+'published_stored_bytes_total'];saved=final[prefixm+'published_saved_bytes_total'];assert logical-stored==saved
  if policy=='none':assert final[prefixm+'published_total']==0
  else:assert final[prefixm+'published_total']>0 and saved>0
  import sqlite3
  with sqlite3.connect(root/'data/gitea.db') as db:
   rows=db.execute('select file_size,file_compressed_size,storage_encoding,storage_path from action_artifact').fetchall()
  assert len(rows)==3*rounds,len(rows)
  compressed=[r for r in rows if r[2]=='zstd-seekable'];assert len(compressed)==final[prefixm+'published_total'],(len(compressed),final[prefixm+'published_total'])
  assert sum(r[0] for r in compressed)==logical and sum(r[1] for r in compressed)==stored
  storage_summary={'all_logical_bytes':sum(r[0] for r in rows),'all_stored_bytes':sum(r[1] for r in rows),'compressed_count':len(compressed),'metrics_confirmed_saved_bytes':saved}
  with binary.open('rb') as f:binary_hash=hashlib.file_digest(f,'sha256').hexdigest()
  output={'source_sha':os.environ['BENCH_SHA'],'policy':policy,'trial':trial,'storage':storage_summary,'initial_metrics':initial,'final_metrics':final,'binary_sha256':binary_hash,'goprocs':2,'rounds':rounds,'browse_concurrent':browse_mode,'upload_workers':upload_workers,'compression_slots':slots,'corpus':'5 content commits and one workflow commit, 20 files; configurable rounds of 1-second idle, 120 repository API requests, then 3 artifact uploads with optional concurrent repository browse and subsequent exact full/range downloads; configurable upload workers and compression slots; metrics enabled, local SQLite and local storage','results':results}
  (base/f'live-mixed-{policy}-{trial}.json').write_text(json.dumps(output,indent=2)+'\n');print(json.dumps({k:v for k,v in output.items() if k not in ('results','initial_metrics','final_metrics')}))
except Exception as e:
 print(f'baseline failed at {stage}: {type(e).__name__}: {str(e)}')
 if (root/'server.log').exists():
  for line in (root/'server.log').read_text(errors='replace').splitlines()[-12:]:
   if any(x in line.lower() for x in ('token','secret','password','authorization')): continue
   print(line)
 raise SystemExit(1)
finally:
 if proc is not None and proc.poll() is None:
  os.killpg(proc.pid,signal.SIGTERM)
  try:proc.wait(timeout=5)
  except subprocess.TimeoutExpired:os.killpg(proc.pid,signal.SIGKILL);proc.wait()
 shutil.rmtree(root,ignore_errors=True)
