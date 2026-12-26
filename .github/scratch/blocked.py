"""What an engine does whose stderr is a pipe that is open and full. A measurement, not a test."""
import os, signal, socket, subprocess, sys, tempfile, threading, time, urllib.request
b,kind=sys.argv[1:]; print('='*10,'stderr is a',kind); d=tempfile.mkdtemp(); os.mkdir(d+"/src")
open(d+"/c.yaml","w").write(f"""engine:
  name: blocked
  state_store: 'sqlite://{d}/state.db'
  work_dir: '{d}/work'
batching: {{idle_poll_interval_ms: 200}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  file:
    enabled: true
    paths: ['{d}/src/*.log']
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{d}/store'
partitioning: {{}}
""")
def files(a,b):
    for i in range(a,b): open(f"{d}/src/{i}.log","w").write(f"line {i}\n")
def get(path):
    try: return urllib.request.urlopen("http://127.0.0.1:19090"+path,timeout=5).read().decode()
    except Exception as e: return f"no answer: {e!r}"
def commits():
    t=get("/metrics"); return [l for l in t.splitlines() if l.startswith(("vtop_commits_total","vtop_last_cycle"))] or t[:200]
def waits(pid):
    out={}
    for t in os.listdir(f"/proc/{pid}/task"):
        w=subprocess.run(["sudo","cat",f"/proc/{pid}/task/{t}/wchan"],capture_output=True,text=True).stdout.strip()
        out[w]=out.get(w,0)+1
    return out
files(0,2000)
if kind=="pipe": ours,theirs=os.pipe()
else:
    pair=socket.socketpair(); ours,theirs=(x.detach() for x in pair)
p=subprocess.Popen([b,"run","--config",d+"/c.yaml"],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=theirs,env={**os.environ,"VTOP_METRICS_ADDR":"127.0.0.1:19090"})
os.close(theirs)
for s in (10,30):
    time.sleep(s); print("after",s,"s more:",commits(),"healthz:",get("/healthz")[:80],"wchan:",waits(p.pid),flush=True)
print(os.readlink(f"/proc/{p.pid}/fd/2"))
print("the reader goes on"); read=[]
def reader():
    while b"" != (x:=os.read(ours,65536)): read.append(len(x)) ; stop.wait()
stop=threading.Event(); stop.set(); threading.Thread(target=reader,daemon=True).start()
time.sleep(30); print("30 s later:",commits(),"read",sum(read),flush=True)
stop.clear(); files(2000,3500); time.sleep(30)
print("stuck again:",commits(),"wchan:",waits(p.pid),flush=True)
p.send_signal(signal.SIGTERM)
try: print("SIGTERM: ended with",p.wait(30))
except subprocess.TimeoutExpired:
    print("SIGTERM: still there after 30 s"); stop.set()
    try: print("with the reader back: ended with",p.wait(60))
    except subprocess.TimeoutExpired: print("still there after 60 s more"); p.kill()
