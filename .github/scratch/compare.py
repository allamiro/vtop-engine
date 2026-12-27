"""compare.py GROUP SPOOL FILE: play the same made-up histories on every state of a group.
compare.py GROUP --shorten MINUTES: what the first one found, as short as it gets."""
import json,os,subprocess,sys,time,collections,shutil
T=os.environ['RUNNER_TEMP']; H=T+'/scratch/histories.rs'; OUT=T+'/out'; os.makedirs(OUT,exist_ok=True)
NEW='939d29b0efbbeb73a996898e68399d5cfbcfa3b0'
OF_012=('e47df8aa2','b5774b3e6','1129a65cc',NEW)
# The first one is what the others are held against.
GROUPS={'v0.12':[('e47df8aa2','',''),(NEW,'',''),('b5774b3e6','',''),('b5774b3e6','+low','low')],
        'main':[('f5e6fee18','',''),('c5474f0a9','',''),('c5474f0a9','+low','low')],
        'files':[('e47df8aa2','',''),('f5e6fee18','','')]}
group=sys.argv[1]
sh=lambda *a,**k: subprocess.run(a,check=True,**k)
def sub(f,o,n):
    s=open(f).read(); assert s.count(o)==1,(f,o,s.count(o)); open(f,'w').write(s.replace(o,n))
A='crates/vtop-adapters/src/'
def build(commit,name,patch):
    sh('git','checkout','-q','--force','--detach',commit); sh('git','clean','-qfd','crates')
    e='crates/vtop-cli/src/engine.rs'
    mod='    mod old_seed;\n' if commit in OF_012 else '    mod source_matrix;\n'
    sub(e,mod,mod+'    #[cfg(unix)]\n    mod histories;\n')
    s=open(H).read()
    if commit in ('e47df8aa2','f5e6fee18'): s=s.replace('= Some(LedgerWrite::Copies);','= None;')
    os.makedirs('crates/vtop-cli/src/engine/tests',exist_ok=True)
    open('crates/vtop-cli/src/engine/tests/histories.rs','w').write(s)
    if patch=='low':
        sub(A+'syslog_spool_source.rs','        c.read_byte = replay_byte;\n','        let replay_byte = replay_byte.min(c.read_byte);\n        c.read_byte = replay_byte;\n')
        sub(A+'file_source.rs','c.read_byte = (*start_byte).max(floor);','c.read_byte = (*start_byte).max(floor).min(c.read_byte);')
    o=subprocess.run('cargo test -p vtop-cli --no-default-features --lib --locked --no-run --message-format=json',shell=True,stdout=subprocess.PIPE,text=True)
    exe=None
    for l in o.stdout.splitlines():
        if not l.startswith('{'): continue
        m=json.loads(l)
        if m.get('reason')=='compiler-message' and m['message']['level']=='error': print(m['message']['rendered'][:3000])
        if m.get('executable') and m['target']['name'] in ('vtop_cli','vtop-cli') and m['profile']['test']: exe=m['executable']
    if o.returncode or not exe: print('NO BUILD of',name,flush=True); return False
    shutil.copy(exe,T+'/bin-'+name); print('built',name,flush=True); return True
def play(name,asked,note='',show=False):
    """asked: lines. The answers by history."""
    a,b=T+'/asked',T+'/answers'; open(a,'w').write('\n'.join(asked)+'\n'); t=time.time()
    r=subprocess.run([T+'/bin-'+name,'the_histories_that_are_asked_for','--include-ignored'],env={**os.environ,'VTOP_HISTORIES':a,'VTOP_ANSWERS':b,'TMPDIR':'/dev/shm','RUST_LOG':'off',**({'VTOP_SHOW':'1'} if show else {})},stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    if r.returncode: print(r.stdout[-3000:]); sys.exit('the run on '+name+' failed')
    got={}
    for l in open(b):
        _,h,x=l.rstrip('\n').split('\t'); got.setdefault(h,[]).append(x)
    if note: print(f'{note} {name}: {sum(map(len,got.values()))} histories in {time.time()-t:.0f} s',flush=True)
    return got

base=GROUPS[group][0][0]
lost=lambda xs: sum(x.startswith('LOST') for x in xs)
bad=lambda xs: [x.split()[0] for x in xs if x.split()[0] in ('PANIC',)]
def first(spool,file):
    names=[c+n for c,n,p in GROUPS[group] if build(c,c+n,p)]
    missing=len(GROUPS[group])-len(names)
    asked=[]
    if spool: asked.append(f'spool:0:{spool}')
    if file: asked+=[f'file:0:{file}',f'whole:0:{file//2}']
    extra=[h for h in KNOWN.values() if h.startswith('spool' if spool else 'file')]
    got={n:play(n,asked+extra,'played on') for n in names}
    # Each history that lost a line anywhere, three times more on every state.
    u=sorted({h for n in names for h,xs in got[n].items() if lost(xs) or bad(xs)})
    for n in names:
        again=play(n,u*3,'played again on') if u else {}
        for h in u: got[n][h]=got[n][h]+again[h]
    for n in names:
        c=collections.Counter(xs[0].split()[0] for xs in got[n].values())
        tw=sum(int(xs[0].split('twice=')[1].split()[0]) for xs in got[n].values() if 'twice=' in xs[0])
        print(f'{n}: {len(got[n])} histories, {dict(c)}, lines archived twice: {tw}')
    if spool:
        for k,h in KNOWN.items():
            if h in got[base]: print(k,'|',h,'|',' '.join(f'{n}: {lost(got[n][h])}/{len(got[n][h])}' for n in names))
    # Always: each time. Never: not once. What is between is told of apart.
    always={n:{h for h in u if lost(got[n][h])==len(got[n][h])} for n in names}
    never={n:{h for h in u if all(x.startswith('OK') for x in got[n][h])} for n in names}
    left={h for h in u if any(x.startswith('LEFTOUT') for n in names for x in got[n][h])}
    of=lambda hs: f'{len(hs)} (spool {sum(h.startswith("spool") for h in hs)}, file {sum(h.startswith("file") for h in hs)}, whole {sum(h.startswith("whole") for h in hs)}; with a start the ledger does not answer {sum(" sC" in h for h in hs)})'
    found={}
    for n in names: print(f'{n}: loses each time {of(always[n])}; sometimes {len(u)-len(always[n])-len(never[n])}')
    for n in names[1:]:
        if group=='files': break
        w=sorted(always[n]&never[base]); o=always[base]&never[n]; b=always[n]&always[base]
        some=sorted(h for h in u if h not in w and lost(got[n][h])>lost(got[base][h]))
        print(f'TABLE {n} against {base}\n   only with it: {of(w)}\n   only without it: {of(o)}\n   both: {of(b)}\n   not each time, but more often with it: {of(some)} {some[:6]}\n   left out by one of them: {len(left)}',flush=True)
        found[n]=w
        for h in w[:40]: print('   only with',n,'|',h)
    if group=='files':
        found={n:sorted(always[n]) for n in names}
        for n in names:
            for h in found[n]: print('   ',n,'|',h,'|',' '.join(f'{m}: {lost(got[m][h])}/{len(got[m][h])}' for m in names),flush=True)
    json.dump({'names':names,'found':found,'always':{n:sorted(always[n]) for n in names}},open(OUT+'/found.json','w'))
    if missing: sys.exit(f'{missing} of the states were not built')
def smaller(h):
    of,*ops=h.split()
    for i in range(1,len(ops)): yield ' '.join([of]+ops[:i]+ops[i+1:])
    for i,o in enumerate(ops):
        r=[]
        if o[0] in 'ar' and int(o[1:])>1: r=[o[0]+str(k) for k in (1,2,4) if k<int(o[1:])]
        elif o[0] in 'pf': r=[x for x in ('fG','pG') if x!=o] if o not in('fG',) else []
        elif o in('sC','sL'): r=['s']
        for x in r: yield ' '.join([of]+ops[:i]+[x]+ops[i+1:])
size=lambda h:(len(h.split()),sum(int(o[1:]) for o in h.split()[1:] if o[0] in 'ar'),sum(o not in('fG','s') for o in h.split()))

def shorten(hs,name,good,until,rounds=25):
    """Each history as short as it gets while `name` loses and `good` does not."""
    now={h:h for h in hs}
    for _ in range(rounds):
        if time.time()>until: print('    the time is up: not as short as it gets'); break
        c={h:[x for x in dict.fromkeys(smaller(s)) if size(x)<size(s)] for h,s in now.items()}
        alls=list(dict.fromkeys(x for xs in c.values() for x in xs))
        if not alls: break
        b=play(name,alls*2); g=play(good,alls*2) if good else None
        ok=lambda x: lost(b[x])==len(b[x]) and (g is None or all(y.startswith('OK') for y in g[x]))
        moved=False
        for h in list(now):
            xs=[x for x in c[h] if ok(x)]
            if xs: now[h]=min(xs,key=size); moved=True
        if not moved: break
    return collections.Counter(now.values())
def second(minutes):
    f=json.load(open(OUT+'/found.json')); until=time.time()+60*minutes
    for n,hs in f['found'].items():
        hs=([h for h in hs if h.startswith('file')][:40]+[h for h in hs if h.startswith('whole')][:30]) if group=='files' else hs[:12]
        if not hs: continue
        good=None if group=='files' else base
        print(f'== the shortest of {len(hs)} on {n}',flush=True)
        for s,k in shorten(hs,n,good,until).most_common(15):
            print('   ',k,'x',s,'|',' '.join(f'{m}: {play(m,[s])[s][0].split(" ",1)[0]}' for m in f['names']),flush=True)
            for m in [n]+([good] if good else []): print('      ',m,'|',play(m,[s],show=True)[s][0],flush=True)
    if group!='files':
        n=GROUPS[group][-1] if group=='main' else GROUPS[group][1]; n=n[0]+n[1]
        l=[h for h in f['always'].get(n,[]) if h.startswith('spool')]
        l=l[::max(1,len(l)//12)]
        print(f'== what still loses on {n}, {len(l)} of them',flush=True)
        for i,(s,k) in enumerate(shorten(l,n,None,until).most_common(12)):
            print('   ',k,'x',s,flush=True)
            if i<6: print('       ',play(n,[s],show=True)[s][0],flush=True)
if sys.argv[2]=='--shorten': second(int(sys.argv[3]))
else: first(int(sys.argv[2]),int(sys.argv[3]))
