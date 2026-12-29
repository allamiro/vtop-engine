"""compare.py GROUP SPOOL FILE PART: play the same made-up histories on every state of a group. PART 0, 1, 2 have other seeds.
compare.py GROUP --shorten MINUTES: what the first one found, as short as it gets."""
import json,os,subprocess,sys,time,collections,shutil
T=os.environ['RUNNER_TEMP']; H=T+'/scratch/histories.rs'; OUT=T+'/out'; os.makedirs(OUT,exist_ok=True)
NEW='c94b9b2baef0d842434151f3fe17c0066d2e64bd'; CURE='1438a527390cca6e7a3893364fad448be94b39dd'; NEXT12='5bf003f2b09dd6b57077fb8fd20ff282d282adfc'; NEXT='1ed345e8c5c2c6edb64337a0d9f69aad7308e5cf'
OF_012=(NEW,NEXT12)
# The first one is what the others are held against.
GROUPS={'v0.12':[(NEW,'',''),(NEXT12,'','')],
        'main':[(CURE,'',''),(NEXT,'','')]}
group=sys.argv[1]
# What the reading and the earlier runs found: asked for as well.
KNOWN={'left 1':'spool s a4 fc pA a4 fG a2 pH r4 fA fc x a12 sL fc',
 'left 2':'spool s a4 fG a3 fA pH r2 fA fO x a12 sC pC',
 'finding 1, the first new batch VERIFIED':'spool s a4 fG a4 pO fG r2 fC x a12 s fG',
 'finding 1, the first new batch committed':'spool s a4 fG a4 pO fG r2 fG x a12 s fG',
 'finding 2':'spool s a4 fG a6 fC r2 fA x s fG x a12 s fG',
 'known 0':'spool s fC a1 fG r1 pA x s x sC',
 'known 1':'spool s a1 pG a4 pC r3 fG a1',
 'known 2':'spool s a4 fC fA r4 fG',
 'known 3':'spool s a2 fG a4 pA fG r6 fG s fG a1',
 'known 4':'spool s a2 fC a4 fO r6 fG',
 'known 5':'spool s a2 fC a3 pA fG r3 fG a2',
 'known 6':'spool s a2 fG a4 fA fC r6 fG x s pG',
 'known 7':'spool s a3 fC fA r2 fG a1',
 'known 8':'spool s a3 fG pH r1 pV a2 s',
 'known 9':'spool s a4 fC fG a4 fG r6 fG a1',
 'known 10':'spool s a4 fC fO r1 fG a2',
 'known 11':'spool s a4 fC fV r4 fG',
 'known 12':'spool s a1 fC a4 fG r3 pA fG x s a1',
 'known 13':'spool s a2 pM r2 fA x a1 s x s',
 'known 14':'spool s a2 fG a4 fA fC r6 fG x s fG',
 'known 15':'spool s fC a4 fG r1 a2 fG x a2 sC',
 'known 16':'spool s a4 pM fA r1 fG x o a2 s',
 'known 17':'spool s a4 fC pO r3 fG',
 'known 18':'spool s a4 fG fA a1 pC r1 fG a4',
 'known 19':'spool s a2 fG a2 pO pC r2 fG r1 fG x a2 s fG',
 'known 20':'spool s a1 fO fC r1 fG x a1 s',
 'known 21':'spool s a1 fG a1 fV r1 fC a2',
 'known 22':'spool s a2 fG a4 fC r6 fO x a1 s',
 'known 23':'spool s a4 fG pO fG r1 fC a4',
 'known 24':'spool s fG a2 pC r2 pH pO',
 'known 25':'file s a2 pC r2 pH pO',
}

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
def first(spool,file,part):
    names=[c+n for c,n,p in GROUPS[group] if build(c,c+n,p)]
    missing=len(GROUPS[group])-len(names)
    asked=[]
    if spool: asked.append(f'spool:{part*spool}:{(part+1)*spool}')
    if file: asked+=[f'file:{part*file}:{(part+1)*file}',f'whole:{part*file//2}:{(part+1)*file//2}']
    extra=[h for h in KNOWN.values() if h.startswith('spool' if spool else 'file')] if part==0 else []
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
    never={n:{h for h in u if not any(x.startswith(('LOST','PANIC')) for x in got[n][h])} for n in names}
    left={h for h in u if any(x.startswith('LEFTOUT') for n in names for x in got[n][h])}
    of=lambda hs: f'{len(hs)} (spool {sum(h.startswith("spool") for h in hs)}, file {sum(h.startswith("file") for h in hs)}, whole {sum(h.startswith("whole") for h in hs)}; with a start the ledger does not answer {sum(" sC" in h for h in hs)})'
    found={}
    for n in names: print(f'{n}: loses each time {of(always[n])}; sometimes {len(u)-len(always[n])-len(never[n])}')
    for n in names:
        for what,hs in (('with',[h for h in always[n] if ' o' in h]),('without',[h for h in always[n] if ' o' not in h])):
            print(f'   {n}: {len(hs)} of them {what} a row that a start of an earlier release closed; the shortest:',sorted(hs,key=lambda h:(len(h.split()),h))[:4])
    for n in names[1:]:
        if group=='files': break
        w=sorted(always[n]&never[base]); o=always[base]&never[n]; b=always[n]&always[base]
        some=sorted(h for h in u if h not in w and lost(got[n][h])>lost(got[base][h]))
        print(f'TABLE {n} against {base}\n   only with it: {of(w)}\n   only without it: {of(o)}\n   both: {of(b)}\n   not each time, but more often with it: {of(some)} {some[:6]}\n   left out by one of them: {len(left)}',flush=True)
        # What it costs a spool that was never written over.
        twice=lambda m,h: max([int(x.split('twice=')[1].split()[0]) for x in got[m][h] if 'twice=' in x] or [0])
        whole=[h for h in got[n] if not any(o[0]=='r' for o in h.split()[1:])]
        more=sorted((h for h in whole if twice(n,h)>twice(base,h)),key=lambda h:(len(h.split()),h))
        less=[h for h in whole if twice(n,h)<twice(base,h)]
        print(f'   never written over: {len(whole)}; more lines twice with it: {len(more)}, fewer: {len(less)}; lines {sum(twice(n,h) for h in whole)} against {sum(twice(base,h) for h in whole)}')
        for h in more[:8]: print('      more twice |',h,'|',twice(n,h),'against',twice(base,h))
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
        ok=lambda x: lost(b[x])==len(b[x]) and (g is None or not any(y.startswith(('LOST','PANIC')) for y in g[x]))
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
        for k in ('left 1','left 2','finding 1, the first new batch committed','finding 2'):
            for m in f['names']: print('shown',k,'|',m,'|',play(m,[KNOWN[k]],show=True)[KNOWN[k]][0],flush=True)
        n=GROUPS[group][-1]; n=n[0]+n[1]
        l=[h for h in f['always'].get(n,[]) if h.startswith('spool')]
        l=l[::max(1,len(l)//12)]
        print(f'== what still loses on {n}, {len(l)} of them',flush=True)
        for i,(s,k) in enumerate(shorten(l,n,None,until).most_common(12)):
            print('   ',k,'x',s,flush=True)
            if i<6: print('       ',play(n,[s],show=True)[s][0],flush=True)
if sys.argv[2]=='--show':
    names=[c+n for c,n,p in GROUPS[group] if build(c,c+n,p)]
    for h in open(T+'/scratch/show.txt').read().splitlines():
        for n in names:
            xs=play(n,[h]*5)[h]
            print('SHOW',h,'|',n[:9],'| lost',lost(xs),'of',len(xs),'|',play(n,[h],show=True)[h][0],flush=True)
    if len(names)<len(GROUPS[group]): sys.exit('not built')
elif sys.argv[2]=='--shorten': second(int(sys.argv[3]))
else: first(int(sys.argv[2]),int(sys.argv[3]),int(sys.argv[4]))
