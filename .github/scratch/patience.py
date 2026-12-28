"""Do the last lines come by themselves, once the file grows, or only at the next start?"""
import json,os,re,shutil,subprocess,time
T=os.environ['RUNNER_TEMP']; H=T+'/scratch/histories.rs'
ASKED="""file s a1 fC a2 fG r1 pH a2
file s a2 fC r2 pH
file s a2 fG a2 pH r2 fA a2
file s fG a2 pA r1 pH a1
file s a2 pC r2 pO
file s a3 fG pH a2 pC r4 a1 fA
file s a2 fC r1 pH a1
file s a4 fC a2 pH r2 fO x a4 sL fG
file s a2 pH r2 pO
file s pC a2 fG r1 fO a1
file s pC a4 fG r2 a1 a1 pM
file s a1 fC a2 fG r3 fO
file s a3 fG a1 pA r2 pM a2
file s a4 pG a4 pH r6 pO a1 a1
file s a2 fC r2 fA""".split('\n')
e='crates/vtop-cli/src/engine.rs'; s=open(e).read(); m='    mod source_matrix;\n'; assert s.count(m)==1
open(e,'w').write(s.replace(m,m+'    #[cfg(unix)]\n    mod histories;\n')); shutil.copy(H,'crates/vtop-cli/src/engine/tests/histories.rs')
o=subprocess.run('cargo test -p vtop-cli --no-default-features --lib --locked --no-run --message-format=json',shell=True,stdout=subprocess.PIPE,text=True); exe=None
for l in o.stdout.splitlines():
    if l.startswith('{'):
        m=json.loads(l)
        if m.get('reason')=='compiler-message' and m['message']['level']=='error': print(m['message']['rendered'][:3000])
        if m.get('executable') and m['target']['name'] in ('vtop_cli','vtop-cli') and m['profile']['test']: exe=m['executable']
assert exe and not o.returncode,'no build'
def left(seg):
    n=lambda x:{y or '0' for y in x.split(',')}
    c=n(re.search(r'lines ([\d,]*)',seg).group(1)); a=set()
    for g in re.findall(r'SourceCommitted \(([\d,]*)\)',seg): a|=n(g)
    return sorted(c-a,key=int)
for what,env in (('as before',{}),('30 s more',{'VTOP_PATIENCE':'120'}),('30 s more, then it grows',{'VTOP_PATIENCE':'120','VTOP_GROWS':'1'}),('it grows at once',{'VTOP_GROWS':'1'})):
    a,b=T+'/asked',T+'/answers'; open(a,'w').write('\n'.join(ASKED)+'\n'); t=time.time()
    r=subprocess.run([exe,'the_histories_that_are_asked_for','--include-ignored'],env={**os.environ,'VTOP_HISTORIES':a,'VTOP_ANSWERS':b,'TMPDIR':'/dev/shm','RUST_LOG':'off','VTOP_SHOW':'1',**env},stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    print(f'== {what}: rc {r.returncode}, {time.time()-t:.0f} s',flush=True)
    if r.returncode: print(r.stdout[-2500:])
    for l in open(b):
        _,h,x=l.rstrip('\n').split('\t'); segs=re.findall(r'\[settled (\d)\] ([^#]*)',x)
        print('  ',h,'|',x.split()[0],'|',' ; '.join(f'turn {k}: left {left(v)}{" VERIFIED waits" if " Verified" in v else ""}' for k,v in segs))
        if what!='as before': print('        ',segs[0][1][:900])
