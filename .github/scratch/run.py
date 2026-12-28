import json,os,re,subprocess,sys
ps=json.load(open(os.path.dirname(os.path.abspath(__file__))+'/parts.json'))[int(sys.argv[1])]; bad=0
def test(c,t):
    r=subprocess.run(f'cargo test {c} --locked --no-fail-fast -- {t}',shell=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    ran=sum(int(x)+int(y) for x,y in re.findall(r'test result: \w+\. (\d+) passed; (\d+) failed',r.stdout))
    return r,ran
for t in sorted({(p[4],p[5]) for p in ps}):
    r,ran=test(*t); print('WHOLE',t[1],'rc',r.returncode,'ran',ran,flush=True)
    if r.returncode or not ran: bad+=1; print(r.stdout[-2500:])
for n,f,a,b,c,t in ps:
    s=open(f).read(); assert s.count(a)==1; open(f,'w').write(s.replace(a,b))
    r,ran=test(c,t); red='test result: FAILED' in r.stdout
    print('WITHOUT',n,'|',t,'|','FAILS as it should' if red else 'STILL GREEN' if r.returncode==0 else 'NO BUILD',flush=True)
    if red: print(*['     RED '+l[:200] for l in r.stdout.splitlines() if l.endswith('... FAILED')],sep='\n')
    else: bad+=1; print(r.stdout[-1800:])
    open(f,'w').write(s)
sys.exit(bool(bad))
