# One part of the change taken out.
import sys
D='crates/vtop-node/src/data_node.rs'; L='crates/vtop-node/src/lease_agent.rs'
def swap(p,a,b,after=None):
    s=open(p).read(); i=s.index(after) if after else 0
    if not after: assert s.count(a)==1,(s.count(a),a)
    j=s.index(a,i); open(p,'w').write(s[:j]+b+s[j+len(a):])
W='''async fn on_the_worker<T>(_: &str, work: impl FnOnce() -> T) -> Result<T, String> {
    Ok(work())
}

'''
what=sys.argv[1]
if what in ('lead','build','follow'):
    after={'lead':'async fn build_leader_phase(','build':'        opened.replicas.follower_connected(node) == Some(true)','follow':'        let follow_again = async {'}[what]
    name={'lead':'"the opening of the range"','build':'"the build of the leader"','follow':'"the opening of the range"'}[what]
    swap(D,'off_the_runtime('+name,'on_the_worker('+name,after)
    swap(D,'/// The second half of [`build_leader_phase`]',W+'/// The second half of [`build_leader_phase`]')
elif what=='race':
    swap(D,'why = self.ended() => why,','why = self.ended(), if false => why,')
elif what=='agentview':
    swap(L,'Some(Arc::new(BesideTheRuntime(view)))','Some(view)')
else:
    s=open(L).read(); i=s.index('impl CandidateLocalView for BesideTheRuntime {'); k=s.index('\n}\n',i)
    j=s.index('beside_the_runtime(|| self.0.'+what,i); assert j<k
    e=s.index('\n',j); line=s[j:e]; assert line.endswith(')')
    open(L,'w').write(s[:j]+line[len('beside_the_runtime(|| '):-1]+s[e:])
