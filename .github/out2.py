import sys
D='crates/vtop-node/src/data_node.rs'; K='crates/vtop-kafka/src/gateway.rs'
T={
'candidate':(D,'result = &mut self.agent => {','result = &mut self.agent, if false => {'),
'leader':(D,'ended = end_of(agent.as_mut().map(|(_, _, task)| task)) => {','ended = end_of(agent.as_mut().map(|(_, _, task)| task)), if false => {'),
'follower':(D,'end_of(watcher_task.as_mut().map(|task| &mut task.0)).await','end_of(watcher_task.as_mut().map(|task| &mut task.0).filter(|_| false)).await'),
'standin':(D,'    let agent = if has_ended {\n','    if has_ended {\n        return;\n    }\n    let agent = if has_ended {\n'),
'drain':(D,'    if !has_drained {\n','    if !has_drained && false {\n'),
'sweep':(K,'if std::panic::catch_unwind(sweep).is_err() {','if { (sweep.0)(); false } {'),
}
import os
if sys.argv[1] in ('lead','build','follow'): sys.exit(os.system('python3 .github/out1.py '+sys.argv[1])>>8)
p,a,b=T[sys.argv[1]]; s=open(p).read(); assert s.count(a)==1,(s.count(a),a); open(p,'w').write(s.replace(a,b))
