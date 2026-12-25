# CandidateLeasePublisher::promote back on the worker
p='crates/vtop-node/src/data_node.rs'; s=open(p).read()
i=s.index("impl crate::lease_agent::LeasePublisher for CandidateLeasePublisher {")
h,t=s[:i],s[i:]
a,z="beside_the_runtime(|| {","        });\n"
j=t.index(a); k=t.index(z,j)
assert "recorded_through" in t[j:k] and "finished_through" not in t[j:k]
open(p,'w').write(h+t[:j]+"(|| {"+t[j+len(a):k]+"        })();\n"+t[k+len(z):])
