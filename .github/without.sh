set -euo pipefail
python3 - <<'P'
import re
p='crates/vtop-node/src/colocated.rs'; s=open(p).read()
i=s.index('    let mut task = tokio::task::JoinSet::new();'); j=s.index('/// Run both roles until one stops')
s=s[:i]+'    role\n}\n\n'+s[j:]
open(p,'w').write(s)
P
git diff --stat
if cargo test -p vtop-node --locked the_metadata_role_answers 2>&1 | tee out.txt; then echo "the test passes without the change"; exit 1; fi
grep -q 'the_metadata_role_answers_while_the_data_role_opens_its_range ... FAILED' out.txt
