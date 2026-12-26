import json, sys
for l in open('build.json'):
    if l.startswith('{'):
        m = json.loads(l)
        if m.get('executable') and m['target']['name'] == sys.argv[1]: print(m['executable']); break
