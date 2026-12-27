#!/bin/bash
# gebruik: runtests.sh <projectmap> [parallel]   elk testbestand apart; test_battery_dispatch in 4 delen
R=$(cd "$1" && pwd) || exit 2; cd "$R"; export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$R/tests:$R"
export O=$(mktemp -d)
python3 - > $O/jobs <<'P'
import unittest,glob,os,sys,io,contextlib
for f in sorted(glob.glob('tests/test_*.py')):
    m=os.path.basename(f)[:-3]
    if m!='test_battery_dispatch': print(m,m); continue
    ids=[]
    def walk(s):
        for t in s:
            walk(t) if isinstance(t,unittest.TestSuite) else ids.append(t.id())
    with contextlib.redirect_stdout(io.StringIO()): walk(unittest.defaultTestLoader.loadTestsFromName(m))
    for i in range(4): print(f'{m}_{i+1}',*ids[i::4])
P
xargs -P "${2:-4}" -d '\n' -I{} bash -c 'set -- {}; n=$1; shift; timeout 170 python3 -m unittest "$@" >$O/$n.log 2>&1; echo $? > $O/$n.rc' < $O/jobs
python3 - <<'P'
import os,re,glob,sys
O=os.environ['O'];tot=bad=0
for f in sorted(glob.glob(O+'/*.log')):
    t=open(f).read(); rc=open(f[:-4]+'.rc').read().strip() if os.path.exists(f[:-4]+'.rc') else '?'
    m=re.search(r'Ran (\d+) test',t); n=int(m[1]) if m else 0; tot+=n
    fails=re.findall(r'^(?:ERROR|FAIL): .*',t,re.M)
    if fails or (rc not in('0','5')): bad+=1; print(rc,os.path.basename(f),n,'tests',*(['']+sorted(set(fails))[:12]),sep='\n   ')
    e=sorted(set(re.findall(r'^\w*(?:Error|Exception): .*',t,re.M)))
    if fails: print('     ',*e[:8],sep='\n      ')
print(f'{tot} tests, {bad} testbestanden met fouten, logs: {O}')
sys.exit(bool(bad))
P
