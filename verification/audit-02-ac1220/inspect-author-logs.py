import hashlib,json
from pathlib import Path
root=Path('/home/reviewer/code/dione-refactor-worker2/.openrig')
output=Path('.openrig/audit-02-ac1220')
names=['run-environment','commands','focused','clippy-standard','clippy-default','tests-default','clippy-feature','tests-feature','tests-oneshot-default','msrv','deny','public-package','package','package-run','package-privacy','release','prep-fmt','prep-release-hygiene']
records=[]
for name in names:
 p=root/f'audit-02-reconciled-{name}.log'; data=p.read_bytes()
 records.append({'file':p.name,'sha256':hashlib.sha256(data).hexdigest(),'bytes':len(data),'last_lines':data.decode().splitlines()[-3:]})
assert (root/'audit-02-reconciled-exit.txt').read_text().strip()=='0'
assert 'ac1220bb06d6544316b26fee75ad49ff764a98bd' in (root/'audit-02-reconciled-run-environment.log').read_text()
for file,marker in [('focused','62 tests run: 62 passed'),('tests-default','1476 tests run: 1476 passed'),('tests-feature','1488 tests run: 1488 passed'),('tests-oneshot-default','4 tests run: 4 passed'),('public-package','18 tests run: 18 passed'),('deny','advisories ok, bans ok, licenses ok, sources ok'),('package','Finished `dev` profile'),('release','Finished `release` profile')]:
 assert marker in (root/f'audit-02-reconciled-{file}.log').read_text(),file
record={'candidate':'ac1220bb06d6544316b26fee75ad49ff764a98bd','author_wrapper_exit':0,'provenance':'author executions; reviewer inspected immutable-at-time raw logs and hash snapshot, did not run full suite','logs':records}
(output/'author-log-evidence.json').write_text(json.dumps(record,indent=2)+'\n')
print(f'PASS author exact-SHA wrapper exit and {len(records)} raw log endings/hashes')
