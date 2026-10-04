import hashlib,json,subprocess,tarfile
from pathlib import Path
archive=Path('/home/reviewer/code/dione-refactor-worker1/.openrig/audit-01-remaining/source/target/package/dione-0.48.1.crate')
sha='64e3618913099745d4dcddb94988ff4dbac9b6f7'
with tarfile.open(archive) as t:
 names=t.getnames()
 info=json.load(t.extractfile('dione-0.48.1/.cargo_vcs_info.json'))
 assert info['git']['sha1']==sha and not info['git'].get('dirty',False)
 assert not any('/.openrig/' in n or '/target/' in n for n in names)
 for f in ['src/mcp/tools/messaging.rs','CHANGELOG.md','Cargo.lock']:
  assert t.extractfile('dione-0.48.1/'+f).read()==subprocess.check_output(['git','show',sha+':'+f])
 record={'candidate':sha,'archive_sha256':hashlib.sha256(archive.read_bytes()).hexdigest(),'vcs':info,'member_count':len(names),'selected_source_bytes_match_exact_sha':True,'note':'Cargo.toml is normalized by cargo package; raw manifest byte equality is not expected.','provenance':'author archive, reviewer read-only exact-byte verification'}
Path('.openrig/house-p3-verification/package-check.json').write_text(json.dumps(record,indent=2)+'\n')
print('PASS package VCS, selected source bytes, no .openrig/target members')
