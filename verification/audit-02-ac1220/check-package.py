import hashlib,json,subprocess,tarfile
from pathlib import Path
candidate='ac1220bb06d6544316b26fee75ad49ff764a98bd'
archive=Path('.openrig/audit-02-ac1220/dione-0.48.2.crate')
with tarfile.open(archive) as t:
 names=t.getnames()
 info=json.load(t.extractfile('dione-0.48.2/.cargo_vcs_info.json'))
 assert info['git']['sha1']==candidate and not info['git'].get('dirty',False)
 assert not any('/.openrig/' in n or '/target/' in n for n in names)
 for f in ['src/codex.rs','src/codex/app_server.rs','src/mcp/dispatch.rs','src/mcp/tools/messaging.rs','CHANGELOG.md','Cargo.lock']:
  assert t.extractfile('dione-0.48.2/'+f).read()==subprocess.check_output(['git','show',candidate+':'+f]),f
record={'candidate':candidate,'archive_sha256':hashlib.sha256(archive.read_bytes()).hexdigest(),'vcs':info,'member_count':len(names),'selected_source_bytes_match_exact_sha':True,'privacy_script':'exit0 on own copied archive; raw stdout in package-privacy-local.log','note':'Cargo.toml normalized by cargo package; byte equality is not asserted','provenance':'author-built archive, reviewer copied and checked'}
Path('.openrig/audit-02-ac1220/package-check.json').write_text(json.dumps(record,indent=2)+'\n')
print('PASS exact archive VCS, six selected source bytes, no .openrig/target members')
