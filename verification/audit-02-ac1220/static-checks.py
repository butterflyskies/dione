import json,subprocess,pathlib
new='ac1220bb06d6544316b26fee75ad49ff764a98bd'
base='64e3618913099745d4dcddb94988ff4dbac9b6f7'
old='c3f11f47c70c531a89865e855c94cfe62f25339e'
def git(*a):return subprocess.check_output(['git',*a])
assert git('rev-parse','HEAD').decode().strip()==new
assert git('merge-base',base,new).decode().strip()==base
assert git('diff','--name-only',base,new).decode().splitlines()==['CHANGELOG.md','Cargo.lock','Cargo.toml','src/codex.rs','src/codex/app_server.rs','src/mcp/dispatch.rs']
for f in ['src/codex.rs','src/codex/app_server.rs','src/mcp/dispatch.rs','Cargo.toml','Cargo.lock']:
 assert git('show',old+':'+f)==git('show',new+':'+f),f
for f in ['src/mcp/tools/messaging.rs','src/coordination.rs']:
 assert git('show',base+':'+f)==git('show',new+':'+f),f
subprocess.run(['git','diff','--check',base,new],check=True)
result={'candidate':new,'base':base,'prior_reviewed_item2':old,'item2_source_and_manifest_lock_equal_prior':True,'inherited_item1_p3_source_equal_base':True,'six_file_diff':True,'diff_check':'passed','scope':'static only; runtime pending grant'}
pathlib.Path('.openrig/audit-02-ac1220/static-results.json').write_text(json.dumps(result,indent=2)+'\n')
print('PASS exact restack source equality and six-file base diff')
