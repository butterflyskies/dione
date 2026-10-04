#!/bin/sh
set -eu
export CARGO_BUILD_JOBS=2
candidate_sha=$(git rev-parse HEAD)
package_source=/workspace/user/code/dione-refactor-worker2/.openrig/audit-02-reconciled-package-source
[ ! -e "$package_source" ]
git clone --no-hardlinks --no-checkout /workspace/user/code/dione-refactor-worker2 "$package_source"
git -C "$package_source" checkout --detach "$candidate_sha"
[ -z "$(git -C "$package_source" status --porcelain)" ]
cd "$package_source"
cargo package -p dione --locked > ../audit-02-reconciled-package.log 2>&1
sh scripts/verify-public-package-privacy.sh target/package/dione-0.48.2.crate > ../audit-02-reconciled-package-privacy.log 2>&1
sha256sum target/package/dione-0.48.2.crate > ../audit-02-reconciled-package-sha256.txt
tar -xOf target/package/dione-0.48.2.crate dione-0.48.2/.cargo_vcs_info.json > ../audit-02-reconciled-package-vcs.json
[ -z "$(git status --porcelain)" ]
