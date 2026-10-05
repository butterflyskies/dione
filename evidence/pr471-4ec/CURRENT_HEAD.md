# PR471 current-head correction evidence

Published product head: `4ec40c59e0a87d1195b448431f4269da3e877242`; parent correction: `8ef128c453a8bba0822089a0cd1dada394531d7f`. This separate evidence commit does not change product code.

The sanitized files here include source guards, exact-parent compile and focused tests, a corrected old-head red control, and the source-identical formatting/strict Clippy trial for the one-file current-head delta. `README.md` states the limits. `PROVENANCE.tsv` maps original raw SHA-256 values to sanitized exported SHA-256 values. The first red attempt failed to compile and is invalid behavioral evidence. The corrected red reaches poison and display assertions; ingress red was not reached. Full current-head validation belongs to Forgejo runs 330/331 and the current-head review. Protected synthetic Teams QA is blocked and unrun; merge timing remains unknown.
