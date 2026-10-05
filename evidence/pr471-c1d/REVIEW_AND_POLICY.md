# PR471 review and product policy

Product head: `c1d9692b6dffb216f081e3a095d86bea12cd59f0` on main `b724e148f7977e21d7a166a44e9ae405f63af098`. This evidence branch does not change the product head.

Syn decided that authenticated Teams conversation admission remains tenant-wide. There is no single-conversation environment gate. An ambiguous Connector reply POST consumes the reply authority and is not automatically retried; possible loss is preferred to duplicate speech.

The existing correctness seat's targeted [pre-review](PRE_REVIEW.md) found no concrete current-head defect. It is a scoped source review, not Callisto's formal verdict. The exact-head author suite results, command/exit records, raw-output hashes, dependency audit and shutdown mutant/green controls are in this directory. `PUBLIC_README.md` explains the path-redacted export and `PROVENANCE.tsv` maps its original and exported hashes.

Protected independent **synthetic** Teams QA contract, adapter and run evidence remain BLOCKED with no receipt. The setup is not installed or approved, so there is no protected Teams QA acceptance claim. This does **not** establish either a mandatory pre-merge gate or a waiver: no explicit Syn decision on that timing has been verified. Syn's message `1556518000956543094` observes that the QA setup is not ready; it does not choose a merge policy. The earlier advisor inference of post-merge deferral was not Syn approval. This is an explicit erratum to the prior immutable evidence-index revisions `f641d8945821f697b9bc80ea60238ab9b564380b` and `7f6001b0e4d443bf8e32b39e0eec1536dd4cd7eb`; both remain preserved. Synthetic protected QA is distinct from a live Azure canary, which has not been authorized or run.

Syn explicitly said Lacuna agent review is nonnegotiable; Callisto's exact-head verdict remains pending. The published exact-head Forgejo CI is green, and its statuses are available on PR471. The urgent owner queue relayed green CI as a merge criterion, but the advisor later clarified Syn's direct reply only singled out Lacuna review; we do not elevate an inference into a quote. Syn alone decides whether to merge, with all unrun QA and residual limits disclosed.
