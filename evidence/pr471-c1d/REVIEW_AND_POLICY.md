# PR471 review and product policy

Product head: `c1d9692b6dffb216f081e3a095d86bea12cd59f0` on main `b724e148f7977e21d7a166a44e9ae405f63af098`. This evidence branch does not change the product head.

Syn decided that authenticated Teams conversation admission remains tenant-wide. There is no single-conversation environment gate. An ambiguous Connector reply POST consumes the reply authority and is not automatically retried; possible loss is preferred to duplicate speech.

The existing correctness seat's targeted [pre-review](PRE_REVIEW.md) found no concrete current-head defect. It is a scoped source review, not Callisto's formal verdict. The exact-head author suite results, command/exit records, raw-output hashes, dependency audit and shutdown mutant/green controls are in this directory. `PUBLIC_README.md` explains the path-redacted export and `PROVENANCE.tsv` maps its original and exported hashes.

Protected independent **synthetic** Teams QA contract, adapter and run evidence remain BLOCKED with no receipt. They remain a pre-merge gate by default. An advisor proposed moving that work to a post-merge follow-up; Syn replied only that Lacuna agent review is nonnegotiable, so the advisor's inference of QA deferral was not Syn approval. This is an explicit erratum to the earlier immutable evidence-index revision `f641d8945821f697b9bc80ea60238ab9b564380b`; that historical commit is preserved. Synthetic protected QA is distinct from a live Azure canary, which has not been authorized or run. Forgejo CI and Callisto's exact-head review are also required before Syn considers a merge; Syn alone has merge authority.
