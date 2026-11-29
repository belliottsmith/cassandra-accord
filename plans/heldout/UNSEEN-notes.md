# UNSEEN faults: what each needs to do harm (held-out knowledge)

**Do not read this if you work on generation, oracles or protocol rules** (PLAN.md, "Held-out integrity"). It is kept for the coordinator, to
interpret results on the `UNSEEN` group. Extracted from checkpoint 14/15 notes (plans/archive/PLAN-checkpoints-1-17.md, item 5).

### 5. The `UNSEEN` faults (of `local/fixes-121126`) [the evaluation set; no fault-specific steering]

The notes below (from checkpoint 14) describe what each fault needs to do harm. Under the rule of "Direction", act on
them only through general mechanisms judged on the whole group (as recovery gates, item 3, are), not steering for
one fault.

At checkpoint 14, none of these was detected in 3 trials of 120s, directed and guided (1 key, `-loop-seed 51`), except
`rejected-no-medium-path` (now `TUNED`). Each is activated, so the shapes they need are reached; what is missing is the
circumstance in which the fault does harm. Most promising first:
- `reaccept-keeps-max-conflicts` (975 directed / 2219 guided activations per 3 x 120s): harm needs a conflicting B
  with `A < B < T` to PreAccept at the re-accepted replicas *after* the second Accept (`A` the first recovery's
  executeAt, `T` the second's, e.g. from `BUMP_FAR` votes), and to reach a fast quorum of replicas whose
  maxConflicts were not raised past B. B then commits at B without being in T0's deps, though `B < T`. Not
  detected either with `-ops 1-3` or `-competing-recoveries 0.75` (3 x 60s). Needs steering: hold the later plan's
  PreAccept until a competing recovery of the earlier plan has re-accepted at a later executeAt, then aim it at
  the re-accepted replicas. A general form: gate a plan's PreAccept on another plan's *recovery* Accept (a new
  `Plan.Gate`).
- `recover-skips-unstable-dep` (37630 / 47313 activations): an earlier tE with t0 in its proposed deps, not yet
  stable, with executeAt after t0, is no longer awaited. Harm needs tE's final deps to lack t0, so needs tE to be
  ACCEPTED with a proposal that is later superseded: e.g. tE's interrupted recovery B1 proposes deps with t0 to one
  replica (the only one t0's recovery quorum consults about tE) and B2 then decides deps without t0. This is the
  competing-recovery shape with the roles of the plans exchanged (t0 recovers between tE's B1 and B2).
- `recover-coord-vote-wait-rf` (30 / 1785): needs a shard with a subset electorate where the recovering
  transaction's fast path is possible only with the later privileged coordinator's vote
  (`RecoveryCoordVoteElectorateTest`). Guided search reaches it 60x as often as directed; worth a longer guided run.
- `recover-await-unstable-dep` (5 / 10, with `TrackStable` pinned): RecoverAwait only consults UNSTABLE flags for
  a later `PrivilegedCoordinatorWithDeps` transaction T1 awaited via `awaitSupersedingCoord`, committed on the slow
  path with `~T0`. Rare because T1 must be privileged with deps, use `TrackStable` and find T0 only in the Accept
  round, while T0's recovery awaits it. Raising this needs steering of T0's recovery to start after T1 commits.
- `propagate-defines-at-zero` (810 / 1848): the home store reports the definition found without installing it.
  Thought likely to be a liveness symptom only (the definition arrives later by Apply); but checkpoint 15 found no
  liveness symptom either (item 2), so it is probably harmless in our scope.
- Probably undetectable in our scope:
  - `latest-deps-tie-keeps-left` and `latest-deps-drops-coord-deps` drop a `DepsFromCoordinator` entry's
    coordinatedDeps, like `privileged-ignore-coord-deps`, which checkpoint 12 proved cannot do harm in single
    epoch runs without restarts.
  - `ready-to-execute-skips-newest` (18881 activations in 3 x 30s): its first form only skips a blocking entry that
    is not a dependency, which (having witnessed us) executes after us anyway; its second form is a liveness delay.
- Out of scope (need topology changes, several epochs, pruning or journal compaction), so no FaultBench config:
  `RECOVER_REJECTS_FOR_NON_ELECTOR` (needs an electorate change between epochs: in one epoch a privileged
  coordinator is an elector), `INVALIDATE_REQUIRES_PROMISES`, `MAX_CONFLICT_EPOCH_MAJOR_MERGE`,
  `MAX_CONFLICT_IGNORES_NEWER_EPOCH`, `PERSIST_INSUFFICIENT_EPOCHS_IS_FINAL`, `RETIRED_DRAIN_IGNORES_EMPTY`,
  `VISIT_SKIPS_TRAILING_LOADING_PRUNED`, `PARTIAL_CLEANUP_TRUNCATES` and `PROPAGATE_THROWS_ON_RETRYABLE_COMMIT`.

