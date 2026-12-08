# Track A: tight control of the run (schedule v2)

Owner: Track A agent (`../wt-A`, branch `track-A`). PLAN.md section 7, Track A; also 6.7, 6.9 and [R §3.3-3.5].

## Status

- **2026-12-09 (items (4) and (5) of the user's 2026-12-08 decisions; checkpoint R75).** Resumed after a VM restart
  (R74's uncommitted edits were intact; rebuilt with --rerun-tasks).
  - **R74 (`a2f291e9`): the hold's AFTER_FETCH release and invalidation holders** (semantics: Design, "The hold's
    fetch release and invalidation holders", `4ed39b8b`). `holdReleaseWeights` MET/AFTER_FETCH (default 1/0) and
    `holdInvalidationChance` (default 0), keyed per hold; text `holds c w,w,w a [release=w,w] [inv=c]`. AFTER_FETCH:
    met once a reply reaches r in an AUX round of a Waiting/Home flow of X run at r, at a call after the hold
    (`Rounds.call()`); X complete -> unmet; else held until true quiescence. Invalidation holder: a round of X's, not
    R's flow (planned or not), after a BEGIN_INVALIDATE round of the same flow. Not BC's SPLIT coupling.
    Inventory (not-accept-precommitted, keys 2, 1.5k runs, holdChance 0.5 kinds 0.1/0.8/0.1, release 0/1, inv 0.5):
    `hold released after fetch` 10.2% of runs (R not at the recipient: 3.1%, BC's X case; at: 8.3%), `hold held by
    invalidation` AC 1.7%, CM 0.3% (invalidations are rare). Gates: Scenario, schedule, known-schedule identical;
    **features 3012606ce0482dce** (new FeatureCoverage item `hold-fetch-inv`; df5d89b621b8416c without it, checked
    before adding it); KnownDetections, DirectedHarness, DirectedBurnTest (x2), ParallelBenchHeldOut, RelationsTest
    (new test), LawsTest, FeatureCoverage, ExplainerSync (glossary `holds` entry updated) pass; BurnTest -s 1
    956/0/41/2/1. Smoke `bench/A-r74-smoke/ar.txt` (H vs H+F+I on control, control-privileged, not-accept-precommitted,
    keys 2, 1k runs): clean.
  - **Request R74 (written, NOT run): `bench/A-r74/request-screen.sh`** (C=a2f291e9, JOBS 3, nice 10, -Xmx1g, ~24.5
    CPU-h, cap 27; `CHUNKS4=2` saves ~4.6). Arms G6 | H (holdChance 0.5, R56 defaults: not BC's AC-weighted kinds,
    to stay general) | HF (+ release 0.5/0.5) | HI (+ invalidation 0.3); keys-1 set (4 slow faults 1.5M per arm,
    discard 0.5M) and keys-2 set (not-accept-precommitted 1M, privileged-multi-key 0.5M, discard 0.5M; the
    replica-execution-detects pair needs -data-latency, left out); Part C: HF, HI on the 9 @control configs at keys 1
    and 2, 50k each. `A-r74/summarise.py` (dirs k1/, k2/ as strata prefixes). Reading fixed in the header (F1-F3):
    X helps if X/H >= 1.33 at p < 0.05 pooled over the 7 non-discard strata, no stratum or discard counter-indication,
    Part C clean; X/G6 and H/G6 also reported; any not-accept-precommitted detection reported with its genome.
  - **Request R75 (written, NOT run): `bench/A-r75/request-tds-controls.sh`** (C=a2f291e9, JOBS 3, ~21 CPU-h, cap 24):
    the timed data store as a meta-randomised option needs no code (-data-latency is already a per-genome law, and
    `TimedDataStore.wrap` returns the plain store for a drawn chance <= 0, so an off share is a law below 0). Proposed
    generation-7 law **L7 = `-data-latency -0.6/0.3/1 -data-latency-ms 5/200`** (off in ~25% of genomes, mode 0.3).
    Controls: @control (9 configs) ParallelBench -modes directed -conformance true, 3 x 600 s per config, scenario |
    schedule x keys 1 | keys 2 (~18 CPU-h), and ActivationRates G6 150k runs per config and keys (~3 CPU-h). Reading:
    0 failures/conformance detections apart from the two known real bugs (K1 StableThenRead empty slice, K2
    0x5F4016C6), listed and counted separately; any other blocks L7. Smoke `bench/A-r75-smoke/` (L7 parses; AR
    control-epochs/control-privileged keys 2 800 runs each, PB control 40 s with conformance: clean).
  - **Queue order suggested:** R73 (control-privileged controls, ~10.5) before R74's Part C relies on it; R75 (~21)
    covers control-privileged under L7 too. **Checkpoint R75.**

- **2026-12-09 (the user's decisions 2026-12-08 14:00, items (2)-(3) for Track A; checkpoints R72, R73).**
  `track-A` fast-forwarded to directed-burntest 68fbfd8a.
  - **R72 (`3143c600`): TUNED replica-execution redefined.** @tuned has `replica-execution-detects` instead of
    `replica-execution`; `replica-execution` and `replica-execution-fixed` are ungrouped (OTHER; ReplicaExecution.ALL
    without dataStoreDetectsFutureReads is what Configure.validate forbids), kept for old reproducers and FaultFunnels.
    ParallelBench's default selector drops the two now-redundant exclusions (`@control,@tuned,@unseen,
    -privileged-multi-key,-track-stable-fixed`), so default benches now run replica-execution-detects. KnownDetections
    has no group lines (its only replica-execution line is replica-execution-detects' pinned `-data-latency` one);
    @tuned still has 16 configs. **Decision:** the TUNED config carries no `-data-latency`: its fault is reached in our
    runs only under the timed data store (B-rules: 0/40k without it), so it scores ~0 until generation 7 meta-randomises
    the store (item (4)), as the old replica-execution did in effect; the coordinator may instead add
    `-data-latency 0.5/1` to its config options (one line; changes its baseline). Gates: Fingerprints identical;
    KnownDetections, DirectedHarness, DirectedBurnTest, ParallelBenchHeldOut, FeatureCoverage pass.
  - **R73 (`4604a4ff`): privileged fast paths in controls.** (a) R's two random-setup gaps fixed behind a flag, off by
    default: `BurnTestBase.FULL_RANDOM_SETUP` (system property `accord.burn.fullRandomSetup`), directed option
    `-full-random-setup true` (ScenarioOptions.fullRandomSetup, printed in reproducers): fast-path case "both privileged
    variants" (`nextInt(0, 3)`) and the full medium-path set (`nextInt(1, values.length + 1)`). The draws are factored
    into `randomFastPaths`/`randomMediumPaths` (same draw order); `RandomSetupTest` (legacy: never both, never every
    medium path; full: both and every medium path occur). (b) New @control config **`control-privileged`**: control's
    ProtocolConfig with fastPaths and mediumPaths unpinned (drawn per run by the full setup: {U}, one privileged variant,
    both, each 1/3), options `-full-random-setup true`. Existing configs unchanged. Gates: BurnTest -s 1 956/0/41/2/1
    (flag on: 833/0/132/30/5, passes); Fingerprints identical; the 6 directed suites + RandomSetupTest + ExplainerSync
    pass. Smoke: AR G6 keys 1 1.5k runs clean (183 runs/s vs control 265); ParallelBench 1 x 60 s directed/guided,
    both directors, clean (~106k runs; `bench/A-r73-smoke-*`). FeatureCoverage: `S.fullRandomSetup` both values
    UNCOVERED (a protocol-setup draw, not a director feature).
  - **Request R73 (written, NOT run): `bench/A-r73/request-controls.sh`** (C=4604a4ff, JOBS 3, nice 10, ~10.5 CPU-h,
    cap 12): control-privileged, ParallelBench scenario|schedule x keys 1|2 (-workload keys2), 6 trials x 600 s x
    directed/guided per cell; ActivationRates G6 keys 1 1M runs, keys 2 500k. Reading fixed: 0 failures; a failure
    with the 0x5F4016C6 signature (PrivilegedCoordinatorWithDeps without the medium path; the upstream finding) is
    counted separately, confirmed by NP6 (`-deps-plus-no-medium-path with-deps`), not blocking; any other blocks.
  - **Sighting (minor):** reading FaultBench's `group(...)` helper I saw the `HELDOUT2_HARD` name list (config names
    only, no definitions or sites).

- **2026-12-09 (queue 76 read against R68's pre-set rules; pooled G6 vs TJ; checkpoint R71).** No code change (HEAD
  38a8c1c9). Pooling script and request: `bench/A-pool-g6tj/` (pool.py, summary.txt), `bench/A-r71/`.
  - **Queue 76 against R68's rules (pooled over the 4 slow faults):** coordinator's reading (F-measurement 12-08 13:21)
    **confirmed**, with two corrections of wording. (R1) fails: TJ/G6 1.12 (p 0.72), so the leave-one-out gives no
    verdict on which mechanism carries a loss: there is no reproduced loss to carry. (R3) holds for SHARED only:
    noShared/G6 0.53 (p 0.044; every slow fault in the same direction, 0.20-0.67; noShared/TJ 0.48, p 0.013): SHARED
    helps the slow faults. (R4) for noCrash 0.95, noG6 0.83 (p 0.51), noElect 1.05, noRel 1.12: **no verdict**, not
    "neutral": e.g. noG6/G6's 95% interval is ~0.49-1.40, which admits a 1.33 cost or a 0.75 help (R68 said so in
    advance: power ~2x). Discard (per-fault rule): noRel/G6 0.35 (p 3e-5) and noCrash/G6 0.56 (p 0.01) are
    counter-indications to removing the relation gene or the crash laws; either removal brings discard back to TJ's
    level (noRel/TJ 0.61 p 0.10, noCrash/TJ 0.96), so G6's discard gain needs both. No per-fault slow signal at p<0.05
    in queue 76 except noShared/TJ on medium-path-quorum (0.10) and privileged-coord-wp (0.16). Part C clean (8 x 100k).
  - **Best current estimate of G6 vs TJ** (queues 75 G6n/TJn + 76 G6/TJ: same arms, workload, topology; independent
    seeds; commits 9ffc1ac9/158c8f02 differ only in attribution and an off-by-default oracle rule; strata fault x queue,
    Mantel-Haenszel, stratified exact p): **slow 4: TJ/G6 1.43 (p 0.033; 88|61 failures), 95% ~1.03-1.98**; queue 75
    alone 1.78, queue 76 alone 1.12 (~0.70-1.80); between-queue heterogeneity z ~1.4 (p ~0.17). Queue 75 is what
    prompted the test, so the pooled value is inflated by selection; queue 76 alone is the unbiased estimate. Per fault
    pooled: privileged-coord-wp 2.54 (p 0.02; 23|9; TJ ahead in both queues, the one consistent per-fault loss),
    recover-accept-skip-wait 1.63 (p 0.19; flipped between queues), medium-path-quorum 1.19, privileged-skip-earlier-wait
    1.03. **Discard: TJ/G6 0.60 (p 0.003; 54|89).** All 5 pooled: 0.94 (p 0.6). Reading: G6 is at par with TJ
    overall, clearly ahead on discard, at most modestly behind on the slow faults, with privileged-coord-wp the only
    specific deficit (no removal explains it: noRel 1.80 (9|5) and noElect 1.26 are the only upward ones, p >= 0.4).
  - **Side observation:** both arms' discard rates are ~1.6x higher in queue 76 than in queue 75 (G6 56 vs 33 per 1M,
    p 0.015; TJ 33 vs 21, p 0.10) at equal activation (0.264/0.27 both). The commit diff 9ffc1ac9..158c8f02 has no
    behaviour change at the defaults (NP6 off; Propose/FaultBench changes are attribution counting; checked), and the
    ratio TJ/G6 is the same in both (0.64, 0.58): probably seed-range variation; stratifying by queue makes the
    pooled contrasts robust to it. Not pursued.
  - **Request R71 (written, NOT run): `bench/A-r71/request-shared.sh`** (`C=158c8f02`, JOBS 4, nice 10, ~20 CPU-h, cap
    25; `CHUNKS4=4` saves ~3.5). SHARED dose-response by failing-run rates, the same harness as queue 76: arms G6
    (fateSharedShare 0.1/0.35/0.6), Sp (0.35/0.6/0.85: +0.25 at the same u; coupled arms, laws in GEN6_LAWS order),
    S1 (1: every planned flow SHARED); the 4 slow faults 2.5M runs per arm, discard 1M; fresh seeds +10M; Part C: Sp
    and S1 on the 8 @control configs, 100k each (share > 0.6 never controlled). Reading fixed in the script header
    (D1-D4): a dose helps if X/G6 >= 1.33 at p < 0.025 with no discard/per-fault counter-indication and clean controls;
    prefer Sp over S1 unless S1/Sp >= 1.33 (p < 0.05); otherwise keep G6 as is. Power ~0.6 for 1.5x, ~0.9 for 1.9x.
    Smoke `bench/A-r71-smoke/ar.txt` (1.5k runs x 4 arms x recover-accept-skip-wait + control): arms parse, clean.
    If D1: generation 6.1 = the chosen law as default (old law as option, legacy replays pinned), confirmed on the hard
    set and @heldout2/@unseen as group scores before merge. **Alternative if the coordinator prefers no tuning now:**
    keep G6 as is (the evidence above does not show a loss that needs fixing); the privileged-coord-wp deficit would
    need ~10 CPU-h per arm for power and is not proposed.
  - **Checkpoint R71.**

- **2026-12-09 (BC's review of R69's check, Request 28 (b); checkpoint R70).** `track-A` fast-forwarded to
  directed-burntest cf34464d. **Commit `6a7bde7a`.**
  - **The deferred check, strengthened** (`ReplicaAgreement.checkData(nodes, stats, executes)`; a deferred value = a
    BlindValue at a replica with no current store that owns and can read the key):
    (a) its **base** is always compared as a prefix with every other value (bases are self-contained);
    (b) **no extra or altered append:** each append must be a write some replica applied (new per-store record
    `ListStore.applied(key)`: txnId, blind?, data, by executeAt; recorded in `ListWrite.applySync`, kept across
    restarts/clears) with the same element, by a transaction `checkCommands` found decided at that executeAt (applies
    at different replicas with the same executeAt must agree too). Not "applied here": appends also arrive by fetch
    (found by the check itself: genome 7848156936113388031, node 2 held a fetched append);
    (c) **no lost write:** every write to the key applied anywhere with executeAt in (base, latest append], whose TxnId
    is in an epoch since which the replica owns the key without a break (`ownedSince`, from RangesForEpoch) and, if
    its bootstrap has begun, at or after its bootstrap point (`bootstrapPoint`: the start of the latest run of
    `bootstrapBeganAt` entries holding the key), must be among its appends and must not be a full write. Earlier
    TxnIds (the bootstrap's smear) may be absent. BC's anchor "bootstrap point B" alone was not available: in all four
    reproducers the bootstrap had not begun (`bootstrapBeganAt` had no entry for the key), so ownership epoch anchors
    it (writes coordinated with the replica as a member);
    (d) **counted:** `OracleStats.deferredData` / `deferredUnanchored` (in its toString, so FaultBench's report line),
    Inventory `run: deferred data checks [unanchored]` (per run; checkData runs at every oracle check, so counts
    accumulate per check). Unanchored = the replica no longer owns the key: only (a)+(b) apply.
  - **Verification:** BC's four reproducers pass, with and without `-data-latency`. **Mutation:** clearing the
    replica's appends from (c)'s comparison makes all four fail with "lacks blind append ..." (anchored at owner since
    epoch 2), so (c) is live there. Inventory control-epochs (Scenario, keys 2, blind writes, 1000 runs): no failure;
    4.1% of runs defer (mean 158 checks where present), 3.7% have unanchored ones (mean 163): most deferrals are
    former owners. **Open (to BC/coordinator):** former owners could be anchored on their ownership interval
    (writes coordinated while a member); not done (unsure that a leaving replica applies those). Control check
    (`bench/A-bw-epochs-ctl4-{lat,nolat}`, control-epochs + privileged-epochs-fixed, 1 x 300 s each, ~0.33 CPU-h): no
    agreement failure; one invariant with `-data-latency` (control-epochs genome 4539422836728735246:
    `ListUpdate.apply` prev null, the class of BC's StableThenRead slice diagnosis, Request 28 (a)/(c)). Total ~0.45
    CPU-h, 1 core.
  - **Gates:** Fingerprints identical (Scenario 3b97ed3b913d544d, schedule 0e94702cd5b4de5b, known-schedule
    3cf0678e96851ea3, features df5d89b621b8416c); KnownDetections, DirectedHarness, DirectedBurnTest, FeatureCoverage,
    ExplainerSync, ParallelBenchHeldOut, WritesTest, ListStoreBlindTest pass; BurnTest -s 1 956/0/41/2/1.
  - **Requests:** none new (R68's stands). **Checkpoint R70.**

- **2026-12-08 (BC's Request 27: the blind-writes x epochs artefact; checkpoint R69).** `track-A` fast-forwarded to
  directed-burntest 7910c86f. **Commit `4d6ef1e2`.**
  - **Fix (1), the data model:** `ListStore.BlindValue` (a `Timestamped<int[]>`): the last full value written (its
    base) plus the blind appends after it as timestamped elements; `ListStore.merge` of any BlindValue takes the later
    base (validated as before) and the union of the appends after it (equal executeAt must append equal elements).
    `ListWrite.applySync`'s blind path is `ListStore.appendBlind` (a one-element BlindValue merged in), no longer an
    append to the local latest value. Fetched and local appends commute; reapply is a no-op; a later full write (a
    read-modify-write, whose read saw the appends) supersedes them. Only blind writes create a BlindValue: with blind
    writes off every path is as before. `ListStoreBlindTest` (3 tests: fetch after a local append in either order,
    two appends + fetch, reapply; full writes superseding; plain values unchanged).
  - **Fix (2), the oracle (found while verifying):** BC's four agreement reproducers did NOT involve a fetch merge:
    at the check node 3 (t0) had never fetched the key's range (not safe to read: diagnosed with a temporary probe of
    `unsafeGetSafeToRead`), so `ReplicaAgreement.checkData` compared a not-yet-bootstrapped replica's [2] with [1, 2].
    Before blind writes that was sound (a full value is the coordinator's whole list); a blind-appended value is
    replica-computed and may lack pre-bootstrap writes until its fetch completes. Now such a value (BlindValue at a
    replica with no current store that owns and can read the key) is checked only by its appends up to the
    reference (longest) value's timestamp, which must be a contiguous run of the reference (non-vacuous: t0's [2] is
    checked against [1, 2]); full values and readable replicas are compared as before. A temporary counter of union
    merges where an older incoming value changes the result found 0 in BC's 8 replays and in ~90k control runs: the
    union is correct by construction but was not what these runs needed.
  - **Verification:** `bench/BC-r23diag/repros.txt`'s four agreement lines pass, with and without `-data-latency`
    (were failing, deterministically). Control check (Scenario director, `-defaults false -keys 2 -ops 1-2
    -blind-writes 0/0.2/0.5 -conformance true`, control-epochs + privileged-epochs-fixed, loop seed 91 as BC's queue 72):
    `bench/A-bw-epochs-ctl` (2 x 300 s each, with `-data-latency 0.3/1 -data-latency-ms 5/200`, at the intermediate code
    without the deferred check): no agreement failure (BC's MTTD there was ~17 s); 2 invariants, both NOT blind-write
    related: control-epochs `Topology 3 is not ready` (the known 2026-11-20 setDone finding), and privileged-epochs-fixed
    genome 5467270987498213525: `ListUpdate.apply`'s `prev.timestamp < executeAt` invariant, which also fails with
    `-blind-writes 0` and passes without `-data-latency` (**for BC: the timed data store**; it failed before my change
    too). `bench/A-bw-epochs-ctl2` (final code, no data latency, 1 x 300 s each, ~47k runs): clean. ~0.5 CPU-h.
  - **Gates:** Fingerprints identical (Scenario 3b97ed3b913d544d, schedule 0e94702cd5b4de5b, known-schedule
    3cf0678e96851ea3, features df5d89b621b8416c: the corpora's blind-write runs have no epoch changes, so every
    replica reads its keys and values are identical); KnownDetections, DirectedHarness, DirectedBurnTest,
    FeatureCoverageTest, ExplainerSyncTest, ParallelBenchHeldOutTest, WritesTest, ListStoreBlindTest pass; BurnTest -s 1
    956/0/41/2/1.
  - **Requests:** none new; R68's leave-one-out request stands (code-independent of this fix: no epoch changes).
    Suggest: re-run queue 72's keys-2 blind-write Scenario controls at `4d6ef1e2` (BC's command) to confirm at scale.
    **Checkpoint R69.**

- **2026-12-08 (after queue 75's 2x2: which generation-6 mechanism costs; checkpoint R68).** `track-A` fast-forwarded
  to directed-burntest 158c8f02 (contains 0619f498). No code change.
  - **Generation 6 over TJ, as fields** (a reflection diff of `Schedule.Options`, `/tmp/a-diag/OptDiff`, G6 vs gen 5 +
    `A-r52/tj.params`): crashModel RUN; laws = M's crash laws (coordinatorCrashChance, firstRecoveryCrashChance,
    handoffCrashChance, recCrashSuccessorOnly, crossCrash) + recSameNodeChance + fateSharedShare (SHARED) + the relation
    laws; gapShares 0.5/0.5/0.5/1 + timeoutDelayWeights 0/1 (G6 in every run); electorateExcessWeights 1/1/2;
    electorateEdit READ (a mutation-only change: no effect on ActivationRates' fresh genomes). Nothing else differs.
  - **Request (written, NOT run): `bench/A-r68/request-loo.sh`** (`C=158c8f02`, JOBS 4, nice 10, ~34 CPU-h; `CHUNKS4=2`
    saves ~9.5). Leave-one-out arms over the G6 defaults, each checked by the diff to change only its own fields: G6,
    TJ, noCrash (crashModel LEGACY, laws minus the crash laws and recSameNodeChance: TJ's crash model; SHARED and the
    relation gene kept), noG6 (gapShares/timeoutDelayWeights at gen 5's), noElect (excess 1/1/1), noRel, noShared.
    keys 1, ops 1-4, blind writes; recover-accept-skip-wait, privileged-skip-earlier-wait, privileged-coord-wp,
    medium-path-quorum 1.5M runs per arm, discard 1M (check); fresh seeds +8M. Part C: noCrash (LEGACY with
    SHARED/relations: never controlled) on the 8 @control configs, 100k each. Smoke `bench/A-loo-smoke/`: all 8 arms
    run (1k runs x 2 faults, ~470 runs/s per arm warm), noCrash on 4 controls x 1.5k clean. `A-r68/summarise.py`
    (tested on queue 75's files relabelled): TJ/G6, noX/G6, noX/TJ per fault and pooled (stratified exact p, also
    without discard), the share of the TJ/G6 gap each removal recovers, unattributed failures (not counted).
    **Reading fixed before running** (in the script's header): R1 gap reproduces (TJ/G6 > 1, p < 0.05) else no
    verdict; R2 X costs if noX/G6 >= 1.33 with p < 0.05, carries the loss if also noX/TJ p >= 0.05 and recovered
    share >= 0.5; R3 X helps if noX/G6 <= 0.75 with p < 0.05; R4 otherwise no verdict; per-fault and discard
    counter-indications; Part C clean for noCrash. Next step by outcome: one carrier -> propose G6 minus (or
    re-tuned) X as 6.1 for a hard-set confirmation; none -> pairwise follow-up on the top two.
  - **Smoke note (explained):** medium-path-quorum's activated share at keys 1 ops 1-4 rose from 0.25 to 0.47 on the
    same seed (0x5EF00000, 1.2k runs) between 9ffc1ac9 and 158c8f02: BC's e7ee1b3b (Request 25) added
    FAST_QUORUM_MEDIUM_PATH to that config's fault set (attribution counting only; Propose.java's change is
    instrumentation). Activation shares of medium-path-quorum before and after are not comparable; failure counts are.
    Fingerprints at 158c8f02: Scenario 3b97ed3b913d544d, schedule 0e94702cd5b4de5b, features df5d89b621b8416c as at
    R67; known-schedule 3cf0678e96851ea3 (was 3cf06791e5f60584 at 9ffc1ac9; BC's merge, not mine).
  - **Requests:** the one above. **Checkpoint R68.**

- **2026-12-07 (the coordinator's decisions after queue 74; checkpoint R67).** `track-A` fast-forwarded to
  directed-burntest e6fe0345.
  - **(1) Built, `9ffc1ac9`:** `BENCH_KEYS` back to `-keys 1` (BENCH_OPTIONS = `-keys 1 -ops 1-4 -blind-writes
    0/0.2/0.5` + topology; ops stay 1-4). **Keys-2 bench set:** `ScenarioOptions.BENCH_KEYS2_OPTIONS` (the same with
    `-keys 2`), `FaultBench.KEYS2_SET` selectable as `@keys2` (not-accept-precommitted, privileged-multi-key,
    discard-preaccept-deps, replica-execution-detects, replica-execution-detects-fixed as the set's control),
    `ParallelBench -workload keys2` (base options BENCH_KEYS2_OPTIONS, configs default `@keys2`; `-workload main` the
    default). Smoke: `-workload keys2 -trials 1 -budget-seconds 4` runs the five at `-keys 2` (Options line checked).
    **`-txn-keys n`** (most keys per transaction; default 2 = `Genome.pickKeys`' historical `min(2, keyCount)`, so
    absent = legacy; printed only when not 2): at `-keys 3 -txn-keys 3` plans draw 1/2/3 keys ~1/3 each (2000 genomes);
    FeatureCoverage item `txn-keys` (` -keys 3 -txn-keys 3`, claims S.txnKeys). Not done: `-data-latency` for the
    replica-execution-detects pair in the keys-2 set (BC's option, off by default; add `-data-latency 0.5/1` per run if
    wanted). privileged-multi-key is in the set although ParallelBench's default selector excludes it ("needs
    intra-node interleaving"), as the coordinator listed it.
    - **Gates:** Scenario 3b97ed3b913d544d, schedule 0e94702cd5b4de5b, known-schedule 3cf06791e5f60584 identical;
      features **df5d89b621b8416c** (was abd6af3a4f6268c0; checked: without the new item it is abd6af3a4f6268c0);
      KnownDetections, DirectedHarness, DirectedBurnTest, FeatureCoverageTest, ExplainerSyncTest,
      ParallelBenchHeldOutTest pass; BurnTest -s 1 956/0/41/2/1. Glossary and parameters.md updated.
    - **Benchmarks note:** queue 73's gen-6 baselines (quick, hard, @unseen, @heldout2) were on the keys 1-2 mix; the
      main set needs a new keys-1 baseline, and the keys-2 set its first (suggest 8 x 600 s directed on `@keys2`, ~6.7
      CPU-h; and @control at keys 1 once more is not needed: queue 73's controls ran keys 1 and 2 separately).
  - **(2) Request (written, NOT run): `bench/A-r67/request-2x2.sh`** (`C=9ffc1ac9`, JOBS 4, nice 10, ~29 CPU-h;
    `CHUNKS4=3` saves ~6). ActivationRates `-failures true`, one interleaved process per fault and chunk, six arms:
    TJo (gen 5 + `A-r52/tj.params`, keys 1, ops 1-2, no blind writes), G6o (defaults, same workload), TJn (gen 5 + TJ,
    keys 1, ops 1-4, blind writes 0/0.2/0.5), G6n (defaults, new workload = BENCH_OPTIONS), K3 (G6n at `-keys 3`), K3x
    (K3 + `-txn-keys 3`). Fresh seeds 0x5EED0000 + 4M + k x 500k (queue 74's K1 is then an independent replicate of
    G6n); discard-preaccept-deps 1M runs per arm, the other four 2M. Part C: the 8 @control configs at K3 and K3x, 100k
    runs each (keys 3 and 3-key transactions never ran a control; smoke `bench/A-2x2-smoke/controls.txt`: 4 controls x
    1.5k runs per arm clean; `ar.txt`: the six arms on three faults, 1.2k runs each, runs/s per arm, one discard K3x
    failure, attributed). `summarise.py` (tested on queue 74's files relabelled): per fault and arm failures per
    CPU-h; contrasts G6o/TJo and G6n/TJn (the generator at each workload), TJn/TJo and G6n/G6o (the workload under
    each generator), K3/G6n, K3x/G6n, K3x/K3, per fault and pooled (stratified exact p; also pooled without discard,
    whose counts dominate), the interaction per fault, unattributed failures. **Reading, fixed before running:** an
    effect "holds" if its pooled-without-discard ratio has p < 0.05; a per-fault cost is a ratio < 0.75 with p < 0.05;
    K3/K3x are read only if Part C is clean. Smoke activation shares (1.2k runs, descriptive): G6 activates
    discard less than TJ at the old workload (0.086 vs 0.132), not at the new; K3 activates the pair faults ~0.4-0.5x
    of G6n, K3x less again (recover-accept-skip-wait 0.0075 vs 0.0267).
  - **Held-out sighting (recorded):** a `grep` of FaultBench's `.options =` lines (filtered on `h2_` but not `h2-`)
    printed one heldout2 config's options line (a `-keys 2` setting) and the HELDOUT2 group's name list. No switch
    site, description or `activatedIf` branch was read; nothing was used. Future filters add `h2-`.
  - **Requests:** (2) above; the new keys-1 and keys-2 baselines (coordinator's scheduling). **Checkpoint R67.**

- **2026-12-06 (the coordinator's task after queue 73's hard set: a Request for keys-1 vs keys-2 failing-run rates, and
  a diagnosis; checkpoint R66).** `track-A` fast-forwarded to directed-burntest e84d4691 (no code change this session).
  - **Diagnosis of the hard set (`bench/A-g6-hard`; recover-accept-skip-wait 4/8, privileged-skip-earlier-wait 5/8):**
    (a) **Half of every directed trial's runs were keys-2 genomes, and keys 2 produced none of these faults'
    detections.** Directed mode is `Search.random`: a fresh `Genome.random` per run, whose key count is drawn uniformly
    over 1-2 from its own stream, so ~50% of runs (and ~52% of CPU) are keys 2 by construction; no corpus drift. The
    detecting genomes' key counts (one-off driver `/tmp/a-diag`, `Genome.random(seed, args).keyCount` of each
    reproduce line): recover-accept-skip-wait 4/4 keys 1, privileged-skip-earlier-wait 5/5 keys 1 (also
    privileged-coord-wp 5/5 keys 1; discard-preaccept-deps 6/8 keys 2; medium-path-quorum 4 k1 / 3 k2; committed-no-wait
    2/1; fast-quorum-medium-path 1/1). Under "keys 2 fails as often per run", 9/9 keys 1 has p 0.002 (0.008 counting the
    two genomes that detected both faults once: trials 4 and 6 found the same genome at the same run index for both
    configs, since every config's trial t starts from the same loop seed; so the two faults' scores are not
    independent evidence). (b) **Keys-2 runs activate these faults about half as often per CPU-s** (smoke
    `bench/A-keys-smoke/ar*.txt`, ActivationRates gen 6, ops 1-4, blind writes, arms interleaved, 1.5k-2k runs per arm,
    no failures): runs/s K2 ~0.90x K1 (warm ~410 vs ~450); activated-run share K2/K1: recover-accept-skip-wait
    0.56 | 0.47, privileged-skip-earlier-wait 0.62 | 0.58, privileged-coord-wp 0.41, medium-path-quorum 0.49 | 0.51,
    discard 0.90. So per CPU-s K2 ~0.45-0.55x for the four, and the 50/50 mix ~0.7-0.75x K1 in activations even
    before any difference in harm per activation. (c) **runs/s** in the hard set (455-470) is not the gap's cause
    beyond ops 1-4: it matches queue 62/70's keys-1 ops-1-4 rates (460-490; the TJ/S4bO hard sets at ops 1-2 ran
    1000-1030), and queue 59 screened ops 1-4 by failing-run rates (`F62-workload`). (d) **A second, smaller factor:
    generation 6 itself at keys 1** (no blind writes, matched seeds 0x5EED0000 chunks 0-1): queue 70's MRS vs queue
    62's M, failures per 2M: recover-accept-skip-wait 9 vs 16 (p 0.23), privileged-skip-earlier-wait 12 vs 15,
    privileged-coord-wp 10 vs 14, medium-path-quorum 7 vs 11 (pooled 38 vs 56, p 0.08), discard 79 vs 50 (MRS won on
    the pooled total, which discard dominates). **Expected scores** (directed = Poisson sampling: P@600 = 1 -
    exp(-rate x 600 s)): from MRS's keys-1 rates, recover-accept-skip-wait 4.5e-6/run x 475 runs/s -> P 0.72 at keys 1,
    ~0.47 if keys 2 adds ~nothing (observed 4/8); privileged-skip-earlier-wait 6e-6 x 494 -> 0.83 | ~0.59 (observed
    5/8). So the keys mix accounts for most of the drop from the earlier 7-8/8, and the observed scores are what the
    rates predict, not a sign of a broken generator.
  - **Request (written, NOT run; the machine is full until queue 73 ends):** `bench/A-r66/request-keys-failrates.sh`
    (`C=e84d4691`; clean worktree, JOBS 4, nice 10). ActivationRates `-failures true`, generation-6 defaults, `-ops 1-4
    -blind-writes 0/0.2/0.5 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`, arms interleaved per seed in one
    process: **K1** `-keys 1`, **K2** `-keys 2`, **K1o2** `-keys 1 -ops 1-2` (optional, `ARMS=2` drops it: splits the
    loss between the keys mix and ops 1-4 under gen 6). Part A: the five faults of queue 62, 2 chunks x 1M runs per arm
    (seeds 0x5EED0000 + k x 1M, k 0-1: queue 70's seeds) ~16 CPU-h (~12 without K1o2). Part B (`EXTRA=1`, default):
    chunks 2-3 for recover-accept-skip-wait and privileged-skip-earlier-wait, K1+K2 only (~10 failures per 2M at K1 is
    too few to resolve 0.5x) ~5 CPU-h. **Total ~21 CPU-h.** `summarise.py` (tested on queue 70's files) -> `summary.txt`:
    per fault and arm runs, failures (all | attributed), CPU-h, failures per CPU-h; K2/K1 and K1o2/K1 per CPU-h with
    an exact conditional binomial p; and the 50/50 mix's predicted per-CPU-h rate relative to K1. **Marks, fixed
    before running:** keys 2 "costs" a fault if K2/K1 per CPU-h < 0.75 with p < 0.05; the mix is a net loss for the
    hard set if the mix/K1 ratio, averaged (geometric) over the five, is < 0.9. **Decision it informs** (the
    coordinator's): keep `-keys 1-2` in BENCH_OPTIONS, weight it (`-keys-weights`, e.g. 3/1), or bench keys 1 and keys
    2 as separate sets (keys-2-only faults, e.g. not-accept-precommitted/privileged-multi-key/discard k2, stay covered).
  - **Requests:** the one above. **Checkpoint R66.**

- **2026-12-06 (queue 73 step (1) done: re-record KnownDetections at generation 6; checkpoint R65).** On
  `track-A-gen6`, **`9fdaa3c6`**: `KnownDetections.SCHEDULE` = `-schedule-defaults 6`, `SCHEDULE_5` for the pinned
  lines. From `bench/A-g6-rerecord/repro-all.txt` (20 candidates, each detecting under Reproducers' replay and passing
  without its fault), the first candidate per fault, except privileged-commit-fail-stable's second (`chosen`, so
  ChosenValues stays in the baseline): instability 732163170586909539 (invariant), discard k1 -365355925706173443,
  stable-fast-ignore-promised 6009012205120136540 (invariant), privileged-commit-fail-stable -4096472190813272486
  (chosen), medium-path-quorum -3485841722458696414, privileged-skip-earlier-wait 5031658210138652144,
  privileged-coord-wp -7130561307319863799, rejected-no-medium-path -2495271138074119601, committed-no-wait
  732163170586909539, recover-accept-skip-wait 5031658210138652144, discard k2 1064973671171624683 (agreement unless
  noted). (Two genomes serve two faults each: the directed searches start every config's trial from the same loop
  seed; each line passes without its own config's faults.) **CONFORMANCE/HARD** from 5031658210138652144 (checked
  both candidates with a one-off driver): recover-accept-skip-wait conformance / hard conformance,
  privileged-skip-earlier-wait conformance / hard agreement, as at generation 5. **Pinned at generation 5:**
  fast-quorum-medium-path (not found by the directed or guided searches; Reproducers `-nearby 5000` around its gen-5
  genome at gen 6: none, ~40 s), the two privileged-multi-key "passed" regression lines, SCHEDULE_PINNED
  (propose-no-mark-unstable with TJ params; BC's replica-execution-detects with `-data-latency 0.5/1`), and
  `RecoverAwaitDiagnosis`' seeds (via `SCHEDULE_5`). `KnownDetections` main: every line as expected.
  - **Gates:** every directed test, DirectedBurnTest, WritesTest; BurnTest -s 1 956/0/41/2/1.
  - **Final generation-6 Fingerprints (track-A-gen6 `9fdaa3c6`):** Scenario **3b97ed3b913d544d**, schedule
    **0e94702cd5b4de5b**, known-schedule **3cf06791e5f60584** (was 89c18d243ec7d15d), features
    **abd6af3a4f6268c0** (was abd6c24e006b3bc3: Fingerprint's features line hashes the CONFORMANCE lines).
  - **Requests:** queue 73's (2) controls and (3) benchmarks unchanged (`C=b1cf8e4d`: KnownDetections is test-side;
    the runs are identical at `9fdaa3c6`). **Checkpoint R65.**

- **2026-12-05 late evening (the coordinator's generation-6 decision after queue 70: MRS; checkpoint R64).** `track-A`
  fast-forwarded to 0204120d. **`track-A-gen6`:** `0f798bd4` merges track-A and `directed-burntest` (BC's timed data
  store, replica-execution attribution, @control change; one conflict, `ScenarioOptions.toString`, both sides kept:
  gen-6's key range and BC's dataLatency fields); **`b1cf8e4d`** flips `GEN6_FATE_MODE_LAWS` = MS's
  `+fateSharedShare:0.1/0.35/0.6` and `GEN6_RELATION_LAWS` = MR's laws (FINAL, SPLIT, holds stay options, off);
  residual re-fits: seqClock=TAIL left to the existing `seq-clock-tail` item (insensitive in schedule-defaults-line's
  200 runs: under idle=JUMP a segment's slot rarely waits on the tail), recoveryYHeadWeights to a new features item
  `recovery-y-heads` (`-ops 2-3`, `0.3/0`; at `0.5/0.5` it was insensitive too); glossary (`relation NONE` match,
  gen-6's laws), parameters.md.
  - **Gates at `b1cf8e4d`:** every `accord.test.impl.directed.*` test (DirectedHarness, ExplainerSync, FeatureCoverage,
    KnownDetections, OperatorEffect, ParallelBenchHeldOutTest, ProtocolModelTest, LawsTest, LevelsTest, RelationsTest)
    and WritesTest pass; DirectedBurnTest x3 (nanoTime seeds); BurnTest -s 1 956/0/41/2/1.
  - **Generation-6 Fingerprints:** Scenario **3b97ed3b913d544d** (identical), schedule **0e94702cd5b4de5b** (as
    predicted at R63 for MS+MR), known-schedule **89c18d243ec7d15d** (identical: KnownDetections pins generation 5),
    features **abd6c24e006b3bc3** (over 3688 lines; new item and the merged corpora).
  - **Smoke of request (1)'s pipeline** (`bench/A-r64/smoke`, 40 s): instability detected at generation 6 in 5.8 s;
    Reproducers replays it (invariant; passed without the fault).
  - **Requests, in order (scripts in `bench/A-r64/`, all at `C=b1cf8e4d`, each from a clean worktree):**
    (1) `request-1-rerecord.sh`: the re-recording searches for R63's list, on KnownDetections' NARROW workload
    (`-defaults false`, keys 1, ops 1-2; discard also at keys 2): directed 2 x 300 s for the 11 keys-1 faults and
    discard k2, then guided 2 x 300 s for the configs not detected, then Reproducers `-nearby 20` on each trials file
    (`candidates.tsv` from the reproduce column); 2 jobs, nice 10, ~3.5-4.5 CPU-h -> `bench/A-g6-rerecord/`. I then
    re-record KnownDetections (`SCHEDULE` to `-schedule-defaults 6`, CONFORMANCE/HARD re-derived from the
    recover-accept-skip-wait and privileged-skip-earlier-wait candidates by single replays) and the known-schedule
    baseline. The two privileged-multi-key "passed" lines and SCHEDULE_PINNED stay at generation 5.
    (2) `request-2-controls.sh`: all 8 @control configs, directed+guided, 2 x 120 s, `-liveness-detects true`, keys 1
    and keys 2, on BENCH_OPTIONS (ops 1-4, blind writes), 3 jobs, ~2.1 CPU-h -> `bench/A-g6-controls-k{1,2}`.
    (3) `request-3-benchmarks.sh` (after (2) is clean; `SECTIONS` picks parts): quick 4 x 120 s (0.5 CPU-h), hard
    8 x 600 s on the 9 hard configs (12 CPU-h), @unseen powered 16 x 600 s per config (2.7 CPU-h per config, group
    scores only), @heldout2 12 x 120 s per config (0.4 CPU-h per config, group scores only); all on BENCH_OPTIONS (the
    keys 1-2 mix, ops 1-4, blind writes): a new baseline, not matched to the previous keys-1 ops-1-2 ones.
  - **Open for the coordinator:** whether KnownDetections should move to the benchmarks' workload at generation 6
    (I kept NARROW: cheaper, and its lines stay short); whether @heldout2's 12 x 120 s is discriminating enough (E's
    call). **Checkpoint R64.**

- **2026-12-05 evening (the coordinator's generation-6 decisions after queues 62/69; checkpoint R63).**
  - **Bug found and fixed on `track-A`, `92dc7123`:** a run with the relation gene did not replay from its
    materialised schedule (found flipping gen-6's relation laws with SHARED: `testLevelsMaterialised` failed on
    genome 911108454845345 at keys 2; MS alone and MR alone passed that seed only because their draws differ).
    Cause: `materialised()` wrote the anchors the relation gene set as explicit anchor genes, so the replay's
    relation compile found them "taken" (r.anchor null) and lost R's start node and Recover entry, the holds' scope
    and the crash exemption. Fix: such anchors are left to the relations line (which compiles them again). New
    `RelationsTest.materialisedReplays` (24 genomes, MRZ-like laws + SHARED + holds; failed at the first genome
    before the fix); by hand 300 more genomes (MRZ+SHARED, ops 1-4, keys 1-2; and relVersion 5, noPartnerCrash,
    OWN_ONLY, holds, FINAL, blind writes) replay. Fingerprints identical (features adcc8aa258e5375a); KnownDetections,
    DirectedHarness, DirectedBurnTest, RelationsTest, FeatureCoverage pass. **Effect on queue 70:** none on its
    counts or its reproducer lines (genome lines replay by drawing, not materialising); only minimised/explicit texts
    (Reproducers' minimisation) of MR/MRS runs were affected before the fix.
  - **`track-A-gen6`** (`52f17d72` merges track-A incl. the fix; `add4d30d`, `7575cc71`):
    - **Flipped as decided:** `BENCH_OPS` `-ops 1-4`, `BENCH_BLIND_WRITES` `-blind-writes 0/0.2/0.5`; `BENCH_KEYS`
      `-keys 1-2` and ELECTORATE READ kept. `BENCH_OPTIONS` = `-keys 1-2 -ops 1-4 -blind-writes 0/0.2/0.5 -rf 5,5,5,7
      -electorates 0.7 -votes 0.5 -gates 0.3` (RelationCensus smoke parses and runs it). Bench tools only: no
      Fingerprint change. Glossary, parameters.md.
    - **FeatureCoverage re-fit ahead of the pending flips:** seqClock=TAIL, placeAwayFromCoords=true,
      coordinatorAnchorProfileWeights, tailActionChance, crashNodeChance, voteMaxRejectChance claimed on
      schedule-defaults-line (200 runs) instead of schedule-defaults (40 runs), where MS, MR or MS+MR made them
      insensitive. **Residuals at flip time** (checked with each flip): MS+MR: seqClock=TAIL (insensitive even at
      200 runs: to look at) and recoveryYHeadWeights; MS: faultRecoveryWeights; MR: seqClock=TAIL and
      electorateEdit=READ (on schedule-guided-arrivals). DirectedBurnTest (with the fix) and OperatorEffect pass
      under each flip.
    - **Gates at `7575cc71`:** Scenario **3b97ed3b913d544d**, schedule **851b5b51ea80e2be**, known-schedule
      **89c18d243ec7d15d**, features **893ce7e5ba35810d**; KnownDetections, DirectedHarness, DirectedBurnTest,
      FeatureCoverage, ExplainerSync, OperatorEffect, ParallelBenchHeldOutTest, LawsTest, LevelsTest, WritesTest,
      RelationsTest (6) pass; BurnTest -s 1 956/0/41/2/1.
    - **Would-be schedule Fingerprints for queue 70's outcomes** (Scenario, known-schedule, features unchanged in
      each): MS **14cc2a7642c2aaef**, MR **b149a0bb8d1feb7e**, MS+MR **0e94702cd5b4de5b**; none flipped:
      851b5b51ea80e2be. (MF 14820f487828c29d, MH 28e1940d64ab1e05 for reference.)
  - **To re-record once the last two switches are set** (all of these replay unchanged today because they pin
    `-schedule-defaults 5` with the NARROW workload; re-recording = finding gen-6 detections on `BENCH_OPTIONS`, then
    `KnownDetections.SCHEDULE` to `-schedule-defaults 6` and the known-schedule baseline re-recorded):
    - `SCHEDULE_DEFAULTS` (14): instability, discard-preaccept-deps (k1), stable-fast-ignore-promised,
      privileged-commit-fail-stable, medium-path-quorum, privileged-skip-earlier-wait, privileged-coord-wp,
      rejected-no-medium-path, committed-no-wait, recover-accept-skip-wait, discard-preaccept-deps (k2),
      fast-quorum-medium-path; the two "passed" regression lines privileged-multi-key-fixed and privileged-multi-key (k2).
    - `CONFORMANCE` (2, built on the above): recover-accept-skip-wait, privileged-skip-earlier-wait.
    - `HARD` (2 of 3): recover-accept-skip-wait, privileged-skip-earlier-wait (`rejected-no-medium-path`'s HARD line
      is a Scenario-director line: unaffected).
    - `SCHEDULE_PINNED` (1): propose-no-mark-unstable pins TJ's params at generation 5 and replays as it is;
      optional (it could become a plain gen-6 line only by a new search).
    - Not affected: `SCENARIO` (Scenario director), the Scenario Fingerprint.
    - Held-out lines (U's UNSEEN sense checks, E's heldout2 group): I cannot see them; those that print
      `-schedule-defaults 5` replay, those meant to represent the default generation are for U and E to
      re-establish at gen 6. Bench baselines: controls at the gen-6 commit (all 9, both modes, `-liveness-detects
      true`, on `BENCH_OPTIONS`) before any gen-6 comparison (R53's request (a), to be written at the final commit).
  - **replica-execution, activation without failure (the coordinator's question; my reading, not measured):**
    "activated" counts runs that pass the fault's switch site; a failure also needs the harm it enables to happen and
    be checked. Per F's queue-52/62 notes the site MB reaches is the first one (blind writes executed by replicas
    without the blind-write ReadData handling); its second site needs `fastWriteExecution` MAY_BYPASS_SAFESTORE, which
    requires `dataStoreDetectsFutureReads`, which neither replica-execution config sets (both force detection off),
    so only `replica-execution-detects` (BC's Request 19, queue 63) can reach it. The missing handling guards a read
    that observes a later write (the read executing at a replica after, or while, a later conflicting write is
    applied there). In this harness data-store operations complete at once in simulated time (`withoutJitter`),
    and a later write waits locally for its earlier conflicts, so the window the handling closes may never open:
    the site runs benignly. 0 failures in 3M activated-at-5.5% runs (~165k activations) supports "not reachable
    here" rather than "rare". So detection at keys 2 is implausible through the first site; it needs the second
    site (queue 63's replica-execution-detects), or a harness change (data-store reads that take time or a read
    served after a later write's apply). A funnel at the site (BC's FaultFunnels: was a later conflicting write
    applied at the executing replica before the read?) would settle it cheaply; BC's track. I did not read the
    fault's site.
  - **Requests:** none new. Next: after queue 70, set the two switches, apply the residual re-fits, request the
    re-recording searches and the gen-6 controls. **Checkpoint R63.**

- **2026-12-05 night (the coordinator's two tasks while queues 69/70 run; checkpoint R62).** `track-A` fast-forwarded
  to 93ef9e41.
  - **(2) On `track-A`, `088e23ed`: compilation 5 of the relation gene (`relVersion` 5, NOT the default; 4 stays).**
    EARLY_ABOVE_DEP re-anchored per R's E.5 answer (E's PreAccept deps are bounded by t0(E); X enters E's deps only
    at E's Commit): R at E's Commit delivered to one or quorum-minus-one (the keyed coin), R's BeginRecovery first at
    E's committed-not-stable replicas (`R/BR REACHED(E,CM)&UNSTABLE(E)`, then any decided), E's decision rounds first
    outside R's promises (`E/CM UNREACHED(X,BR)`, so its Stable avoids Q). Fingerprints identical (features
    adcc8aa258e5375a); RelationsTest, ExplainerSync, KnownDetections pass; sanity MR|MR5 0 failed on
    control/control-epochs keys 1/2 (`bench/A-r62/AR-*.txt`). **Short prelim** (RelationCensus 60 s per arm,
    @control, ops 1-4, off | MR | MR5, `bench/A-r62/prelim.txt`): EARLY_ABOVE_DEP ACHIEVED 10.1% -> **23.1%**; B4a
    per run 0.115 off / 0.107 MR / **0.123 MR5** (1.07x off, 1.15x MR); at inferring R (`|X<=PA at Q`) 0.038 / 0.044
    / **0.052** (1.35x off). The LATE rows unchanged (B1 part 0.073 MR, 0.074 MR5). So B4a rises but stays far below
    3x: B4a is common naturally (11.5% of off's runs), so a targeted gain is diluted; not a screen candidate on its
    own. If wanted, it can join a later screen as an arm `relVersion=5`.
  - **(1) On `track-A-gen6`** (not on `track-A`): `06477fe0` merges `track-A` (088e23ed; only the notes conflicted,
    resolved to track-A's, which already hold the gen-6 notes); `2a0d7929`:
    - **ELECTORATE fix:** option `electorateEdit` (ANY = generation 5's, READ at generation 6 via the one-line switch
      `GEN6_ELECTORATE_EDIT`): the mutation redraws one of the entries the run's touched shards read (shard index
      modulo the 8 genes), computed from the genome (`DirectedBurn.topologyShape`, now shared with the run, so the
      rf/nodes/shards draws are the run's; `DirectedBurn.electorateEntriesRead`; set on the schedule, transient, by
      `Genome.mutateSchedule` and OperatorEffect; unset -> ANY's draw). Same number of random draws. OperatorEffect
      ELECTORATE changed children: **18/90 (keys 1), 15/90 (keys 2)** at generation 6, vs 1/90 and 0/90 at
      generation 5; with MF's fate modes in, 17/90 and 15/90 (R54's 0/180 artefact is gone).
    - **One-line switches** (all out): `GEN6_FATE_MODE_LAWS` (MF's, or MS's SHARED only: doc), new
      `GEN6_RELATION_LAWS` (MR's or MRZ's laws; compilation 4 and OWN_FIRST are already the defaults), new
      `GEN6_HOLDS` (MH's `holdChance=0.5,`), `GEN6_ELECTORATE_EDIT` (in), `BENCH_OPS`/`BENCH_KEYS`/
      `BENCH_BLIND_WRITES` (unchanged).
    - **Gates at `2a0d7929`:** Scenario 3b97ed3b913d544d, known-schedule 89c18d243ec7d15d identical; **schedule
      851b5b51ea80e2be** (merge alone: 7c5aa48f07b4fcbc, as before), **features 893ce7e5ba35810d** (the merge's;
      the corpora run at generation 5). KnownDetections, DirectedHarness, DirectedBurnTest x2, FeatureCoverage (claims
      `electorateEdit=READ` on schedule-guided-arrivals, `=ANY` on schedule-guided-5; schedule-guided itself was
      insensitive in 150 runs), ExplainerSync, OperatorEffect, ParallelBenchHeldOutTest, LawsTest, LevelsTest,
      WritesTest, RelationsTest pass; BurnTest -s 1 956/0/41/2/1.
    - **Would-be Fingerprints, one switch flipped at a time (checked, reverted; Scenario, known-schedule, features
      unchanged in each):** schedule with fate modes MF **14820f487828c29d** (= R53's: the guided corpora's ELECTORATE
      edits do not act under the fate modes there), MS **14cc2a7642c2aaef**, relation laws MR **b149a0bb8d1feb7e**,
      holds MH **28e1940d64ab1e05**, ELECTORATE back to ANY 7c5aa48f07b4fcbc. Tests not re-picked for the flips (R53:
      the fate-mode flip needs small FeatureCoverage re-picks).
  - **Requests:** none new. (d) is queue 69, (c) queue 70 (CHUNKS=2, MR|MS|MRS). After them: which switches flip on
    `track-A-gen6` (fate modes MF/MS, relation laws MR/MRZ, holds, ops), then the re-picks and re-recordings (R53's
    list). **Checkpoint R62.**

- **2026-12-05 late (the coordinator's go for item 1 as the last tuning step; checkpoint R61).** Fast-forwarded to
  e027b6e4. **Item 1 built, measured null, not kept:** compilation 5 (L's PreAccept and Accept holds also covering
  X's node by node, `Hold.alsoNode`). Prelim (RelationCensus 60 s per arm, v4 | v5, `bench/A-r61/prelim.txt`):
  LATE_BLIND_DECIDED ONE 12.5 | 12.5%, SOME 16.8 | 17.1%, ALL 14.9 | 15.2%; B2 misses (SOME) 11.1% | 11.0% of
  non-void. Inventory (`inv-trace.txt`): "X's node" at L's PreAccept 1.6% | 1.6% of runs. **Why** (trace refined,
  `inv-trace2.txt`, 3,000 runs): L's voter at X's node came from L's own hold **released before quiescence** (PA
  1.4%, AC 0.4% of runs), i.e. L needed X's node's vote to progress; "not held" (X's vote arriving after L's event,
  the case item 1 covered) only 0.1%, "released met" 0.1%. So no compilation version was added (relVersion stays 4);
  only the trace refinement is committed: **`76441f66`** (measurement only; Fingerprints Scenario 3b97ed3b913d544d,
  schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d, features adcc8aa258e5375a identical; KnownDetections,
  DirectedHarness, DirectedBurnTest pass). The gene's tuning ends here, per the coordinator: R's relchecks (g) and
  (h) decide whether it goes to the screen (targeted rare rows well above off; B1 3.4x at R58).
  - **The remaining B2 source is inherent to the stall:** when fates leave L short of a quorum without X's node, L
    can decide only by counting X's node. A further lever would wait for the tail's timeouts before releasing L's own
    holds; not built (the tuning is over).
  - **Requests (updated, at `76441f66`; behaviour identical to `48074d9a`, so (h)'s relcheck covers it):**
    (d) `bench/A-r61/request-controls.sh`: arms **MR and MRZ at v4** (`mr.params`, `mrz.params`, relQuiesceHolds
    OWN_FIRST), ActivationRates -failures true, 200,000 runs on the **9 controls** (the 8 +
    replica-execution-detects-fixed), keys 1/2, ops 1-4, seed 0x5EED0000, 4 runners, ~6-7 CPU-h ->
    `bench/F-MRZ4-controls/`; clean = 36 summary lines, 0 failed, no FAIL.
    (c) `bench/A-r61/request-screen.sh`: the 2x2 with SHARED (M | MR | MS | MRS), `CHUNKS=1` by default (1M runs
    per fault and arm; keys 1: the five queue-62 faults; keys 2: not-accept-precommitted, privileged-multi-key),
    ~30 CPU-h -> `bench/F-MR4-screen/`; only after (d) is clean and the relchecks show the rare rows above off.
    (e) (MRZ in the screen) is folded into (d)'s controls; add an MRZ arm to (c) if the budget allows. **Checkpoint R61.**

- **2026-12-05 later (the coordinator's task after R59's merge 9962726d: cut the extra witnessing misses from the
  releases before quiescence; checkpoint R60).** Fast-forwarded to 59579b9f. BC's not-accept-precommitted proposals
  (per-hold release after the target's fetch, the SPLIT ballot coupling, invalidation holders) NOT built, per the
  coordinator (taken to the user as too close to single-fault steering).
  **Built `48074d9a`** (Fingerprints Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule
  89c18d243ec7d15d identical; **features adcc8aa258e5375a**; KnownDetections, DirectedHarness, DirectedBurnTest x2,
  RelationsTest, ExplainerSync, LawsTest, FeatureCoverageTest pass; BurnTest -s 1 956/0/41/2/1; sanity MR|MRN 0
  failed on control/control-epochs keys 1/2, `bench/A-r60/AR-*.txt`).
  - **Measured first (the trace now counts L's Accept repliers and how X's held PreAccept was released; Inventory
    control 3,000 runs, `bench/A-r60/inv-trace.txt`):** of LATE_BLIND_DECIDED genes traced (5.6% of runs), L's voter
    knew X at L's **Accept** as **X's node** in 1.7% of runs (~30%): L's Accept to X's node is not held and its reply
    adds deps. X's PreAccept released before quiescence reached L's Accept voters in only 0.5% of runs. So R59's B2
    rise was mostly not the release order. Release order alone (prelim `prelim.txt`, v3 OLDEST | OWN_FIRST |
    OWN_ONLY): no change in ACHIEVED (SOME 13.1/13.3/13.4%).
  - **(1) Compilation 4 (`relVersion` default 4; 3 kept):** the LATE values and BRIDGE also hold **L's Accept** from
    the recipients X's PreAccept has reached until L has decided (hold `:LA`, kind ACCEPT, same anchor/scope as L's
    PreAccept hold).
  - **(2) `relQuiesceHolds`** (OLDEST = R59's, texts without the token; **OWN_FIRST, the default**; OWN_ONLY; text
    token `quiesce=<value>`): before a quiescence start, first the holds of the flow the release anchor waits on (its
    own messages), then the others; OWN_ONLY keeps the others through the quiescence start (the final "nothing else
    can happen" release still frees them). Counted `hold released before quiescence starts own|other`.
  - **Prelim (RelationCensus 40 s per arm, @control, ops 1-4, `prelim2.txt`), ACHIEVED of non-void, v3 | v4 OLDEST |
    v4 OWN_FIRST | v4 OWN_ONLY:** LATE_BLIND_DECIDED ONE 8.7 | **11.6** | 11.9 | 11.9%, SOME 13.1 | **17.0** | 17.0 |
    17.2%, ALL 12.9 | 14.1 | 14.7 | 15.4%; LATE_BLIND_ACCEPTED 20.3 | 19.5 | 19.5 | 19.0%; EARLY_ABOVE_DEP 10.1 | 10.5 |
    10.3 | 9.0%. B2 misses (SOME) 169 | 137 | 144 | 128. So compilation 4 is the gain (ONE/SOME CIs separate);
    the release order is null at this power. Inventory at v4 (`inv-trace4.txt`): "AC: X's PreAccept released before
    quiescence" 0.6% of runs (OLDEST) -> ~0.0% (OWN_FIRST, OWN_ONLY); AC: X's node 1.7 -> 0.4-0.5%. OWN_FIRST made the
    default on mechanism (it removes that witnessing path and keeps R59's other releases); OWN_ONLY not chosen (no
    measured gain, EARLY_ABOVE_DEP 9.0% the lowest, R inferring more often but achieving less: 20.4% vs 24-26%).
  - **Remaining largest witnessing source:** L's PreAccept voter is X's node (1.3-1.6% of runs at v4, ~25% of traced):
    L's PreAccept hold to X's reach released before quiescence (L needs that vote: inherent), or reaching X's node
    before X's own local PreAccept has (the hold's scope is `voted(X)` at L's event). Not built: holding L's PreAccept
    to X's node by node rather than by X's reach (`onlyNode`) would cover the second case.
  - **Request (h):** `bench/A-r60/request-relcheck.sh` at `48074d9a` (R's relcheck, 300 s per arm, arms off | MR (v4,
    OWN_FIRST) | MR3 (relVersion=3, OLDEST: R59) | MRN (OWN_ONLY); ~20 CPU-min, one JVM -> `bench/A-r60/relcheck.txt`).
    (d)/(e) still wait. **Checkpoint R60.**

- **2026-12-05 (the coordinator's decision on R58's question; checkpoint R59).** Fast-forwarded to f8e5ef17.
  **Built `bbe9eefc`: compilation 3** (`relVersion` default 3; 2 and 1 kept; Fingerprints Scenario/schedule/
  known-schedule identical, features 62aaa59fe2399d21; gates pass; BurnTest 956/0/41/2/1; sanity MR|MRC 0 failed on
  control/control-epochs keys 1/2, `bench/A-r59/AR-*.txt`).
  - **(1) R anchored on the partner's decision by any flow** (the oracle's view): an `anyFlow` anchor (text kind
    suffix `*`) counts every flow's rounds of the kind (the engine's rounds of a label already span flows and
    ballots), a decision also by Apply deliveries, and is unreachable only once the partner is complete (no
    early fallback on its coordinator's crash); the R57 "follow" is unused under it. Measured alone (prelim
    `bench/A-r59/prelim.txt`): little change (SOME reached 64%, quiescence 32%), because the quiescence starts came
    from **L stalled on the relation holds** (L's PreAccept to X's reach, X's PreAccept to all, held until L decides;
    with fates dropping others L needed a held recipient), and R's quiescence start preempted the holds' release.
    **Fix:** a live relation hold (released by an anchor) is released, oldest first, before any quiescence start.
    Then (`prelim2.txt`): SOME reached **72%** (D.4 mark 3a, >= 70%, passes), quiescence 24%; but B2 misses rose
    107 -> 186 (X's early-released PreAccept reaches L's voters before L decides). ACHIEVED: LATE_BLIND_DECIDED
    ONE/SOME/ALL 8.4/13.1/12.7%, LATE_BLIND_ACCEPTED 20.6%, EARLY_ABOVE_DEP 10.1%.
  - **(2) `relPartnerNoCrash`** (boolean, off by default; text sixth token `noPartnerCrash`): the coordinator of a
    partner whose decision a gene needs (LATE_BLIND_DECIDED's and BRIDGE's L, EARLY_COMMITTED_BLIND's E) does not
    crash (live and dead crash paths; counted `relation crash exempt <value>`). Buys (MRC vs MR, matched, 40 s):
    LATE_BLIND_DECIDED 9.5/15.5/14.7% (+1-2 points), reached 74%; the cost (fewer crash structures in those runs) is
    for the relcheck and the screen to show.
  - **Where it stands against D.4:** mark 1 (>= 50% achieved) fails for every value (best 20%); 3a now passes
    (SOME); 3b passed at R57 (quorum ~90%); 4 passed for B1 part at R58 (3.4x). The largest remaining misses for
    SOME: B2 (L witnessing X: the trade-off of releasing the holds before quiescence) and "none of the rows" (174).
  - **Request (g):** `bench/A-r59/request-relcheck.sh` at `bbe9eefc` (R's relcheck, 300 s per arm, arms off | MR |
    MRF | MRC; ~20 CPU-min, one JVM -> `bench/A-r59/relcheck.txt`). (d)/(e) still wait. **Checkpoint R59.**

- **2026-12-04 late night (the coordinator's four short checks after R57's merge 46785016; checkpoint R58).**
  Fast-forwarded to 46785016. **Built `b4f68959`** (compilation 2 refined; Fingerprints Scenario/schedule/
  known-schedule identical, features 32f6e4dffbc20b15; all gates pass; BurnTest 956/0/41/2/1; MRZ sanity 0 failed).
  Measurement counts `relation trace ...` (Inventory `bench/A-r57/inv-trace{,2}.txt`; census `prelim5.txt`).
  - **(1) How X reaches L's voters (the B2 misses):** at L's first decision, **L's coordinator was X's in 38% of
    traced LATE_BLIND_DECIDED genes** (6.8% vs 11.3% of runs): its own local vote witnesses X. Otherwise L's
    PreAccept repliers lacked X when reached (16.5% of runs; X's PreAccept/node/Home rounds first in 0.1-0.5% each).
    **Fix:** at compilation 2 a later partner coordinated at X's node is no partner for the blind values (void
    `only later conflicting coordinated at X's node`, 12.6% of runs). B2 misses (SOME) 222 -> 107.
  - **(2) E's PreAcceptOk sources for EARLY_ABOVE_DEP (B4b):** at E's first Accept, X's PreAccept had reached first
    all of E's repliers in 8.5% of runs, some in 13.9%, none in 6.1%: in ~79% of the traced Accepts at least one of
    E's voters had X before E, so the compilation does place X before E; that E's accepted deps then lack X (B4b) is
    for R's census reading or the protocol's deps rule (open question to R: are E's PreAccept deps limited to TxnIds
    below E's, and does the census read the Accept's deps?).
  - **(3) B4a spill-over:** 0.81x at R57, **0.88x** now (B4a per run 0.113 off vs 0.099 MR). Likely cause, not
    proven: the LATE holds keep X's PreAccept back until L decides, removing natural "E accepted above t0(L), deps
    hold L" cases among the other pairs; small, and within the recoveries-with-Q guard.
  - **(4) R56's four values at compilation 2:** EARLY_*_BLIND also hold X's PreAccept from every recipient until E
    has decided (E's voters lack X); BRIDGE holds L's PreAccept from X's reach until L has decided (L witnesses Z
    only); PRIVILEGED_BLIND holds X's PreAccept from L's coordinator until L has decided; the coordinator filter
    applies to all later-partner values (BRIDGE included). Not measured by the census (R's tool reads R55's values).
  - **Census prelim (40 s per arm, off|MR, @control, ops 1-4):** ACHIEVED of non-void: LATE_BLIND_DECIDED ONE 8.3%,
    SOME 12.8%, ALL 13.3%; LATE_BLIND_ACCEPTED 19.6%; EARLY_ABOVE_DEP 8.5%. Per run vs off: B1 (part) 3.4x, B3
    2.0x, B4a 0.88x. **Remaining largest loss: R starts at quiescence (38% of SOME's non-void)**, then L "pre-accepted
    at most" at Q (172): L never decided, mostly its coordinator crashing under M's crash laws
    (coordinatorCrashChance 0.2-0.9) with no recovery of L committing. Next lever (not built; it is steering, for the
    coordinator/user): a relation gene could exempt its partner's coordinator from the crash draw, or anchor R on L's
    decision by any flow including L's unplanned recoveries.
  - **Requests:** none new; (f)'s relcheck ran at R57's `6c404c87`; a rerun at `b4f68959`
    (`C=b4f68959 bench/A-r57/request-relcheck.sh`, ~15 CPU-min) would measure this step with power. **Checkpoint R58.**

- **2026-12-04 night (the coordinator's task after R56's merge 1d973541 and R's Part D: D.3's proposals; checkpoint
  R57).** `track-A` fast-forwarded to 1d973541. **Built `6c404c87`: the relation gene's compilation 2** (option
  `relVersion`, default 2; 1 = R55-R56's; text: a fifth `relations` token if > 1, absent = 1, so old texts replay;
  explicit-only genes without weights stay 1). Semantics (as built; written with the code in small measured steps):
  - **(1) Cross-flow hold for the LATE values:** X's PreAccept held from every recipient (but X's node) until L has
    decided (release anchor L/CM sent: an Accept's replies add deps too, so L/AC sent was not enough, measured), and
    L's PreAccept held from the recipients X's PreAccept has reached (e.g. X's node) until then. The hold gained a
    release by anchor (`Hold.releaseAnchor`: reached = met, never = unmet) and a reach scope (`onlyReachedBy`).
  - **(2) R where X is known:** R's start node keyed among the reachable replicas of X's shards that X's PreAccept
    has reached (`RoundEngine.relationStart`, a hook in `Starts.startNodeOf`), and its entry Recover (a drawn
    Invalidate/MaybeRecover counted `relation start entry RECOVER (drawn ...)`).
  - **(3) Anchor follow:** a relation anchor on the partner's Accept/Commit that its coordinator can no longer reach
    follows the same point on the partner's recovery rounds if a live planned recovery remains (counted), instead of
    falling back early. (A longer fixed wait was not built: early fallbacks mostly mean the point can never be met.)
  - **(4) Re-resolution by TxnId:** once X and the partner are issued, an inverted order re-resolves R's anchor and
    heads to an issued partner in the requested order (`Request.reresolvedTo`; the new request follows in the list)
    or keeps it (counted). In practice rarely possible (1.1% re-resolved vs 8.9% kept, runs with): when inverted,
    no other issued partner exists. The inversion comes from TxnIdSkew's node offsets.
  - **Measured (RelationCensus 40 s per arm, @control, ops 1-4, keys 1, off|MR; `bench/A-r57/prelim{,2,3,4}.txt`,
    each step):** ACHIEVED of non-void, R55 -> step 1 (hold to L/PA QUORUM replies) -> +L's hold -> +Recover entry,
    release at L/AC sent -> release at L/CM sent (final): LATE_BLIND_DECIDED ONE 0.7 -> 2.8 -> 3.4 -> 5.6 -> **6.9%**,
    SOME 1.0 -> 4.9 -> 5.9 -> 8.1 -> **10.6%**, ALL 0.9 -> 5.0 -> 5.7 -> 9.0 -> **11.6%**; LATE_BLIND_ACCEPTED 4.0 ->
    10.6 -> 11.9 -> 16.6 -> **14.5%**; EARLY_ABOVE_DEP 7.4 -> ~9 -> **7.9%** (unchanged: its B4b miss is not
    addressed). R with a quorum (SOME) 63% -> **91%** (invalidations 304 -> 47). **Per run vs off (matched,
    ~15k runs each):** B1 part 0.018 -> 0.065 (**3.6x**), B1 all 0.023 -> 0.062 (2.7x), B3 0.040 -> 0.079 (2.0x),
    **B4a 0.113 -> 0.092 (0.81x: spill-over, down)**; recoveries with Q +0.6%. So D.4 marks 3b (quorum) and 5
    (recoveries) pass; 4 passes for B1 part only; 1 (>= 50% achieved) fails everywhere.
  - **Still missing (largest rows):** LATE_BLIND_DECIDED/SOME's misses are still mostly **B2, L decided witnessing X
    (222)**: L sees X despite the holds. Suspects (not checked): L coordinated at X's node (the `Y_COORD`
    coordinator role), or X known to L's voters through another flow (X's recovery, a fetch, the progress log). R's
    anchor reached ~60%, quiescence fallback ~35% (the anchor follows L's recovery, which may never reach the point).
    B4a's fall suggests the LATE holds delay X and so remove natural B4a cases.
  - Gates: Fingerprints **Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d
    identical; features 404a695efc04287d** (relation-gene's runs at v2, its new claim relVersion COVERED 38/100).
    RelationsTest, ExplainerSync, LawsTest, FeatureCoverageTest, KnownDetections, DirectedHarness, DirectedBurnTest
    pass; BurnTest -s 1 956/0/41/2/1. Sanity (`bench/A-r55/sanity.sh` rerun, overwriting R55's `AR-*.txt`): MR at v2
    0 failed on control and control-epochs, keys 1 and 2.
  - **Request (short):** (f) `bench/A-r57/request-relcheck.sh` (R's relcheck command at `6c404c87`, 300 s per arm,
    off|MR|MRF; ~15 CPU-minutes, one JVM -> `bench/A-r57/relcheck.txt`). (d)/(e) wait, as the coordinator said.
  - **Next:** find why L still witnesses X (trace a B2 miss: L's coordinator and the source of X at L's voters); B4b
    for EARLY_ABOVE_DEP (R's open question: E's PreAcceptOk deps); then the four R56 values at v2. **Checkpoint R57.**

- **2026-12-04 later (the coordinator's task after R55's merge b1daab91: the rest of R's values, the hold first;
  checkpoint R56, in progress).** `track-A` fast-forwarded to b1daab91. Semantics first (Design, "The hold across a
  recovery").
  - **Built `565e8416` (off by default): the hold across a recovery**, options `holdChance` (0 = off),
    `holdAllChance` 0.3, `holdKindWeights` PA/AC/CM 0.2/0.6/0.2; text `holds c w,w,w a`. Fingerprints off:
    **Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d identical; features
    af97296daae6df91** (item `hold`: 3 claims COVERED 12/10/10 of 60). RelationsTest (5), ExplainerSync,
    LawsTest, FeatureCoverageTest, KnownDetections, DirectedHarness, DirectedBurnTest pass; BurnTest -s 1
    956/0/41/2/1; materialisation with holds and relations on replays. Inventory (control, TJ+M+holdChance 0.5, ops
    1-4, keys 1, 2,000 runs, `bench/A-r55/inv-H-k1.txt`): a hold drawn in ~75% of runs (holder coordinator ~95%; AC
    65%), messages held in ~50% (AC rest 30%, PA rest 19%, AC cut 12%), released met in 40% of runs (3.1 per run
    with), unmet 36%, quiescence 0. Sanity (`sanity-h.sh` -> `ARH-*.txt`, AR -failures true 1,500 runs, control and
    control-epochs, keys 1 and 2, M|MH): 0 failed.
  - Glossary fix: texts are comma-separated (`relations w,w,w focus contrast`), not slashes as R55's notes said.
  - **Built `6a7a48a5` (off by default): the relation gene's remaining four values** (semantics in Design, "The
    relation gene", R56 addendum; written with the code, a short step on the hold), options
    `relEarlyAboveBlindDecides`, `relEarlyCommittedBlind`, `relBridge`, `relPrivilegedBlind`; the hold generalised
    (any release flow and kind). Texts keep three weights unless a later one is positive, so MR's texts and runs
    are unchanged. Fingerprints: **Scenario, schedule, known-schedule identical; features 7e1b61dd71d5eb57** (item
    `relation-gene-3`, `-ops 3-4`, 4 claims COVERED 18/9/6/16 of 60). Same tests pass; BurnTest -s 1 956/0/41/2/1;
    materialisation (keys 2, ops 3-4, all four values + holds) replays. Sanity (`sanity-z.sh` -> `ARZ-*.txt`,
    M|MRZ, MRZ = MR + R's C.3 laws for the four): 0 failed on control/control-epochs, keys 1 and 2.
  - **Inventory (`inv-Z-k1.txt`; control, keys 1, ops 1-4, the four at 0.2 each):** requests ~0.55 per run each;
    the three-transaction values are **void ~85%** at ops 1-4 keys 1 (they need three conflicting transactions on
    the key; voids by reason counted), PRIVILEGED_BLIND void 52% and **L never privileged on `control`** (counted
    `relation PRIVILEGED_BLIND L privileged no`: it is meaningful only on privileged configs). Heads enacted vs
    empty (runs with): Z/PA UNREACHED(X,PA) 11%/0.4%, BRIDGE L/PA 6%/3%, E/CM 2.7%/0.3%, R/BR heads about even.
    E's PreAccept held in ~30% of runs; released met 15%, unmet 11%, quiescence 0.
  - **Requests (short; at `6a7a48a5`):** (d) `bench/A-r55/request-r56-controls.sh`: arms MRZ (`mrz.params`) and MH
    (`mh.params`: M + holdChance 0.5), 200,000 runs on the 8 controls, keys 1/2, ops 1-4, ~5-6 CPU-h; clean = 32
    lines, 0 failed, no FAIL. (e) If (d) is clean in time, add to (c) (`request-screen.sh`, set `C=6a7a48a5`) two
    arms: MRZ (replacing MR is fine if budget is short: MR's genes are a subset with the same draws) and MH
    (not-accept-precommitted at keys 2 is the point of MH). (b) R's census can read the new values' requests as
    before (`Request.third` holds Z).
  - **Not built / next:** BC's X row (a hold released on another flow's reply side, e.g. until X's fetch is
    answered) and a NotAccept from an invalidation at b1 < b2; PRIVILEGED_BLIND needs privileged configs to be
    non-void (FaultBench's privileged controls); the ELECTORATE proposal (R54). **Checkpoint R56.**

- **2026-12-04 (the coordinator's task: the relation gene, the user's direction 3; checkpoint R55).** `track-A`
  fast-forwarded to `directed-burntest` (2fea360f). Semantics first (Design, "The relation gene", `6ed2ea1d`),
  then **built `5c0f0324` (off by default)**. Bench `bench/A-r55/` (`mr.params`, `sanity.sh` -> `AR-*.txt`,
  `inv-MR-k1.txt`, `inv1.txt`; requests `request-mr-controls.sh`, `request-screen.sh`).
  - **What is built:** class `Relations` (+ `RelationsTest`), hooks in `RoundEngine` (`resolvedAnchor`, `open`,
    `cutOf`, the recovery start counts, `relationRequests()`), `ScheduleContext.isWrite`/`shardOfKey` (ScenarioState),
    Schedule options `relLateBlindDecided`, `relLateBlindAccepted`, `relEarlyAboveDep`, `relFocusChance`,
    `relContrast` (all 0 = NONE; law-able), text `relations w/w/w focus contrast` and explicit `relation <label> <k>
    <VALUE>[/<spread>] T<p>` lines. P (partner by order/key/kind; void counted), A (the four new points in
    `Relations.RELATION_ANCHORS`: AC d QUORUM, CM d ONE/QUORUM_1/ALL), H (REACHED/UNREACHED(T, phase) heads, first
    in the shard holding the key), per-key independent draws with focus runs and contrast, NONE >= 0.2. **Values
    built, in R's order:** LATE_BLIND_DECIDED (spreads ONE/SOME/ALL), LATE_BLIND_ACCEPTED, EARLY_ABOVE_DEP. **Not
    built (the stop point):** EARLY_ABOVE_BLIND_DECIDES and EARLY_COMMITTED_BLIND (need a third Z whose PreAccept
    reaches E's replicas before E's own late PreAccept: a per-recipient hold across another flow's rounds, the same
    ingredient as BC's, noted in R54), BRIDGE, PRIVILEGED_BLIND.
  - **Checks:** Fingerprints off: **Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule
    89c18d243ec7d15d identical; features f3a54aa33336e2ba** (the new item `relation-gene`, 100 runs at 2 keys: all
    five claims COVERED, 4/4/7/2/1 of 60 at first, so raised to 100). KnownDetections, DirectedHarness (10),
    DirectedBurnTest (11), FeatureCoverageTest, ExplainerSyncTest, LawsTest, RelationsTest (4) pass; BurnTest -s 1
    956/0/41/2/1. Materialisation with the gene on (3 x `assertLevelsMaterialised`, keys 2, ops 1-4, weights
    0.3/0.25/0.25): replays. **Sanity (small, `sanity.sh`, matched seeds):** AR `-failures true` 1,500 runs, control
    and control-epochs, keys 1 and 2, ops 1-4, arms M|MR: 0 failed everywhere; runs/s MR 271/280/247/242 vs M
    258/266/230/226 (MR runs second, so JIT-favoured: no cost visible; not a measure).
  - **What the gene does (Inventory, control, MR on TJ, ops 1-4, keys 1, 2,000 runs; `inv-MR-k1.txt`):** requests
    per run: LATE_BLIND_DECIDED 0.55 (ONE 0.22, SOME 0.16, ALL 0.17), LATE_BLIND_ACCEPTED 0.35, EARLY_ABOVE_DEP 0.27;
    voids 0.24 / 0.15 / 0.12 (no partner: mostly single-transaction runs, ops 1-4 gives 1 txn in about a quarter);
    R's anchor reached 0.39 per run, fallback early 0.21, at quiescence 0.07 (about 58% reached). At weights
    0.3/0.2/0.2, keys 2 (`inv1.txt`): heads enacted vs empty (runs with): L/PA UNREACHED(X,PA) 44%/4%, E/PA
    REACHED(X,PA) 30%/4%, R/BR REACHED(L,CM) 13%/11%, ONE 10%/7%, LATE_BLIND_ACCEPTED's R/BR 9%/14% (L often went
    fast or was decided). Whether the relation is **achieved** at R's quorum is R's census check (request b).
  - **Requests (to the coordinator), at `5c0f0324`** (arm MR = TJ + `bench/A-r55/mr.params`: M's laws +
    `relLateBlindDecided:0.05/0.15/0.3+relLateBlindAccepted:0.02/0.1/0.2+relEarlyAboveDep:0.02/0.07/0.15+
    relFocusChance:0.15+relContrast:0/0.3/0.6`, R's C.3 laws for the built values):
    (a) **MR's controls:** `bench/A-r55/request-mr-controls.sh` (AR `-failures true` 200,000 runs, 8 controls, keys 1
    and 2, ops 1-4, seed 0x5EED0000; ~2.5-3 CPU-h at 4 runners -> `bench/F-MR-controls/`). Clean = 16 summary
    lines, failed 0 everywhere, no FAIL lines.
    (b) **R's census check (Track R, after (a) or beside it):** extend RelationCensus with C.6's requested-vs-achieved
    from `RoundEngine.relationRequests()` (per gene: R's label, X, k, key, value, spread, partner, void reason, the
    anchors it set; map R's label to its recovery through `r.parts.flows`); run `@control`, ops 1-4, keys 1 and 2,
    arms off (M) | MR | a focus arm `MRF` (MR with `relFocusChance:1`), ~1 CPU-h, one JVM. Marks as C.6 (>= 50%
    achieved of non-void, >= 30% at INF, voids <= 30%, B1/B3 rates >= 3x off, NONE genes within 10%). Note the
    TxnId order achieved (Decision 2) and the R/BR heads' empty rates above.
    (c) **The screen, a 2x2 with SHARED:** `bench/A-r55/request-screen.sh` (arms M | MR | MS = M +
    `fateSharedShare:0.1/0.35/0.6` | MRS; ActivationRates `-failures true`, ops 1-4, matched seeds; keys 1: the five
    queue-62 faults, keys 2: not-accept-precommitted, privileged-multi-key; 2 chunks of 1M per fault and arm, ~60
    CPU-h, or `CHUNKS=1` ~30 CPU-h -> `bench/F-MR-screen/`). Only after (a) is clean; better after (b) shows the
    gene achieves its relations (if not, I fix the compilation first and the screen waits). Reading: MR vs M and MRS
    vs MS (the gene without and with SHARED), MS vs M; Fisher p < 0.05 on matched counts; runs/s per arm (+20% guard).
  - **Next (for me):** after (b): the compilation fixes it shows; then the Z values (a hold of E's late PreAccept
    across Z's rounds, which also serves BC's second ingredient), BRIDGE, PRIVILEGED_BLIND; the ELECTORATE proposal
    (R54) at generation 6. **Checkpoint R55.**

- **2026-12-03 late (the coordinator's two tasks before queue 62, on `track-A`; checkpoint R54).** `track-A`
  fast-forwarded to `directed-burntest` (c77e3897, with the materialisation fix cherry-picked); these notes now carry
  R53's entry (the generation-6 side branch) too. Bench `bench/A-r54/` (`mfs.params`, `sanity.sh` -> `AR-*.txt`,
  `AR10k-k*.txt`, `request-mfs-controls.sh`).
  - **(1) Built (`c95495f8`; off by default): fate mode SPLIT**, option `fateSplitShare` (law-able like any float of
    `Schedule.Options`). A SPLIT flow has two fates per recipient: **ballot rounds** (draw key `<flow>/ballot`):
    PreAccept (PA), BeginRecovery and BeginInvalidation (BR), Accept and NotAccept (AC), Commit, Stable,
    StableThenRead and CommitInvalidate (CM); **final rounds** (`<flow>/final`, independent): Apply (AP); all other
    rounds (CheckStatus, Await, InformDurable, ... the AUX keys) FRESH. This follows BC's table (B-rules.md "(c), round
    search": the rounds that raise the recipient's promise to the flow's ballot vs the ballot-free Apply), so it
    differs from FINAL's set, which groups Commit/Stable with Apply. **Caveat:** CommitInvalidate carries no ballot
    (`Commit.Invalidate`) but shares the CM key with Commit/Stable, so it sits in the ballot group; separating it needs
    the round's full kind in `drawKey`, or a new key abbreviation (which would change every keyed draw: Fingerprints).
    SPLIT's interval follows FINAL's in the mode draw, so adding a split share turns only FRESH flows into SPLIT ones
    (SHARED/FINAL flows stay: matched to MF; LawsTest checks it). Text `fateModes s f [p]` (the third only if > 0).
    LawsTest (keys, shared genes, shares, text), FeatureCoverage item `fate-split` (sensitive), glossary (fate entry).
    **Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d identical; features
    76f4ebcfcaf46118** (the new item's lines). KnownDetections, DirectedHarness, DirectedBurnTest (twice),
    FeatureCoverage, ExplainerSync, OperatorEffect, ParallelBenchHeldOutTest, LawsTest, LevelsTest, WritesTest pass;
    BurnTest -s 1 956/0/41/2/1.
  - **MFS** (`bench/A-r54/mfs.params`, on TJ's params): M's laws + `fateSharedShare:0.05/0.25/0.45+
    fateFinalShare:0.05/0.2/0.35+fateSplitShare:0.1/0.25/0.4` (means 0.25/0.20/0.25, FRESH ~0.30; MF's means were
    0.35/0.30 with FRESH 0.35; the sum exceeds 1 only near the three maxima, then scaled). Sanity (small): AR
    `-failures true` 2,000 runs, MF|MFS matched, control and control-epochs at keys 1 and 2: 0 failed; MFS 10,000 runs
    on control and medium-path-quorum-fixed, keys 1 and 2: 0 failed.
  - **(2) OperatorEffect's ELECTORATE (0 of 180 children changed with the fate modes in): a test artefact of a
    nearly inert operator, not a fate-mode bug.** ELECTORATE changed 1/90 (keys 1) and 0/90 (keys 2) at generation 5's
    own defaults, 1/90 and 1/90 at gen-6's params without fate modes, 1/90 and 1/90 with MF's shares as fixed values,
    0/90 and 0/90 with the fate-mode laws: the test needs only one change in 180, so it passes or fails by chance on
    every generation. Cause: the operator redraws **one of the 8 electorate genes** (`electorateGenes` 8; a shard uses
    entry `index % 8`), while the runs' 1-2 transactions touch one or two shards, so most edits hit genes no touched
    shard reads; a redraw also gives no reduced electorate 30% of the time (`-electorates 0.7`), and a changed
    electorate changes a run only when its cuts or fast path depend on which replicas are electors. Measured: with the
    operator (temporarily) redrawing all 8 entries, 18/90 and 17/90 children change. **Proposal (not built; for
    generation 6, as it changes the mutation stream):** draw the entry among those the run's shards read (the run can
    record the entries it used, as the director already counts config genes), or redraw all entries. Until then the
    gen-6 flip of the fate modes would need OperatorEffect to list ELECTORATE as weak (or the fix).
  - **BC's second ingredient, noted for later (not built):** a per-recipient hold of an earlier flow's request across a
    later flow's rounds (N's NotAccept held to the quorum Q until R's BeginRecovery reaches it, and to X until after
    X's fetch F), plus an early N (G6 timeouts). A design note after queue 62.
  - **Requests (to the coordinator), at `c95495f8`:** (a) MFS's control check before queue 62:
    `bench/A-r54/request-mfs-controls.sh` (AR `-failures true` 200,000 runs on the 8 controls, keys 1 and 2, arm
    MFS, seed 0x5EED0000, queue 61's options; ~2-3 CPU-h at 4 jobs). Clean = 16 summary lines, every failed count 0,
    no FAIL lines. (Note for your scripts: AR pads the run count (`runs   2000`), so a pattern `runs [0-9]+` needs
    `runs +[0-9]+` below 100,000 runs; at 200,000 it matches either way.) (b) Then add MFS (`M`'s TJ prefix +
    `mfs.params`) to queue 62 as a fourth arm `M|MF|MB|MFS` on the keys-1 faults, and `M|MF|MB|MFS` on the keys-2
    pair not-accept-precommitted and privileged-multi-key; same reading as for MF (does not lose vs M, Fisher p <
    0.05 on matched counts). not-accept-precommitted's first failing runs under MFS are the point; reported either way.
  - **Checkpoint R54.**

- **2026-12-03 evening (the coordinator's task after R52's merge, 90360de6: prepare generation 6 on a side branch;
  checkpoint R53).** `track-A` fast-forwarded to `directed-burntest` (e87c8c1f); branch **`track-A-gen6`** from it
  (commits `32d6ae53`, `cbd9d846`, notes). Nothing on `track-A` itself changed. No bench directory (checks in /tmp).
  - **Built (generation 6 the default; generation 5 kept as the legacy value, no retirements yet):**
    - `Schedule.GENERATION = 6`, `LEGACY_GENERATION = 5`; `Options.defaults(g)`: generation 5 = the field
      initialisers (unchanged), generation 6 = `Schedule.GEN6`, parameters over them: TJ as screened (late SEQUENCE,
      seqFate TOTAL, idle JUMP, seqClock TAIL, placeCoord LOW, fateWeights 0.45/0.3/0.25, restSupersededDrop 0.6,
      neitherHeadChances 0.2/0.5, neitherQuorum, seqHeadRank, placeAwayFromCoords, homeCoordChance 0.25,
      seqOlderFirst 0.75), crashModel RUN with M's laws (`GEN6_LAWS`, incl. recSameNodeChance 0/0.1/0.2), G6 in
      every run (gapShares 0.5/0.5/0.5/1, timeoutDelayWeights 0/1), electorateExcessWeights 1/1/2.
    - **One-line switches:** `Schedule.GEN6_FATE_MODE_LAWS` (`""`; in: MF's
      `+fateSharedShare:0.1/0.35/0.6+fateFinalShare:0.1/0.3/0.5`); `ScenarioOptions.BENCH_OPS` (`-ops 1-2`; queue
      59's verdict may make it `-ops 1-4`), `BENCH_KEYS` (`-keys 1-2`), `BENCH_BLIND_WRITES` (`""`; in: MB's
      `-blind-writes 0/0.2/0.5`). `BENCH_OPTIONS` = workload + `-rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`,
      used by ParallelBench (DEFAULT_OPTIONS), RarePanel and RelationCensus (their shared args; RarePanel's default
      arm renamed `g6=`). ActivationRates and FaultBench configs take their options as given (unchanged).
    - **Legacy:** `-schedule-defaults 5` replays generation 5 (reproducers print their generation; KnownDetections
      pins 5); texts `generation 5` and `6` parse alike (a text is self-describing against the Schedule fields'
      initial values, which are generation 5's, so the format is unchanged). A static check in ScenarioOptions fails
      if a generation changes a schedule option mirrored on the command line.
    - **Keys mix:** `-keys min-max` (+ `-keys-weights w/w`): a genome's key count drawn from a stream of its own
      (genome seed), uniform by default (half the genomes 2-key at `1-2`); later options override (`-keys 2` fixes
      it); GuidedSearch crosses only genomes with equal key counts (crossover throws otherwise).
    - FeatureCoverage: its features corpora run at generation 5 (`SCHEDULE_NARROW_LEGACY`; their claims were chosen
      against it and it stays live until the retirements); `schedule-defaults` (a prefix of the Fingerprint's
      schedule line) claims generation 6's settings; new items `schedule-defaults-5` (generation 5's former default
      claims), `schedule-guided-5` (crashEndsCoordination=true on generation 5's guided corpus), `keys-range`.
      Glossary: the run entry's generations note; recSameNode's match prefix. parameters.md: a generation-6 note.
  - **Bug found and fixed (`cbd9d846`; drawn runs unchanged): materialised schedules did not replay under
    neitherHeadChances + neitherQuorum** (DirectedBurnTest.testLevelsMaterialised failed at generation 6 on a nanoTime
    seed; reproduced at generation 5 with TJ's params, so latent in every TJ/M/S5 arm): a round drawn per shard on a
    single-shard transaction materialised with an empty per-shard list, written as nothing, parsed as not per shard,
    so its ALL cut took the shortcut that skips the rank heads and neitherQuorum's lowering. Text token
    `shards=none`. After the fix 600 genomes replay materialised (400 at generation 6, 200 with fate modes and blind
    writes). Only materialised/explicit texts (Reproducers' minimisation, round lines) were affected; bench counts
    are not. (Could be cherry-picked to `track-A` alone.) `assertLevelsMaterialised` takes `-Dmaterialise.args` and
    `-Dmaterialise.dump=true` for diagnosis.
  - **Gates on `track-A-gen6` (at `cbd9d846`):** Scenario **3b97ed3b913d544d** (identical), known-schedule
    **89c18d243ec7d15d** (identical: KnownDetections replays at generation 5), **schedule 7c5aa48f07b4fcbc**,
    **features 1e4c14267184f18f** (over 3130 lines; was db2959332feafd9c over 2894). KnownDetections,
    DirectedHarness, DirectedBurnTest (three times, --rerun), FeatureCoverage, ExplainerSync, OperatorEffect,
    ParallelBenchHeldOutTest, LawsTest, LevelsTest, WritesTest pass; BurnTest -s 1 956/0/41/2/1.
  - **Would-be values with the switches flipped (checked, then reverted):** fate modes in: schedule
    **14820f487828c29d**, features unchanged (1e4c14267184f18f: the corpora run at generation 5), Scenario and
    known-schedule identical; the tests then need small re-picks: FeatureCoverage claims insensitive in their 40/100
    runs (schedule-defaults `seqClock=TAIL`, `crashNodeChance`; schedule-keys2-defaults `invalidateHomeWeight`, with
    its read-check listing) and OperatorEffect's ELECTORATE changed none of 180 children (needs a look at the flip:
    a corpus effect or an interaction of SHARED/FINAL fate keys with electorate edits). Blind writes and `-ops 1-4`
    in: no Fingerprint change (bench tools only); ParallelBenchHeldOutTest passes; ParallelBench parsed them.
  - **Accident:** a check of ParallelBench's printed options started a real ParallelBench run (no-args default, 3
    workers) for 5 minutes (~15 CPU-min) before its timeout; killed by the timeout, output deleted. Not repeated.
  - **To re-record at the final generation-6 defaults (after queue 62 and the flips; not done, as instructed):**
    KnownDetections' 18 `SCHEDULE_DEFAULTS` entries (committed-no-wait, discard-preaccept-deps k1 and k2,
    fast-quorum-medium-path, instability, medium-path-quorum, privileged-commit-fail-stable, privileged-coord-wp,
    privileged-multi-key and -fixed (k2), privileged-skip-earlier-wait x3, propose-no-mark-unstable,
    recover-accept-skip-wait x3, rejected-no-medium-path, stable-fast-ignore-promised), the CONFORMANCE entries built
    on them, and any HARD/PINNED schedule entries; method as plan step 4 (FaultBench directed per fault at the
    generation-6 commit, 2 x 300 s, then Reproducers `-nearby` and a control replay); then `KnownDetections.SCHEDULE`
    to `-schedule-defaults 6`, the known-schedule baseline re-recorded, and the held-out lines re-established by U
    and E. **Deferred with it (plan step 2, the retirements):** ROUND/catch-up/composition, seqFate RULES, idle
    TAIL, Home-run genes, crashModel LEGACY/DOUBLING etc., with generation 5 then rejected (RETIRED6) and
    FeatureCoverage's corpora moved to generation 6 (their claims re-picked).
  - **Decisions:** (1) generation 6 = TJ's exact screened values, not the plan's unscreened step-0 changes
    (`DELIVER_UNLESS_SUPERSEDED` was never built; restSupersededDrop 0.6 and seqOlderFirst 0.75 kept as in TJ/M, so
    generation 6 is the arm queues 59/62 measure); (2) G6 in every run and electorateExcessWeights 1/1/2 in, per
    the plan (R45 passed; R48), although queues 57-62's M arm ran without them; (3) generation 5 kept live rather than
    retired, so old reproducers and KnownDetections replay ("legacy mappings as usual"; retirements later, one step);
    (4) blind writes as a benchmark-workload switch, not a schedule default (a scenario option, printed by every
    reproducer); (5) the key mix per genome (uniform 1-2), not per trial.
  - **Requests (to the coordinator):** (a) after queue 62: say which switches flip (fate modes, blind writes) and
    queue 59's ops; I flip them, re-pick the tests, and request the re-recording searches (~4-5 CPU-h as plan step
    4) plus controls at the generation-6 commit (all 8, both modes, 2 x 120 s, `-liveness-detects true`, on
    `BENCH_OPTIONS`). (b) Optionally cherry-pick `cbd9d846`'s materialisation fix to `directed-burntest` now
    (behaviour-preserving: Fingerprints identical on generation 5).
  - **Open:** M's arm (queues 61/62) lacks G6-every-run and electorates 1/1/2: if the coordinator wants generation 6
    to equal the measured arm exactly, drop those two from `GEN6` (one line each). Meta.parse still reads generation
    5's defaults for unprinted options (Meta is off at both generations; only a meta run at generation 6 would differ).
  - **Checkpoint R53.**

- **2026-12-03 (the coordinator's task after PLAN 2 "Update 2026-12-03 16:30": blind writes and per-flow fate modes
  as options; checkpoint R52).** Merged `directed-burntest` (fast-forward to 97768a76, containing 564b423c). Semantics
  written first (Design, "Fate structure per coordinator flow, and blind writes", `43788faf`). Bench `bench/A-r52/`
  (`bw.sh`, `fm.sh`: ActivationRates sanity, matched seeds; `m.params` = M, `mf.params` = MF, `mb.scenario` = MB's
  scenario option; `inv-M.txt`, `inv-MF.txt`).
  - **Built (`1d73ef0a`; off by default; Scenario, schedule, known-schedule Fingerprints identical, features
    db2959332feafd9c; KnownDetections, DirectedHarness, DirectedBurnTest (twice), FeatureCoverage, ExplainerSync,
    OperatorEffect, LevelsTest, LawsTest (+ fate modes), WritesTest pass; BurnTest -s 1 956/0/41/2/1):**
    - **Blind writes**: scenario option `-blind-writes v|lo/hi|lo/mode/hi` (a genome's share, then each write blind
      with it; drawn from a stream of their own seeded by the genome's seed, so nothing else in the genome changes:
      matched comparisons); genome/plan text `BW`. A blind write's `ListRead` has no keys (so `read().keys()` does not
      intersect the written keys) and its `ListUpdate`/`ListWrite` (flag `blind`, harness classes under
      `accord.impl.list`, unchanged otherwise) append each value at apply to the replica's current list
      (`ListStore.latest`); reapplying at the same executeAt is a no-op; applying after a later write fails an
      invariant (a genuine order violation).
    - **Per-flow fate modes**: `fateSharedShare`, `fateFinalShare` (Schedule.Options; FRESH the remainder, scaled if
      they exceed 1); `Schedule.drawKey` maps a round key to the key its genes are drawn with (SHARED: `<flow>/*` for
      every round; FINAL: `<flow>/final` for COMMIT/APPLY kinds); every keyed draw (round genes, sequence, slow, reply
      fate, timeout, per-shard genes) uses it; each flow's mode is keyed by the levels seed and its label; text
      `fateModes s f`. Shares meta-randomised by `laws` (floats).
    - `ActivationRates` arms may add scenario options after `;` (for MB on matched seeds).
    - FeatureCoverage items `fate-shared`, `fate-final`, `blind-writes`; glossary (fate entry).
  - **Sanity (small, matched seeds, every run passed):** MB = M + `-blind-writes 0.3/0.5/0.7`, 2,000 runs per config,
    keys 1 and 2: control, control-epochs, privileged-epochs-fixed, replica-execution-fixed all 0 failures;
    **replica-execution activates in 15.0% (keys 1) | 8.2% (keys 2) of runs with blind writes vs 0 without** (the
    switch BC found unreachable is now reached; no failure in 2,000 runs); every write blind (`-blind-writes 1`),
    10,000 runs each on control-epochs and privileged-epochs-fixed: 0 failures (the bootstrap caveat did not show).
    MF = M + `fateSharedShare:0.1/0.35/0.6+fateFinalShare:0.1/0.3/0.5` (means 0.35, 0.30): 2,000 runs on five
    controls, 0 failures; medium-path-quorum activation 0.160 vs M 0.163, committed-no-wait 0.023 vs 0.019 (noise
    level). Inventory control 1,500 (M | MF): decisions 98.5 | 94.7, tail decisions 4.36 | 3.81, AWAIT rest at slot
    0.144 | 0.083, timeout source REPLY_DROP never 0.102 | 0.060: the shared plans change the run's shape modestly.
  - **Replica execution / fast writes (report only; no main code changed):** `ProtocolModifiers` (static per JVM,
    set per FaultBench config by `ProtocolConfig`) has `ReplicaExecution { NONE, BLIND_WRITE, ALL }`, default NONE;
    the replica-execution pair runs ALL with `dataStoreDetectsFutureReads(false)`; every other FaultBench config
    sets NONE. With blind writes in the workload, BLIND_WRITE and ALL now differ from NONE in what replicas do. The
    second site BC lists (fast apply skipping validation) needs `fastWriteExecution = MAY_BYPASS_SAFESTORE`, which
    `ProtocolModifiers` permits only with `dataStoreDetectsFutureReads` true (an invariant); no config sets that, so
    it stays unreachable until a config pairs MAY_BYPASS_SAFESTORE with a data store that detects future reads (the
    list store's reads do check `timestamp < executeAt`, so it may qualify: a question for the owner of the configs;
    not changed). Behavioural-coverage note for Track R: no benchmark config runs BLIND_WRITE, and none runs keys 2.
  - **Requests (to the coordinator), at `1d73ef0a`** (arms, all on TJ's params: M = `bench/A-r51/m.params`; MF =
    `bench/A-r52/mf.params`; MB = M + `;-blind-writes 0/0.2/0.5` (mean share 0.23 of writes); MFB = MF + the same):
    1. **Controls clean** (before any screen): the usual controls run (all 8, both modes, 2 x 120 s,
       `-liveness-detects true`) for MF and MFB at keys 1 and 2; and ActivationRates `-failures true` on the 8
       control configs, 200k runs per config, arms M|MF|MB|MFB, keys 1 and 2 (~6 CPU-h): every failed count 0.
    2. **Failing-run rates, keys 1** (as queues 58/59: ActivationRates `-failures true`, seeds 0x5EED0000 + k x 1M,
       k = 0..4, 1M runs each, `-rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`, the workload of your queue-59
       verdict (`-ops 1-2` or `1-4`)), arms `M|MF|MB` in one invocation (matched genomes), faults discard-preaccept-deps,
       recover-accept-skip-wait, privileged-skip-earlier-wait, privileged-coord-wp, medium-path-quorum,
       committed-no-wait (~45 CPU-h at 1-2; M's counts also give queue 59's at 1-4 a matched partner).
    3. **Keys 2** (same method, `-keys 2`): replica-execution and replica-execution-fixed, arms `M|MB`; the keys-2
       faults not-accept-precommitted and privileged-multi-key, arms `M|MF|MB` (~25 CPU-h).
    Reading (marks fixed now): an arm "does not lose" if on no fault its failing-run rate is below M's with Fisher
    p < 0.05 (matched counts, pooled over k); MB additionally gives replica-execution its first failing runs or not
    (reported either way); then MF and MB go into generation 6 (their shares as laws, defaults MF's and MB's).
  - **Checkpoint R52.** Next: the queue-59 verdict and the requests' results; then generation 6.

- **2026-12-02 (21:55 task: the generalised Meta, per-parameter laws, with the crash laws, the crash structure and
  recSameNodeChance as first users; checkpoint R51).** The coordinator's decisions: the decision metric is now failing
  runs per run on matched genomes (ActivationRates' failed column, millions of runs); RarePanel is a diagnostic only
  (BC's proxy validation); the user: vary the recovery/crash structure by meta-randomisation rather than choose an
  extreme. Bench `bench/A-r51/` (`cs.sh`: CrashStructure 100,000 runs per arm and Inventory control 1,500;
  `m.params`: the laws arm).
  - **Built (`cfcd16d1`; off by default; Scenario, schedule, known-schedule Fingerprints identical, features
    d40cca4b04d9eb60; KnownDetections, DirectedHarness, DirectedBurnTest (twice), FeatureCoverage, ExplainerSync,
    OperatorEffect, LevelsTest and the new LawsTest pass; BurnTest -s 1 956/0/41/2/1):**
    - `Laws` and the schedule parameter `laws=name:spec+name:spec...`: per run, before every other draw that uses
      them (after the old Meta's selection, if any), one keyed uniform per law, in order: a float parameter from
      `lo/mode/hi` (triangular, tapering to zero at both ends), `lo/hi` (flat) or `v` (fixed); a boolean parameter
      (a structural option) true with its share `p`. Any float or boolean field of `Schedule.Options` may have a law
      (validated at parse). The drawn values are the schedule's `laws` text line (texts replay without the laws;
      `Schedule.options(base)` applies them, so mutations and the configuration use the run's values); a crash chance
      with a law is not redrawn by `crashLaw` (RUN's own draws still consume their uniforms, so the other chance is
      drawn as without laws).
    - `handoffCrashChance` (negative default: the first recoveries' chance): under `recCrashSuccessorOnly`, a
      handoff's own crash chance, so that one run's law can give handoffs a high chance (LEGACY's 0.75) while the
      any-recovery structure keeps a rare one.
    - FeatureCoverage items `run-laws`, `crash-handoff`; glossary (crashes entry).
  - **The laws arm M** (`m.params`): TJ + `crashModel=RUN,laws=coordinatorCrashChance:0.2/0.55/0.9+
    firstRecoveryCrashChance:0/0.015/0.27+handoffCrashChance:0.5/0.75/1+recCrashSuccessorOnly:0.5+crossCrash:0.5+
    recSameNodeChance:0/0.1/0.2`: half the runs hand off (LEGACY's structure), half race (RUN's), half correlate the
    coordinators' crashes, coordinators' chance mean 0.55 per run. Structure per transaction in 2-transaction runs
    (`cs-o12.txt`; TJ | TJK | S5 | M): takeovers 0.113 | 0.018 | 0.114 | **0.071**; crashes of a last recovery 0 |
    0.086 | 0 | 0.044; concurrent live recoveries 0.038 | 0.158 | 0.038 | 0.091; coordinators crashed 0.676 | 0.600 |
    0.663 | 0.630; both crashed 0.455 | 0.375 | 0.454 | 0.424; 3+ crash genes 0.139 | 0.081 | 0.144 | 0.122.
    Inventory (control, every run passed): crashes per run COORD 0.93 | - | 0.90 | 0.91, REC 0.18 | - | 0.17 | 0.16;
    runs without a crash 30 | - | 32 | 29%; recoveries failed Preempted 0.060 | - | 0.058 | 0.103; decisions 97.1 |
    - | 97.0 | 98.5. (Runs/s not judged: the queues use every core.)
  - **Not yet law-drawn (next users, one screen each by failing-run rates):** secondRecoveryChance,
    competingRecoveryChance, waitingChance, localTimeoutChance, the decay (`recoveryCrashDecay` is a mean already
    drawn per run), fate weights (float arrays: a later spec form), electorate chance (a scenario option, outside
    `Schedule.Options`). The old Meta (selection models, `metaChance`) is unchanged and composes: its selection
    runs first, then the laws.
  - **Requests (to the coordinator), at `cfcd16d1`:** failing-run rates as queue 57 (ActivationRates, `-keys 1 -ops
    1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`, seeds 0x5EED0000 + k x 1,000,000, k = 0..4, 1M runs
    each), arm `M=<queue 57's TJ params>,$(cat bench/A-r51/m.params)`: (i) on queue 57's four faults (matched genomes
    with queue 57's TJ and S5: their schedules are unchanged at this commit, Fingerprints identical), ~11 CPU-h; (ii)
    on medium-path-quorum and committed-no-wait, arms TJ, S5, M (queue 56's faults as failing-run rates), ~17 CPU-h.
    Readings: M vs TJ and S5 per fault (Fisher on matched counts); M is preferred if it is not below the better of
    TJ/S5 on any fault with p < 0.05 and above the worse on at least one.
  - **Checkpoint R51.** Next: per the requests' results, the laws' shares and means (e.g. the handoff share) and the
    next users; the generation-6 plan's crash item then names M's laws (or the winner) as the default.

- **2026-12-02 (18:30 task: crash structure LEGACY vs RUN beyond the mean rate; the recovery-crash-law screen prepared;
  checkpoint R50).** Queue 54 (from the coordinator): TJK (re-centred law) hard W 38/72, 1-4 39, 1-2 38 vs TJ
  (LEGACY) 41, TJT 38: the workload makes no detectable difference; both RUN laws sit ~3 below LEGACY
  (medium-path-quorum 7 -> 4, committed-no-wait 3 -> 0-2; recover-await-committed 0 -> 1-2), below the 8-trial set's
  resolution; parameters are not to be chosen by RarePanel/ActivationRates until Track BC validates them. Bench
  `bench/A-r50/` (`cs.sh` -> `cs-o12.txt`, `cs-W.txt`: the new `CrashStructure` tool, generation only, 100,000 runs
  per arm, same seeds; `inv.sh` -> `inv-*-control-k1.txt`: Inventory control 3,000 runs, fired crashes; `cmp.py`).
  Arms on TJ: TJ (LEGACY), TJT (RUN 0/0.25/0.9, rec 0/0.02/0.3), TJK (RUN 0.3/0.6/0.9, rec 0/0.015/0.27).
  - **(1) Same in all three (not the explanation):** when a crash falls (the crash slot is uniform over the flow's
    slots in both models; Inventory's per-crash distribution of slot, last round sent and replies heard scales with
    the crash count: e.g. per run "last sent PRE_ACCEPT, heard quorum" TJ 0.160, TJK 0.160; "PA out, partly
    delivered" 0.474 vs 0.462), crashes fired vs not fired (~99% fire), recoveries planned per transaction (1.15 |
    1.12 | 1.18 at 2-transaction runs), Waiting fetches, decisions per run (96.6 | 98.1 | 97.8).
  - **(1) Different: three structural features LEGACY has and RUN lacks** (per transaction in 2-transaction runs,
    TJ | TJT | TJK; `cs-o12.txt`):
    | | TJ | TJT | TJK |
    |---|---|---|---|
    | takeover: crashed coordinator, its first recovery crashes, a planned second recovery takes over | **0.113** | 0.013 | 0.018 |
    | recovery crashes of the last planned recovery (no planned successor; only the tail's progress log) | **0** | 0.101 | 0.086 |
    | crashed coordinator with two live concurrent recoveries | **0.038** | 0.100 | 0.158 |
    | competing recovery with a live coordinator | 0.324 | 0.618 | 0.400 |
    | competing recovery that crashes | **0** | 0.067 | 0.039 |
    | coordinator crashed (of which by the interleave's second draw) | 0.676 (0.176) | 0.382 (0) | 0.600 (0) |
    | runs with both coordinators crashed | **0.455** | 0.181 | 0.375 |
    | runs with 3+ crash genes | 0.139 | 0.048 | 0.081 |
    Why: LEGACY crashes only a recovery followed by another planned one (`index < recoveries`, chance 0.75), so every
    recovery crash is a **handoff** to a planned successor, and a second recovery is mostly a successor (75%), not a
    concurrent competitor; RUN crashes any recovery at the run's rare chance, the last included (85% of its recovery
    crashes leave no planned successor) and so leaves most second recoveries racing the first (Inventory: recoveries
    failed Preempted 0.058 TJ, 0.091 TJT, 0.138 TJK per run). And LEGACY's interleave draws the coordinator's crash a
    second time before adding a recovery (0.176 per transaction more crashed coordinators, concentrated in
    2-transaction runs: both coordinators crashed 0.455 vs 0.375 even at RUN's higher mean 0.6). The re-centred mean
    restored the crash count (0.91 vs 0.94 per run), not these: the recovery-of-a-crashed-recovery situation is 6-9x
    rarer under RUN. This is the structural candidate for queue 52/54's gap (a second recovery that finds a first
    recovery's partial work: proposals or commits at some replicas, a higher ballot promised); it is consistent with
    recover-await-committed improving under RUN (fewer handoffs, more single or concurrent recoveries), but none of
    this is measured on detections.
  - **Built (`64137115`, off by default; Scenario, schedule, known-schedule Fingerprints identical, features
    ffa7e5a55b86f23e; the seven tests pass, DirectedBurnTest twice; BurnTest -s 1 956/0/41/2/1):** `CrashStructure`
    (measurement); under RUN `recCrashSuccessorOnly` (only a recovery followed by another planned one crashes, as
    LEGACY), `crossCrash` (the interleave crashes a live coordinator at the run's chance first, as LEGACY),
    `recCrashLow` (the recoveries' triangular lower bound). (A takeover variant, appending a successor to a crashed
    last recovery, was built, measured and dropped: it gave takeovers of competing recoveries too, 0.064 with a
    crashed coordinator vs LEGACY's 0.113, and the successor-only rule reproduces LEGACY directly.)
  - **Reproductions** (`cs-o12.txt`, `inv-*`): **S5** = RUN coordinators 0.2/0.5/0.8 + `crossCrash` + successor-only
    recovery crashes 0.5/0.75/1 (mean 0.75, LEGACY's): every row within 0.015 of LEGACY (takeover 0.114, last-recovery
    crashes 0, concurrent 0.038, competing 0.337, coordinator crashed 0.663 (cross 0.165), both crashed 0.454, 3+ genes
    0.144; fired per run COORD 0.92 / REC 0.17, runs without a crash 30%; Preempted 0.062), with per-run variation of
    both chances (LEGACY's fixed 0.5 / 0.75). **S6** = the user's coordinators 0.3/0.6/0.9 without crossCrash +
    successor-only 0.5/0.75/1: takeover 0.136, concurrent 0.046, both crashed 0.373, recovery crashes 0.21 per run.
  - **Proposal (for the user; not defaulted, no detections yet):** keep RUN (per-run laws, meta-randomisable) but
    with LEGACY's structure: `recCrashSuccessorOnly` with recoveries 0.5/0.75/1, and either S5 (crossCrash,
    coordinators 0.2/0.5/0.8: LEGACY's rates and shape exactly) or S6 (the user's ~0.6 per transaction, without the
    interleave's correlated crashes). "Recovery crashes rare" then means rare *unplanned-successor* crashes (none) and
    ~0.17-0.21 handoffs per run at -ops 1-2. A detection arm is the test: hard set, S5 vs TJ (LEGACY) at -ops 1-2
    (Requests).
  - **(2) Prepared, not run:** `reclaw.sh` (RarePanel @control, ActivationRates hard, Inventory; arms R27 = recoveries
    0/0.015/0.27, R12 = 0/0.005/0.12, S6, S5, all with TJ; keys 1 and 2, `-ops 1-2` or `WL=`; ~25 CPU-min per keys;
    classes /tmp/A-r50 = `64137115`). Predicted recovery crashes per run (CrashStructure): -ops 1-2 R27 0.135, R12
    0.06, S6 0.20; at W R27 0.38, R12 0.17, S6 0.51. **Marks to be fixed when BC names the trusted rows**, in this
    form: per trusted row, per CPU-h ratio vs R27 with 95% intervals; a law/structure is preferred if no trusted row
    falls below 0.9x with intervals apart and the trusted rows' geometric mean is >= 1.0x; every control run passes.
  - **Requests (to the coordinator), at `64137115`:** hard set directed, 8 x 600 s, loop-seed 81, `-ops 1-2`, arm
    S5 = queue 52's TJ params + `,crashModel=RUN,coordCrashMin=0.2,coordCrashMode=0.5,coordCrashMax=0.8,crossCrash=true,
    recCrashSuccessorOnly=true,recCrashLow=0.5,recCrashMode=0.75,recCrashMax=1` (~12 CPU-h; against TJ 41/72); if it
    matches TJ, S6 (`coordCrashMin=0.3,coordCrashMode=0.6,coordCrashMax=0.9` without crossCrash) as the user's-rate
    variant. More trials of TJ vs TJK on medium-path-quorum and committed-no-wait alone (e.g. 32 x 600 s each, ~11
    CPU-h per arm) would resolve the 7 -> 4 and 3 -> 0-2 differences better than another full hard set.
  - **Checkpoint R50.** Next: the reclaw screen once BC's validation names the rows; then the generation-6 crash item
    (law and structure) after the detection arm.

- **2026-12-02 (06:00 task: the workload's transaction count, the crash law re-centred, Meta by per-parameter laws;
  checkpoint R49).** Bench `bench/A-r49/` (`measure.sh`: RarePanel @control, arms n1..n12 = TJ with `-ops n-n`,
  interleaved per seed (RarePanel's `-seconds` is the total, so 22,212 runs per arm at keys 1, 18,144 at keys 2);
  `act.sh`: ActivationRates, the 9 hard configs, 2,000 runs per config and count; `crash.sh`: Inventory control 1,500
  runs; tables `m-k*-rows.txt`, `act-k*.txt`, `mix.txt`, `cand2.txt`; predictions `mix.py`, `cand2.py`). TJ = queue
  52's (S4bO + seqClock=TAIL,seqFate=TOTAL,idle=JUMP, LEGACY crashes: ~0.9 coordinator crashes per run at -ops 1-2,
  as the re-centred law below, so the curve transfers); N line `-rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`.
  - **Built (`6be3f0c4`):** `coordCrashMin` (TRIANGULAR's lower bound for the coordinators' chance; 0 legacy) and the
    scenario option `-ops-weights w/w/...` (weights of the counts minOps..maxOps; absent: uniform, the draw unchanged).
    Scenario, schedule, known-schedule Fingerprints identical; features db29d07e6f632a10 (new items).
  - **(a) Rates by fixed transaction count** (per CPU-h; every run passed). CPU per run relative to n2: n1 0.43-0.58,
    n3 1.6, n4 2.1-2.3, n6 3.5-4.0, n8 5.6-6.2, n12 11-13. **RarePanel: n1 has none of the rows** (all need two
    transactions). Per CPU-h (k1; k2 alike), best count and the n2 | n3 | n4 | n6 | n8 values relative to n2:
    C-stbl-c best n3 (1 | 1.03 | 0.99 | 0.85 | 0.70), C-stbl-c-bc n2-4 flat (1 | 1.00 | 1.00 | 0.93 | 0.74), rec Q
    NEITHER n3-4 (1 | 1.25 | 1.24 | 0.99 | 0.75), inv Q NEITHER n4 (1 | 1.43 | 1.53 | 1.46 | 1.27), straddles n6, RA F2
    n2 (1 | 0.97 | 0.87 | 0.67 | 0.52), RA F5 n4-6 (1 | 1.53 | 1.80 | 1.81 | 1.63), RA F6 n6 (1 | 1.53 | 1.83 | 2.00 |
    1.92), RA F7 n6-8, C-rec-8c n4-8 flat (1 | 1.38 | 1.42 | 1.46 | 1.37; k2 still rising to n12), C-rec-9 n8 (1 | 1.73
    | 2.06 | 2.46 | 2.56), WP not reported n8-12 (4.8x n2 at n8), RA F8 rising to n12 (30x). **ActivationRates**
    (`act-k*.txt`; activations per CPU-s relative to n2, k1): two groups. Faults of a pair of transactions peak at n2-3
    and fall beyond 4: fast-quorum-medium-path (n1 0.97, n3 0.82, n4 0.70, n6 0.48), medium-path-quorum (n1 0.88, n3
    0.84, n4 0.83, n6 0.64), discard-preaccept-deps (n4 0.98, n6 0.74), privileged-skip-earlier-wait (n4 1.08, n6
    0.86), recover-await-committed (n3 1.12, n4 0.84), recover-accept-skip-wait (n3 1.04, n4 0.65). Faults needing
    more transactions peak at n4-8: privileged-coord-wp (n6 2.2x), committed-no-wait (n6-8 1.8x), propose-no-mark-
    unstable (n6 2.3x). No run failed (detections ~1e-5 per run: not measurable here). **Inflection: rates per CPU-h
    rise steeply from 2 to 3-4 and turn between 4 and 6 for most rows; the single best fixed count by the mean log
    over all 44 rows (panel and activation, both keys) is 4** (0.83 of each row's best on geometric mean; 1-2 0.27, 1-4
    0.69). Uniform 1-4 spends 28% of its CPU on n1-2 (n1 adds no panel rows).
  - **Proposal (W): `-ops 1-6 -ops-weights 1/1/2/4/2/1`** (mode 4, mean 3.7, tails to 1 and 6; CPU per run 2.83x
    1-2, 1.60x 1-4; CPU shares n1-2 6%, n3-4 52%, n5-6 42%). Predicted from the fixed counts (`mix.py`; ratio of
    summed rates over summed CPU) vs interim 1-4, per CPU-h: panel rows geometric mean 1.19x (k1) | 1.23x (k2), WP
    1.50, RA F5-F7 1.21-1.33, C-rec-8c 1.15 | 1.21, C-rec-9 1.30 | 1.38, RA F2 0.96 | 1.01, C-stbl-c 1.02 | 1.07;
    activations geometric mean 1.04x: pair faults lower (fast-quorum-medium-path 0.82, medium-path-quorum 0.90 | 0.94,
    recover-accept-skip-wait 0.86 | 0.92), many-transaction faults higher (privileged-coord-wp 1.31 | 1.40,
    committed-no-wait 1.22 | 1.25, propose-no-mark-unstable 1.24 | 1.19). Alternatives scored (`cand2.txt`): fixed 4
    is best on the mean log (0.83 vs W's 0.80) but is a point mass (no single-transaction or pair runs: no diversity,
    longer reproducers); wider tails to 8 (H, K) cost 0.5-1 points and 10% more CPU per run; 1-6 1/2/3/3/2/1 keeps
    the pair faults (0.80-0.85x of their best) but loses 0.03 on the panel. **Caveat:** activation and the panel are
    proxies; the decision needs detections (FaultBench hard; Requests), since pair faults are most of the hard set's
    detections (medium-path-quorum, committed-no-wait, discard-preaccept-deps) and a run with more transactions may
    propagate or mask a fault's harm differently.
  - **Screen marks, fixed before running** (`screen.sh`: arms I4 = TJ `-ops 1-4`, W = TJ `-ops 1-6 -ops-weights
    1/1/2/4/2/1`; RarePanel @control 900 s total per keys (arms interleaved, same seeds), ActivationRates hard 2,000
    runs per config and arm; keys 1 and 2): W1: CPU per run W/I4 in [1.45, 1.75] (predicted 1.60). W2: RarePanel per
    CPU-h, geometric mean of the 12 rows (WP, C-stbl-c, C-stbl-c-bc, rec and inv Q NEITHER, straddles, RA F2, F5, F6,
    F7, C-rec-8c, C-rec-9) >= 1.10x I4 at both keys. W3: activations per CPU-s, geometric mean of the 9 hard configs
    >= 0.97x I4 at both keys. W4: no panel row or hard config below 0.75x I4 per CPU-h with 95% intervals apart. W5:
    every control run passes. W6 (model check, descriptive): per-row ratios within +-0.15 of the predictions.
  - **Screen results** (`s-cmp.txt`; RarePanel 265,079 | 229,807 runs per arm at keys 1 | 2, every run passed;
    ActivationRates 2,000 runs per config and arm, none failed): **W1 passes** (CPU per run W/I4 1.599 | 1.617);
    **W2 passes** (panel geometric mean 1.193 | 1.189; per CPU-h WP 1.55 | 1.60, RA F7 1.33 | 1.31, C-rec-9 1.36 |
    1.29, RA F5 1.25 | 1.24, RA F6 1.26, straddles 1.20, inv Q NEITHER 1.15 | 1.18, C-rec-8c 1.15 | 1.13, C-stbl-c-bc
    1.10, C-stbl-c 1.06 | 1.04, rec Q NEITHER 1.05, RA F2 0.97 | 0.98; all but C-stbl-c k2 and RA F2 k2 with intervals
    apart); **W3 passes** (activations geometric mean 1.061 | 1.060: privileged-coord-wp 1.51 | 1.19, committed-no-wait
    1.16 | 1.29, propose-no-mark-unstable 1.25 | 1.21, discard-preaccept-deps 1.18* | 1.10, medium-path-quorum 1.02 |
    1.18, recover-await-committed 1.10 | 1.13, privileged-skip-earlier-wait 0.96 | 0.91, fast-quorum-medium-path
    0.86* | 0.86*, recover-accept-skip-wait 0.72 | 0.79 (46 vs 41 activated runs: intervals overlap)); **W4 passes**
    (nothing below 0.75x with intervals apart; recover-accept-skip-wait 0.72 at k1 is the watch item); **W5 passes**;
    W6: the panel within 0.09 of the predictions, activations within 0.15 except medium-path-quorum k2 (+0.24) and
    privileged-coord-wp (+0.20 | -0.21): 2,000-run activation shares of 0.02-0.2 are noisy, the panel is not.
    Crashes at W (Inventory control, 3.75 transactions per run): TJ (LEGACY) 2.52 coordinator / 0.41 recovery
    crashes per run; K60m 2.22 (0.59 per transaction) / 0.36; 7% of runs without a crash (vs 27% at -ops 1-2).
  - **Reading:** W gives ~1.19x the panel and ~1.06x the hard set's activations per CPU-h of the interim 1-4 (and ~3x
    1-2's panel per CPU-h, `mix.txt`), at 1.6x CPU per run; the pair faults lose 0.72-0.96x per CPU-h, the faults of
    several transactions gain 1.2-1.5x. **Proposal: W as the benchmarks' workload**, decided by detections (Requests).
  - **Open questions (to the user):** (1) recovery crashes "rare (~0.15 per run)": per run at -ops 1-2 (K60m: 0.14)
    or at every workload? At W, K60m gives 0.36 per run (0.095 per recovery); ~0.15 at W would need first recoveries
    near 0/0.005/0.12 (then ~0.06 per run at 1-2). I kept the per-recovery law (K60m) and propose it. (2) Fixed 4 is
    the best single count by the panel and activation proxies (0.83 vs W's 0.80 of each row's best); W keeps 1-3 and
    5-6 for diversity at a ~4% cost; a narrower 2-6 1/2/4/2/1 is between (0.81).
  - **Requests (to the coordinator), at this branch's head (`6be3f0c4` code; the notes commit after it):** FaultBench
    directed on the hard set, 8 x 600 s, loop-seed 81 (queue 52's), arms on TJK = queue 52's TJ params +
    `,crashModel=RUN,coordCrashMin=0.3,coordCrashMode=0.6,coordCrashMax=0.9,recCrashMax=0.27,recCrashMode=0.015`:
    (i) TJK `-ops 1-6 -ops-weights 1/1/2/4/2/1` (W), (ii) TJK `-ops 1-4` (interim), (iii) TJK `-ops 1-2` (the crash
    law alone, vs queue 52's TJ 41/72, TJT 38/72). Command per arm, as queue 52's (N line with `-ops` replaced):
    `ParallelBench -jobs 2 -out $B/A49-<arm>-hard -modes directed -configs $HARD -trials 8 -budget-seconds 600
    -loop-seed 81 -keys 1 <ops> -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -director schedule -unrewarded
    @unseen-sites -schedule-params $S4BO,seqClock=TAIL,seqFate=TOTAL,idle=JUMP,crashModel=RUN,coordCrashMin=0.3,
    coordCrashMode=0.6,coordCrashMax=0.9,recCrashMax=0.27,recCrashMode=0.015`. ~12 CPU-h per arm (36 in all; (i)
    and (ii) first). Then `@unseen` (group scores only) for the better of (i)/(ii), 16 per config as queue 53.
    Note: budgets in seconds give W a third of 1-2's runs per trial; per-CPU-h rates are what improve.

  - **(c) Crash law re-centred** (`crash.sh`, Inventory control 1,500 runs, -ops 1-2; per run COORD / REC crashed
    flows, runs without a crash): TJ (LEGACY) 0.93 / 0.177, 30%; today's RUN triangular (0/0.25/0.9, rec 0/0.02/0.3)
    0.58 / 0.151, 47%; **K60m: coordinators 0.3/0.6/0.9 (mean 0.60), first recoveries 0/0.015/0.27 (mean 0.095): 0.90
    / 0.142, 27%** (the user's ~0.6 per transaction and ~0.15 recovery crashes per run); K60 (rec law unchanged) 0.90 /
    0.166; K60r (rec 0/0.01/0.24) 0.90 / 0.129; K60w (coordinators 0.15/0.7/0.95, rec as K60m) 0.89 / 0.144, 28%.
    Keys 2 identical (crash draws precede the keys' effects). **Proposal: K60m** as the generation-6 crash law
    (`crashModel=RUN,coordCrashMin=0.3,coordCrashMode=0.6,coordCrashMax=0.9,recCrashMax=0.27,recCrashMode=0.015`;
    explicit params until then, so it can join the @unseen comparison now). At the proposed workload (mean 3.7
    transactions) recovery crashes scale with recoveries (~0.35 per run expected; measure in the screen's successor if
    the user wants ~0.15 per run at every workload, which would need a per-transaction rather than per-run target).
  - **Meta generalisation (the user's (c)):** proposal in Design, "Meta-randomisation by per-parameter laws" (one
    mechanism: a triangular law per parameter drawn in every run, Meta's selection on top; the laws' table).
  - **Topology (b):** no change now (`-rf 5,5,5,7 -electorates 0.7` stays); R48's proposal and its cheaper U2 variant
    are recorded with the meta-randomisation note (topology as a later per-run law); electorateExcessWeights 1/1/2
    is in the generation-6 defaults (already item 1 of the plan).
  - **Generation-6 plan updated** (Design): TOTAL + JUMP adopted; the re-centred crash law K60m; recSameNodeChance
    ~0.1 (a 0/0.1/0.2 law once Meta's laws are in); item 1c, the workload W (if the requests confirm it); 1b topology
    as a note only; step 7 at the generation-6 N line.
  - **Checkpoint R49.** Commits `6be3f0c4` (coordCrashMin, -ops-weights; Scenario, schedule, known-schedule
    Fingerprints identical, features db29d07e6f632a10; KnownDetections, DirectedHarness, DirectedBurnTest (twice),
    FeatureCoverage, ExplainerSync, OperatorEffect pass; BurnTest -s 1 956/0/41/2/1) and the notes. Requests above.
    Next: after the detections, the generation-6 re-baselining (with the `Law` type and the crash laws in Meta), or
    the remaining Meta law rows one screen each.

- **2026-12-01 (21:15 task, refined 21:25: topology; rf 3/5/6/7/9 and electorates; checkpoint R48).**
  Bench `bench/A-r48/` (`measure.sh` m1: RarePanel arms rf 5/7/9, 900 s each, 420k runs per arm; `measure2.sh` m2:
  rf 3/6 + rf 5 anchor, 450 s, 131k; `screen.sh` s1; `ops.sh` o1; runlogs `*.tsv.gz` (gunzip before `brk.py`,
  `mix.py`, `scmp.py`); tables `m-rates.txt`, `m1-grpe.txt`, `m1-rfc.txt`, `m2-grp.txt`, `s1-cmp.txt`, `o1-rf.txt`).
  Arm params G = S4bO +seqFate=TOTAL,idle=JUMP,crashModel=RUN,G6 (gapShares=0.5/0.5/0.5/1,timeoutDelayWeights=0/1),
  recSameNodeChance=0.1 (the generation-6 candidate); -ops 1-2, -keys 1 (multi-key control: 2), @control (6
  configs), counterfactuals off; one JVM at a time, nice 10.
  - **Built (measurement only, `bd0bc51d`):** RarePanel arms may override shared options after `;` (topology arms);
    `-runlog` writes per run its shards (rf, electorate size, excess over the minimum, coordinators among replicas)
    and nonzero rows.
  - **Harness support (checked):** every quorum size comes from `Shard` (no rf/2 in the schedule package). rf 3:
    slow = recovery quorum 2, the minimum electorate is the full one (never shrunk). rf 6: maxFailures 2, slow =
    recovery quorum 4, fast quorum (full electorate) 4 privileged / 5 simple, minimum electorate 5 (so 5 or 6). rf 9:
    quorum 5, minimum electorate 6 privileged / 7 simple. Electorates reachable: rf 5 P 4|5, N 5 only; rf 7 P 5/6|7,
    N 6|7; rf 9 P 6/7/8|9, N 7/8|9 (excess clamped to rf - 1; P = the privileged controls medium-path-quorum-fixed,
    privileged-epochs-fixed, privileged-multi-key-fixed, track-stable-fixed; N = the others). Every run passed in
    every arm (m1 1.26M, m2 393k, s1 755k, o1 126k runs).
  - **(1) Rates by rf** (`m-rates.txt`; pooled over the controls, same seeds; per run | per CPU-h, relative to rf 5;
    CPU per run rf 3 0.68x, 5 1 (1.24 ms), 6 1.19x, 7 1.31x, 9 1.73x):
    | row | rf 3 | rf 6 | rf 7 | rf 9 |
    |---|---|---|---|---|
    | C-rec-8c (rf 5: 2.26e-3 per run) | 0.73 / 1.07 | 1.29 / 1.09 | 0.86 / 0.66 | 0.77 / 0.45 |
    | rec Q NEITHER (0.090) | 0 / 0 | 1.00 / 0.85 | 1.24 / 0.95 | 1.35 / 0.78 |
    | rec Q NEITHER, minimal overlap | 0 / 0 | 1.31 / 1.11 | 0.76 / 0.58 | 0.57 / 0.33 |
    | rec Q NEITHER, straddles | 0 / 0 | 1.46 / 1.23 | 1.47 / 1.12 | 1.72 / 1.00 |
    | C-stbl-c-bc (2.3e-3) | 0.83 / 1.22 | 0.49 / 0.42 | 1.27 / 0.97 | 1.34 / 0.78 |
    | RA F5 (7.0e-3) | 0.93 / 1.37 | 1.74 / 1.47 | 1.04 / 0.79 | 1.03 / 0.60 |
    | RA F6 | 0.77 / 1.14 | 1.09 / 0.92 | 0.99 / 0.76 | 1.02 / 0.59 |
    | C-rec-9 | 1.11 / 1.63 | 1.08 / 0.91 | 1.06 / 0.81 | 1.08 / 0.63 |
    Q3 situation 14 / 3 / 14 / 10 runs (rf 5 / 6 / 7 / 9; 0 at rf 3), RA F8 3 / 0 / 5 / 3, C-rr-4a 6 / 0 / 0 / 4:
    too few to rank. **By electorate** (`m1-grpe.txt`, within P or N, per run): in P the smallest electorate is the
    worst: rf 5 full vs 4: C-rec-8c 1.35x (4.46 vs 3.30e-3, intervals apart), RA F5 1.27x; rf 9 e9 vs e6: C-rec-8c
    1.24x, RA F5 1.41x, C-stbl-c-bc 1.31x; rf 7 flat (e5 ~ e6 ~ e7). In N the reduced electorate (rf - 1) equals or
    beats the full one (rf 7 e6 vs e7: C-stbl-c-bc 1.27x, RA F5 1.37x). Excess among reduced sizes: flat.
    **By coordinators among the shard's replicas** (`m1-rfc.txt`): the panel lives in runs with two coordinators
    among the replicas (c2: 23-27% of runs; C-rec-8c 5.7e-3 per run vs 1.4e-3 at c1, NEITHER only there).
  - **Answer to the user's (b): at the benchmarks' workload (-ops 1-2) C-rec-8c and the other rare rows do not need
    more replicas.** R38's "no quorum with neither coordinator" was at the default 4-15 operations; with at most two
    transactions, a rf 5 shard always has a quorum avoiding both coordinators (5 - 2 = 3). Per run, larger rf raises
    the NEITHER quorums (+24 | +35%), the straddling ones and C-stbl-c-bc (+27 | +34%), but lowers C-rec-8c (-14 |
    -23%) and minimal-overlap NEITHER quorums (-24 | -43%); per CPU-h rf 5 is best or tied on every row except
    C-stbl-c-bc (rf 7 0.97x) and straddles. rf 3 and rf 6 are *not* poorer here: rf 3 has no NEITHER quorums (as
    expected) but the best per-CPU-h C-rec-8c, C-stbl-c-bc, RA F5 and C-rec-9; rf 6 has the most C-rec-8c,
    minimal-overlap and RA F5 per run, but half the C-stbl-c-bc. **Descriptive check at -ops 2-4** (`o1-rf.txt`, rf
    5 / 7 / 9, 42k runs each): the same ordering (per CPU-h C-rec-8c 1 / 0.61 / 0.44, minimal 1 / 0.64 / 0.36;
    per run NEITHER 1 / 1.23 / 1.31, C-stbl-c-bc 1 / 1.24 / 1.13), and at rf 5 NEITHER quorums still form at 3-4
    coordinators (0.60 | 0.68 per run: NEITHER excludes the pair's two coordinators only). Side observation (not
    topology): -ops 2-4 gives more of every panel row per CPU-h than -ops 1-2 at rf 5 (C-rec-8c 11.0k vs 6.9k per
    CPU-h, RA F5 ~2.4x, minimal-overlap ~2.9x); the workload is a bigger lever than the topology.
  - **(2) Proposal** (the user's preference for 7 and 9, rf 5 kept, rf 3 and 6 low; the costs are measured, not
    hidden): benchmarks' shared options `-rf 3,5,5,5,5,5,5,6,7,7,7,7,7,7,7,7,9,9,9,9 -electorates 0.5` (rf 3 0.05,
    5 0.30, 6 0.05, 7 0.40, 9 0.20) and `electorateExcessWeights` 1/1/2 (reduced electorates biased to the larger
    sizes; at rf 5 it changes nothing, only the chance does). CPU per run 1.17x (predicted) | 1.165x (screened);
    per CPU-h the panel rows fall to 0.71-1.0x. A cheaper variant, U2 (3 0.05, 5 0.40, 6 0.05, 7 0.35, 9 0.15;
    `-rf 3,5x8,6,7x7,9x3`): 1.12x CPU, per CPU-h 0.77-0.99x (predicted from (1), not screened).
  - **Screen marks, fixed before running** (`screen.sh`: cur = `-rf 5,5,5,7 -electorates 0.7` (excess 1/1/1) vs prop
    = the proposal; 600 s per arm, same seeds). Predictions from the rf mixture of (1) with electorates as measured:
    CPU per run 1.17x; per run C-rec-8c 0.93, rec Q NEITHER 1.05, minimal overlap 0.83, C-stbl-c-bc 1.07, RA F5
    1.04, RA F6 1.00. S1: CPU per run prop/cur in [1.10, 1.30]. S2: every control run passes in both arms (rf 3 and
    6 included). S3: the per-run ratios of those six rows within +-0.12 of the predictions (else the electorate
    change has an effect of its own, reported as such). S4: no panel row per CPU-h below 0.65x cur with 95%
    intervals apart.
  - **Screen results** (`s1-cmp.txt`, 377,295 runs per arm; realised rf shares 0.046 / 0.276 / 0.046 / 0.368 /
    0.183, reduced electorates 0.42 vs 0.46 of shards): **S1 passes** (1.165x); **S2 passes** (all passed); **S3
    passes**: per run C-rec-8c 0.98, NEITHER 1.05*, minimal 0.82*, C-stbl-c-bc 1.06, RA F5 1.05, RA F6 1.02 (all
    within 0.05 of the predictions: the electorate change has no measurable effect of its own); **S4 passes**: per
    CPU-h C-rec-8c 0.84*, NEITHER 0.90*, minimal 0.71*, straddles 1.01, C-stbl-c 0.89*, C-stbl-c-bc 0.91, RA F2
    0.89*, F5 0.90*, F6 0.87*, C-rec-9 0.92. Flagged (intervals overlap, below 0.65x): Q3 situation 12 vs 5 runs
    (0.36x per CPU-h), C-rr-4a 5 vs 1; RA F8 1 vs 5.
  - **How it enters the re-baselining** (Design, generation-6 plan, item 1b): the benchmarks' Options line (the N
    line) and RarePanel's defaults change to the proposal's `-rf`/`-electorates`; electorateExcessWeights 1/1/2
    becomes a generation-6 default; the tests' scenario strings and ScenarioOptions' NARROW_RFS stay (Scenario
    Fingerprint unchanged); the generation-6 KnownDetections search, the held-out re-establishment and the
    post-merge measurement use the new N line, so the new baseline's detection rates include the topology change
    (not separable from the rest of generation 6 afterwards; if the coordinator wants it separable, queue 53's
    successor can run S4bO at both N lines: ~0.3 CPU-h of controls plus the hard set twice).
  - **recSameNodeChance (the user's (a)):** the generation-6 plan now has about 0.1, drawn per run uniformly over
    [0, 0.2] (a per-run draw recorded in the schedule's text, not Meta: Meta's scopes are [0.25, 1] and metaChance
    is 0 by default).
  - **Sighting (2026-12-01):** a grep of FaultBench for `privilegedSingleKey` printed configuration lines with their
    `Fault.` enum names (my filter matched `faults\.`, not `Fault\.`), among them the switch name of the UNSEEN
    configuration that PLAN.md already lists by name. No description, site or `activatedIf` branch. Also
    read a control's description naming a known UNSEEN configuration ("as recover-await-unstable-dep"). Nothing in
    this work uses either. Filter `Fault\.` from now on.
  - **Checkpoint R48.** Commits `bd0bc51d` (RarePanel; measurement only, Fingerprints not affected) and the notes.
    No requests (the separable measurement above is optional). Next: as the coordinator directs (the
    re-baselining after queue 52; or a workload screen, -ops 1-2 vs wider, if the coordinator wants it).

- **2026-12-01 (16:40 task: later recoveries at the previous recoverer's node; design note for planned tail actions;
  checkpoint R47).** Bench `bench/A-r47/` (`screen.sh`: Inventory + QuorumAudit control 1,500 runs warm-up 300, keys 1
  and 2, -ops 1-2, then RarePanel @control 900 s per arm; one JVM at a time; classes /tmp/A-r47).
  - **Built:** `recSameNodeChance` (0, off): a transaction's later planned recovery (index 2 on) starts at the previous
    recovery's node once that one has started there and is reachable (a keyed coin per flow), as a progress log
    retries at its own node; else its placement. Probe (600 runs, B + 1): taken 0.19 per run, void 0.01; same-node
    retries (R46's count) 0.02 vs B's 0.006.
  - **Marks, fixed before running** (arms B = S4bO +seqFate=TOTAL,idle=JUMP; BS5, BS10 = B + recSameNodeChance 0.5, 1):
    S1: RarePanel C-rec-8c per run, BS10 >= 1.2x B with non-overlapping 95% intervals (BS5 between); S2: taken >= 50%
    of attempts; guards as R45's (every control run passes; decisions <= +10%; both orders >= -3 points; rec Q NEITHER
    >= 0.9x; RarePanel rec Q NEITHER, minimal overlap, WP not reported, C-stbl-c, RA F2, F5, F6 not below 0.9x B with
    non-overlapping intervals).
  - **R47 results.** RarePanel (`pcmp-run.txt`, per run vs B; * = 95% intervals apart): **C-rec-8c BS5 1.22x*, BS10
    1.44x* (3.41e-3, r40's S4bO rate exactly): S1 passes**, monotone in the chance. Every other row 0.98-1.01x (RA F8
    1.25x on 5 vs 4 runs). S2 passes: taken 0.124 (BS5) and 0.230 (BS10) per run, void 0.005-0.008 (97%). Inventory +
    QuorumAudit: decisions -0.2 | +0.2%, both orders identical, rec Q NEITHER 0.98-1.01x, tail Home runs and tail
    recoveries unchanged, every control run passed. **Guards pass.** Reading: under the jump, C-rec-8c's shortfall
    was placement (no later recovery at the earlier recoverer's node), not the loss of racing tail actions; planning
    the progress log's retry-at-its-node recovers it at no cost elsewhere. **Proposal:** recSameNodeChance 1 in the
    generation-6 defaults (or 0.5, if a mix of placements is preferred; its effect is linear).
  - Design note (no code): "Planned tail-like actions" in Design (slow-reply timeouts at slots, crashed-coordinator
    timeouts at slots, recovery/fetch starts at slots), for the case that queue 52 shows the jump costs detections.
  - **Checkpoint R47.** Commit: see git log (recSameNodeChance, glossary, coverage; Scenario, schedule, known-schedule
    Fingerprints identical, **features d8fbb97564a6d256**; the seven tests pass; BurnTest -s 1 956/0/41/2/1). No
    requests.

- **2026-12-01 (16:15 task: C-rec-8c's origin and slow-reply timeouts; what in TJC could cost medium-path-quorum and
  committed-no-wait; checkpoint R46).** Bench `bench/A-r46/` (`act.sh`). Queue 51 (from the coordinator):
  TJC hard 35/72 vs S4bO 43/72 (mean P@600s 0.58 -> 0.49; medium-path-quorum 6 -> 3, committed-no-wait 4 -> 1, ...);
  queue 52 ablates TJ and TJT.
  - **Built (counts and a tool only):** `ActivationRates` (per fault config and arm, over the same genomes: shares of
    runs that activate the config's faults, fail, and fail after activating; a diagnosis, never steering) and the
    director count `rec retry same node <earlier origin> -> <later origin>, same|new flow, awaited|no await, timed
    out|no timeout` (a node's BeginRecovery followed by its own at a higher ballot, the earlier heard by a majority and
    deciding nothing at its ballot: C-rec-8c's shape, from the director's rounds).
  - **Readings planned (descriptive, no pass marks):** per config, S4bO vs J isolates the jump under RULES, S4bO vs T
    TOTAL without the jump, T vs TJ the jump under TOTAL, TJ vs TJC the doubling crash law (fewer crashes), TJ vs TJT
    the triangular one; a mechanism is implicated when the activation share falls along it by more than its 95%
    interval (1,500 runs per arm: about +-0.02 at 0.2).
  - **(b) Activation shares** (`act.txt`; 1,500 runs per config and arm, same genomes; S4bO | J | T | TJ | TJC | TJT):
    medium-path-quorum 0.172 | 0.168 | 0.137 | 0.169 | 0.167 | 0.171; committed-no-wait 0.029 | 0.029 | 0.017 | 0.025
    | 0.025 | 0.025; discard-preaccept-deps 0.134 | 0.128 | 0.116 | 0.127 | 0.134 | 0.127; privileged-skip-earlier-wait
    0.155 | 0.149 | 0.192 | 0.148 | 0.136 | 0.145; recover-accept-skip-wait 0.017 | 0.017 | 0.021 | 0.018 | 0.011 |
    0.013; fast-quorum-medium-path 0.338 | 0.325 | 0.299 | 0.326 | 0.339 | 0.333; recover-await-committed 0.011 |
    0.011 | 0.009 | 0.013 | 0.011 | 0.011. No run failed (detections are ~1e-5 per run: not measurable here). Runs/s
    TJC 1.2x S4bO (571 vs 470 on medium-path-quorum). **Reading:** TJC reaches the faults' switches as often as S4bO
    (medium-path-quorum 0.97x, committed-no-wait 0.86x, within or near the intervals); none of the mechanisms
    (jump, TOTAL with the jump, the crash laws) lowers activation beyond noise, except T without the jump (lower on
    most) and the crash laws on recover-accept-skip-wait (0.65x, 17 vs 26 runs: suggestive). So TJC's 35/72 vs 43/72,
    if real, comes **after activation**: what follows the switch (the harm's propagation), not reaching it. The
    mechanism that changed after activation is the tail's timing: S4bO takes 79% of its tail decisions while
    segments still hold messages (1.16 Home runs, 0.55 awaited-reply timeouts, 1.32 crashed-coordinator timeouts per
    run), i.e. recoveries and timeouts racing late messages; under the jump these wait until the schedule is
    exhausted. RarePanel agrees (TJ per run: C-rec-8c 0.71x, RA F5 0.88x, F6 0.89x, C-stbl-c 0.92x; R44b). The crash law
    (TJ vs TJC) reads as second order at activation; queue 52's TJ vs TJT vs TJC separates it on detections.
  - **(a) C-rec-8c's shape by origin** (`retry-*.txt`, Inventory 3,000 runs, keys 1; per run): a node's BeginRecovery
    followed by its own at a higher ballot, the earlier heard by a majority and deciding nothing: S4bO 0.0060, T 0.0096,
    TJ 0.0060. In S4bO and TJ nearly all are **a planned recovery followed by another planned recovery placed at the
    same node** (0.006; new flow, no await, no timeout); T's excess is tail Home runs re-recovering at the node of an
    earlier planned recovery (0.0053, of which 0.002 after a timeout). Only 18-29 events per arm: weak power, and this
    count does not reproduce RarePanel's S4bO-TJ gap (it is one config of RarePanel's eight, without conformance's
    exact 'decided'). **Reading:** the retry at the same node is mostly placement (a second recovery at the first's
    node), and partly the progress log re-running a recovery at its node; timeouts of slow replies explain at most a
    third. **Proposal (not built):** a placement role for later recoveries, SAME (the previous recovery's node, as a
    progress log retries), at a weight, rather than slow-reply timeouts first; then held-reply timeouts if C-rec-8c
    is still short.
  - **Checkpoint R46.** Commit: see git log (ActivationRates; the retry counts; Fingerprints identical, features
    3c17b165463ceb06 unchanged; ExplainerSync, DirectedHarness pass). No requests. Next: the SAME placement role
    (screen with RarePanel C-rec-8c and the R45 guards), then the held-reply timeouts; re-baselining after queue 52.

- **2026-12-01 (13:35 task: the crash law; C-rec-8c from planned recoveries; G6 in every run; the re-baselining plan; checkpoint R45).**
  Bench `bench/A-r45/` (`screen.sh`, `r45.py`, `panel.sh`; Inventory + QuorumAudit control 1,500 runs warm-up 300, keys
  1 and 2, `-ops 1-2`, one JVM at a time while queue 51 runs; classes /tmp/A-r45).
  - **Built:** `crashLaw` TRIANGULAR (default under crashModel=RUN; coordCrashMax 0.9,
    coordCrashMode 0.25, recCrashMax 0.3, recCrashMode 0.02) | DOUBLING (21ef6526's); `anchorOtherCoordChance` (0, off)
    with `otherCoordAnchorWeights` over Y/PA sent, Y/PA delivered ONE, QUORUM, Y/PA replies QUORUM, Y/AC delivered ONE:
    a recovery of X anchored on another transaction Y's coordinator rounds (Y sharing a key; void, falling to the own
    draw, if none). Why: C-rec-8c is a recovery that reached a quorum but decided nothing and retried (Recover: later
    transactions that might have committed without witnessing X are awaited, and the outcome Unknown retries; or a
    Redundant reply retries), so it needs X's recovery while a conflicting Y is undecided. Under idle=JUMP the tail's
    recoveries start after every segment fired (Y decided); planned recoveries anchored on Y mid-flight are the planned
    form. G6 in every run needs no code: `gapShares=0.5/0.5/0.5/1,timeoutDelayWeights=0/1` (every dropped request's
    timeout at its drawn 1-16 events).
  - **Marks, fixed before running** (arms on S4bO: B +seqFate=TOTAL,idle=JUMP; BA B +anchorOtherCoordChance=0.3; BG B
    +G6 in every run; BAG both; BK B +crashModel=RUN (triangular); BKd B +crashModel=RUN,crashLaw=DOUBLING,
    coordCrashMax=0.6 (= queue 51's TJC law)):
    - A1 (BA, BAG): RarePanel C-rec-8c per run >= 1.3x B with non-overlapping 95% intervals, and >= 0.9x r40's S4bO
      (3.41e-3).
    - A2 (BA): other-coordinator anchors reached >= 50% of those drawn; tail Home runs and tail recoveries <= 1.1x B.
    - G1 (BG, BAG): tail AWAITING_REPLY timeouts <= 0.7x B; scheduled timeouts fired >= 2x B; tail Home runs and tail
      recoveries <= 1.0x B.
    - K (BK): crashed flows per run in [0.5, 1.2] at k1 and k2; REC crashes <= 0.25 per run; runs without a crash 30-60%.
    - Guards (every arm vs B): every control run passes; runs/s >= -10%; decisions <= +10%; both orders >= -3 points;
      rec Q NEITHER >= 0.9x; RarePanel (B, BA, BG, BAG at 900 s each): none of rec Q NEITHER, minimal overlap, WP not
      reported, C-stbl-c, RA F2, F5, F6 below 0.9x B with non-overlapping intervals.
  - **R45 results, Inventory + QuorumAudit** (`r45.py B BA BG BAG BK BKd`, per run k1 | k2; every control run passed in
    every arm; runs/s are confounded by queue 51's four JVMs on the same 5 cores, B itself 356 | 291 vs R44's 451 | 414):
    | | B | BA | BG | BAG | BK | BKd |
    |---|---|---|---|---|---|---|
    | tail Home runs | 0.777 / 0.743 | 0.757 / 0.736 | 0.705 / 0.636 | 0.699 / 0.652 | 0.885 / 0.900 | 0.910 / 0.900 |
    | tail-started recoveries | 0.355 / 0.348 | 0.350 / 0.347 | 0.329 / 0.279 | 0.328 / 0.286 | 0.382 / 0.364 | 0.380 / 0.367 |
    | tail decisions | 4.52 / 4.48 | 4.40 / 4.34 | 3.82 / 3.75 | 3.74 / 3.71 | 4.31 / 4.40 | 4.17 / 4.12 |
    | tail AWAITING_REPLY timeouts | 0.439 / 0.420 | 0.414 / 0.387 | 0.161 / 0.162 | 0.151 / 0.160 | 0.588 / 0.620 | 0.592 / 0.605 |
    | timeouts registered / fired as scheduled | 0.96 / 0.54 | 0.95 / 0.54 | 3.73 / 2.09 | 3.67 / 2.07 | 0.91 / 0.48 | 0.95 / 0.50 |
    | decisions | 97.2 / 106.7 | 95.2 / 104.6 | 97.3 / 106.0 | 95.5 / 104.4 | 99.9 / 109.8 | 98.9 / 108.7 |
    | both orders % | 54.3 / 57.4 | 53.9 / 56.8 | 54.3 / 57.4 | 53.9 / 56.8 | 57.2 / 56.0 | 58.1 / 56.3 |
    | rec Q NEITHER | 0.119 / 0.139 | 0.115 / 0.126 | 0.119 / 0.130 | 0.114 / 0.119 | 0.123 / 0.137 | 0.121 / 0.142 |
    | crashed flows (COORD / REC) | 1.11 (0.93/0.18) | = | = | = | 0.73 (0.58/0.15) | 0.55 (0.46/0.10) |
    | runs with 0 / 1 crashes % | 30 / 38 | = | = | = | 47 / 36 | 57 / 32 |
    Other-coordinator anchors (BA): drawn 0.34 per run, void 0.09-0.11 (no Y sharing a key: 1-transaction runs draw
    none), reached 0.30 (88%), early fallbacks 0.02. **A2 passes; G1 passes** (tail AWAITING_REPLY 0.37 | 0.39x,
    scheduled timeouts 3.9x, tail Home runs 0.91 | 0.86x, tail recoveries 0.93 | 0.80x); **K passes** (0.73 crashes
    per run, REC 0.15, 47% of runs without a crash; triangular vs DOUBLING-0.6: +33% crashes, both orders alike).
    Guards: decisions within (-2 to +3%); both orders BA/BAG -0.4 | -0.6 points; rec Q NEITHER BA 0.97 | 0.91x, BG
    1.00 | 0.94x, **BAG 0.96 | 0.86x (k2 fails 0.9x narrowly)**; runs/s not judged (contention).
  - **R45 RarePanel** (`panel.sh`, @control 900 s run CPU per arm, one JVM; `pcmp-run.txt`; per run vs B; * = 95%
    intervals apart): **C-rec-8c: BA 0.99x, BG 0.95x, BAG 0.93x (B 2.37e-3; r40's S4bO 3.41e-3 = 1.44x B*): A1 fails,
    the other-coordinator anchors do not bring it back.** Guards: rec Q NEITHER BA 0.95x*, BAG 0.94x*; minimal overlap
    BA 0.92x*, BAG 0.90x* (at the mark); straddles BA 0.89x*, BAG 0.88x*; inv Q NEITHER BA 1.12x*; WP, C-stbl-c, RA
    F2, F5, F6 0.97-1.05x (all pass). BG: every row 0.95-1.01x.
  - **Reading (C-rec-8c).** The hypothesis "X's recovery while a conflicting Y is undecided" is wrong or insufficient:
    BA starts 0.30 recoveries per run on Y mid-flight and the rate does not move. C-rec-8c is counted when the same
    node sends a new BeginRecovery at a higher ballot after an attempt with a quorum that decided nothing; besides
    Recover's own retries (awaited Unknown, Redundant) that includes a failed attempt (e.g. timed out) re-run at the same
    node by its progress log. T (2.77x) and S4bO (1.44x) had tail timeouts of awaits and Home runs while segments were
    held, i.e. recovery rounds timed out on replies that were only slow. **Next candidate (not built): planned timeouts
    of held replies** (G6 extended: a round's awaited replies time out at its drawn 1-16 events if still held, whatever
    the fate; the protocol's timeouts are on slowness, not only on loss), with the attribution counted first (C-rec-8c
    by the earlier attempt's end: Recover's retry, timeout, preempted; by the new attempt's origin: planned, Home run).
  - **Checkpoint R45.** Commit: see git log (crashLaw TRIANGULAR / DOUBLING, anchorOtherCoordChance with its weights,
    glossary, coverage; all off by default except crashLaw, which acts only under crashModel=RUN; Scenario, schedule,
    known-schedule Fingerprints identical, **features 3c17b165463ceb06**; the seven tests pass; BurnTest -s 1
    956/0/41/2/1). Generation-6 plan: Design. **Proposals for the user:** adopt crashLaw TRIANGULAR and G6 in every run
    (both passed); do not adopt anchorOtherCoordChance (null on C-rec-8c, small losses on rec Q NEITHER); C-rec-8c's
    0.7x under JUMP stays open (next: attribution, then held-reply timeouts). **Requests:** none (the generation-6 plan's
    step 4 search becomes one at the re-baselining).

- **2026-12-01 (09:00 task, refined 12:10: crashes per transaction; total fate's cost and the tail after the schedule; Home runs; checkpoint R44).** Commit: see git log (`crashModel=RUN` per transaction, `idle=JUMP`, Home-run counts; all off by default; Scenario, schedule, known-schedule Fingerprints identical, **features 8d38fb53e326d98b**; the seven tests pass; BurnTest -s 1 956/0/41/2/1). Plan: Design, "TOTAL as the sole fate model". **No requests.** Next (after the user's agreement): the C-rec-8c shortfall under JUMP (planned recoveries from partial knowledge), G6 in every run, then generation 7. Bench
  `bench/A-r44/` (`screen.sh`, `r44.py`; Inventory + QuorumAudit control 1,500 runs warm-up 300, keys 1 and 2, `-ops
  1-2`; classes copied to /tmp/A-r44; S4bO43 = R43's S4bO files, S4bO = re-run with this code's new counts).
  - **Marks for (2), fixed before running** (arms on S4bO: T +seqClock=TAIL,seqFate=TOTAL (as R42/R43); TJ T
    +seqIdle=JUMP; EJ +seqFate=TOTAL,seqIdle=JUMP (EVENTS clock); RJ +seqIdle=JUMP (RULES, side check)):
    - H (the hypothesis, arm T): >= 50% of T's tail decisions are taken while a segment still holds messages, and
      T's tail PROGRESS_LOG decisions with segments held >= 0.5x its excess of tail Home runs over S4bO.
    - J1 (TJ, EJ): tail Home runs <= 1.1x S4bO and tail-started recoveries <= 1.1x S4bO (T: ~1.4-1.5x); tail decisions
      with segments held 0 (by construction, a check); tail episodes <= 1.1x S4bO.
    - Guards (TJ, EJ vs S4bO): every control run passes; decisions <= +10%; runs/s >= -10%; both orders >= -5 points;
      rec Q NEITHER per run >= 0.9x; client lost not above S4bO's + 50%. RJ: reported only.
    - RarePanel @control 1200 s, arm TJ (and EJ if J1 passes only there) against r40's S4bO and r42's T (behaviour
      unchanged since): no rate among rec Q NEITHER, minimal overlap, WP not reported, C-stbl-c, RA F2, F5, F6,
      C-rec-8c below 0.85x S4bO with non-overlapping 95% intervals.
  - **R44a (segments-only jump, `seqIdle=JUMP`, superseded by `idle=JUMP`; files `*a-*`)**, per run k1 | k2:
    H passes: in T, 5.82 | 5.61 of 6.99 | 6.87 tail decisions (83%) are taken while a segment still holds messages
    (S4bO, RULES: 4.30 | 4.11 of 5.45 | 5.32, 79%), and T's tail PROGRESS_LOG decisions with segments held, 2.04 |
    1.84, exceed its excess of tail Home runs over S4bO (0.45 | 0.44). TJ (= EJ: with the jump the clock hardly
    matters): tail Home runs 0.79 | 0.73 (S4bO 0.955 | 0.870: 0.83 | 0.84x; T 1.40), tail-started recoveries 0.361 |
    0.346 (0.83 | 0.82x; T 0.611), tail episodes 3.01 | 2.91 (0.88x), decisions 97.0 | 106.2 (-5 | -4%; T +9 | +7%),
    runs/s +3%, both orders 54.3 | 57.3 vs 55.5 | 59.4 (-1.2 | -2.1 points; T's +3.5 | +3.0 gain is lost), rec Q
    NEITHER 0.99 | 0.95x, anchor fallbacks at quiescence 0.15 vs 0.24 (T 0.73), drain firings 1.28 vs 4.16. RJ
    (RULES + jump) alike: tail Home runs 0.79, recoveries 0.36. J1 and the guards pass.
  - **The user's refinement (12:10): the tail acts only once the run's schedule is exhausted.** Built as `idle=JUMP`
    (replacing `seqIdle`): the jump also goes to registered coordinator timeouts (G6) still awaited, both clocks
    advancing by the jump (timeouts now on `timeClock()` = events + jumps; unchanged under TAIL). Marks for R44b (set
    after R44a's results, for the general rule): arms S4bO, J (+idle=JUMP), T, TJ (T +idle=JUMP).
    - J1' (J, TJ): tail decisions with segments held 0; tail Home runs <= 0.9x S4bO; tail-started recoveries <= 0.9x
      S4bO; tail episodes <= 0.95x S4bO.
    - Guards (J, TJ vs S4bO) as R44a's; RarePanel @control 1200 s arms J and TJ against r40's S4bO and r42's T, as
      R44a's mark.
    - (2) descriptive: tail Home runs and tail-started recoveries by what the replicas knew (`tail home known`: the
      furthest status at a reachable node, this node's, whose client waits).
  - **R44b results** (`r44.py S4bO J T TJ`, per run k1 | k2; every control run passed in every arm):
    | | S4bO | J | T | TJ |
    |---|---|---|---|---|
    | tail Home runs | 0.955 / 0.870 | 0.787 / 0.755 | 1.400 / 1.308 | 0.777 / 0.743 |
    | tail-started recoveries | 0.435 / 0.421 | 0.353 / 0.357 | 0.611 / 0.593 | 0.355 / 0.348 |
    | tail episodes / decisions | 3.42 / 5.45 | 3.00 / 4.58 | 5.30 / 6.99 | 2.97 / 4.52 |
    | tail decisions with segments held | 4.30 (79%) | 0 | 5.82 (83%) | 0 |
    | idle jumps to a segment / to a timeout | - | 3.28 / 0.15 | - | 6.06 / 0.16 |
    | decisions | 101.8 / 110.8 | 97.5 / 107.3 | 110.6 / 119.0 | 97.1 / 106.7 |
    | runs/s | 435 / 384 | 420 / 400 | 410 / 378 | 451 / 414 |
    | both orders % | 55.5 / 59.4 | 54.8 / 58.0 | 59.0 / 62.4 | 54.3 / 57.4 |
    | rec Q NEITHER | 0.119 / 0.147 | 0.116 / 0.141 | 0.134 / 0.144 | 0.119 / 0.139 |
    | anchor fallbacks at quiescence | 0.24 | 0.14 | 0.71 | 0.14 |
    | segment firings at the drain | 4.16 / 4.41 | 1.35 / 1.45 | 5.07 / 5.19 | 1.28 / 1.37 |
    | timeouts fired (G6, scheduled) | 0.27 / 0.24 | 0.53 / 0.50 | 0.29 / 0.24 | 0.54 / 0.49 |
    **J1' passes in J and TJ** (Home runs 0.82 | 0.87x and 0.81 | 0.85x; tail recoveries 0.81 | 0.85x and 0.82 |
    0.83x; episodes 0.88 | 0.90x and 0.87 | 0.89x); **guards pass** (decisions -4 | -3% and -5 | -4%; runs/s -3 | +4%
    and +4 | +8%; both orders -0.7 | -1.4 and -1.2 | -2.0 points; rec Q NEITHER >= 0.95x; client lost 0.003 as
    S4bO). Readings: (i) the coordinator's hypothesis holds, and **not only for TOTAL**: under RULES too 79% of tail
    decisions are taken while a segment still holds messages; TOTAL only made it worse (no early releases). (ii)
    With the jump, TOTAL costs nothing over RULES (TJ ~ J on every row; R44a's EJ = TJ: seqClock no longer matters).
    (iii) T's both-orders gain (+3.5 points) was the tail's doing (tail actions interleaved with held segments); it
    goes with the jump. (iv) The jump to timeouts doubles the G6 timeouts that fire as scheduled (0.27 -> 0.53),
    taking them from the tail.
  - **R44b RarePanel** (`panel.sh`, @control 1200 s run CPU per arm, two in parallel; `pcmp.py`; per run, vs r40's
    S4bO; * = 95% intervals apart): J | TJ: rec Q NEITHER 0.96 | 0.96x*, minimal overlap 0.99 | 0.99x, WP not
    reported 0.97 | 0.90x, C-stbl-c 0.93 | 0.92x*, RA F2 0.96 | 0.93x*, F5 0.91 | 0.88x*, F6 0.91 | 0.89x*, C-rec-9
    0.98 | 0.92x, **C-rec-8c 0.72 | 0.71x* (fails the 0.85x mark)**. (T, r42: C-rec-8c 2.77x*, rec Q NEITHER 1.20x*,
    minimal overlap 1.38x*.) Per CPU-h (across sessions, so load-confounded) J and TJ are 1.1-1.2x S4bO on most rows
    and C-rec-8c 0.88 | 0.87x. **Reading:** C-rec-8c (and T's high recovery rates) come from tail recoveries racing
    messages still held in segments, i.e. recoveries from partial knowledge that nobody planned. With the jump they
    start only after the schedule is exhausted, so they see more. Under the principle that situation should come from
    planned recoveries; candidates: recovery anchors "while X's later rounds are held" (a start anchored to a
    segment's slot rather than its delivery), or a higher competingRecoveryChance under JUMP. Screen those before any
    default.
  - **(2) Tail Home runs by what the replicas knew** (`known.py`, S4bO k1; J alike, scaled ~0.82x): of 0.957 tail
    Home runs per run, the furthest status at a reachable replica is undecided 0.49 (own client waiting 0.43),
    **committed 0.33 (own 0.30), stable 0.10 (own 0.09)**, applied 0.02 and invalidated 0.02 (both only with another
    client waiting). Of 0.434 tail-started recoveries: undecided 0.21, **committed 0.15, stable 0.07**, applied or
    invalidated 0.002. So **half of the tail's Home runs and recoveries concern a transaction already decided at some
    replica but applied at none**. Why the client is not told directly: the tail's notifyClient (ScenarioState) needs
    a reachable replica with the transaction Applied with its result (or Invalidated), and that does cover every
    applied/invalidated case (none occurs with the own client waiting). A Committed or Stable replica has no result:
    the outcome needs execution, i.e. the reads at every shard and an Apply with the writes, which only a
    coordinator (original or recovering) computes; so the client cannot be told without a coordinator acting, and the
    Home run (MaybeRecover: CheckStatus, then Recover, which finds the decision and executes it) is the protocol's way
    to finish it. These are completion actions, not losses. What could remove them without more recoveries: (a)
    `idle=JUMP` (the coordinator's own Stable/Apply/Read segments fire before the tail acts: -18%); (b) planned
    coordinator timeouts (G6) in every run, so a live coordinator whose messages were dropped retries on schedule
    (Read/Apply retries are its own, not recoveries); (c) a scheduled recovery of the crashed coordinator's
    transaction (already planned: 1-2 per crashed coordinator). Remaining tail recoveries are then the protocol's
    liveness backstop, as intended.
  - **(2) Entry points.** `entryWeights` already allow planned recoveries to start through MaybeRecover
    (MAYBE_RECOVER, as HomeState.runHome calls it with the node's own progress token): 0.10 for a WITNESS start node,
    0.05 for UNSEEN and NEITHER (12.5% of runs at S4bO -ops 1-2 have a direct MaybeRecover start; its outcomes are
    counted `direct MaybeRecover done ProgressToken <status>`). So the user's alternative to homeRuns=GENES exists;
    the plan (Design, below) retires homeRuns=GENES and meta-randomises the MAYBE_RECOVER weight instead.
  - **(1) Crashes: `crashModel=RUN` per transaction (built; off by default).** Per run: c ~ U[0, `coordCrashMax`
    0.6] per original coordinator; first recoveries' r between `recCrashMin` 0.02 and `crashChanceCap` 0.75, each
    doubling `recCrashPerDoubling` 0.5 times as likely as the previous (truncated exponential in log2 r: mean 0.075,
    median 0.039, P(r > 0.3) 4%); decay d ~ U[0, 0.8] per successive recovery; the old per-run targets
    (coordCrashesPerRun, recoveryCrashesPerRun) are gone (they now fail to parse; `crashModel=RUN` before this commit
    meant them). Screen (Inventory, per run k1 | k2; K6 the defaults, K8 coordCrashMax 0.8, K4 0.4, Kq1
    recCrashPerDoubling 1 (log-uniform); S4bO43 = R43's):
    | | S4bO43 | K6 | K8 | K4 | Kq1 |
    |---|---|---|---|---|---|
    | crash genes (fired at slot / dead / not fired) | 1.12 (0.52/0.59/0.01) | 0.56 (0.27/0.29/0.00) | 0.68 (0.34/0.34/0.00) | 0.40 | 0.71 |
    | crashed COORD / REC | 0.93 / 0.18 | 0.46 / 0.10 | 0.57 / 0.11 | 0.30 / 0.10 | 0.45 / 0.26 |
    | runs with 0 / 1 / 2 / 3+ crashes % | 30/38/24/8 | 57/32/9/1 | 50/36/13/2 | 68/26/6/1 | 51/32/13/4 |
    | tail Home runs / tail recoveries | 0.96 / 0.44 | 1.18 / 0.49 | 1.15 / 0.48 | 1.23 / 0.52 | 1.25 / 0.50 |
    | decisions / both orders % / rec Q NEITHER | 101.8 / 55.5 / 0.119 | 106.1 / 59.8 / 0.127 | 106.6 / 58.6 / 0.134 | 106.5 / 59.7 / 0.119 | 106.9 / 59.0 / 0.128 |
    K6 gives 0.55 crashes per run (in the 0.5-1.2 aim, at its low end), K8 0.68; recoveries crash 0.10 per run (~8%
    of planned recoveries; Kq1's log-uniform 0.26). Every control run passed. Fewer crashes do not lower the tail's
    Home runs or recoveries (+20%: more live coordinators stalled on dropped messages, (2)'s committed-not-applied
    cases). The default stays 0.6 (the coordinator's example); 0.8 is the alternative if the user wants the middle of
    the range. Default workload (secondary check): not run (expected ~3 coordinator crashes per run at 10
    transactions; per-transaction rates scale with the transaction count by design).

- **2026-12-01 (08:00 task: the workload mismatch; checkpoint R43).** Bench `bench/A-ops/` (`screen.sh`: the R42
  arms at `-ops 1-2`, Inventory + QuorumAudit control 1,500 runs warm-up 300, keys 1 and 2; `r43.py`, `whyagg.py`,
  `why.py`); measurement commit `c8b7531d` (counts only, Fingerprints identical; ExplainerSync, DirectedHarness pass).
  - **(1) Confirmed.** Inventory and QuorumAudit without `-ops` draw 4 + nextInt(12) operations (Genome.random:
  4-15, about 9.9 transactions per run); RarePanel defaults to `-keys 1 -ops 1-2` (Request 14's), as do the
  benchmarks. **Screens at the default workload since R35:** R36 (`A-part/measure.sh`, `qa.sh`), A-seqprof, R37, R38,
  R39 (`measure.sh`, `measure2.sh`), R40 (`A-part/r40/measure.sh`), R41 (`A-p4`: eq, speed, p3, prof, screen), R42
  (`A-crash`: screen, screenb and the probes), and **R's tail census** (`bench/R-tail`: 300 runs, all with 2+
  transactions, 6.3 coordinator crashes). At `-ops 1-2`: R35 (`A-late/measure.sh`), `A-rebase`, and every RarePanel
  (R39-R42).
  - **(2) At -ops 1-2** (per run, k1 | k2; P = placeCoord=LOW; X = S4bOX; 1.51 transactions per run, 51% with 2):
    | | P | S4bO | K | H | T | X |
    |---|---|---|---|---|---|---|
    | crash genes (fired live / dead) | 1.12 (0.54/0.58) | 1.12 (0.52/0.59) | 1.33 (0.67/0.65) | 1.12 | 1.12 | 1.32 |
    | crashed COORD / REC | 0.94 / 0.18 | 0.93 / 0.18 | 0.93 / 0.39 | same as S4bO | same | 0.93 / 0.39 |
    | runs without a crash | 30% | 30% | 22% | 30% | 30% | 22% |
    | tail episodes / decisions | 3.7 / 6.0 | 3.4 / 5.5 | 3.5 / 5.5 | 2.8 / 4.3 | 5.3 / 7.0 | 4.3 / 5.6 |
    | tail Home runs | 1.07 / 1.05 | 0.96 / 0.87 | 0.98 / 1.00 | 0.44 / 0.44 (+2.14 sched) | 1.40 / 1.31 | 0.66 / 0.66 (+2.49) |
    | tail-started recoveries | 0.49 / 0.46 | 0.43 / 0.42 | 0.43 / 0.41 | 0.18 / 0.20 (+0.61) | 0.61 / 0.59 | 0.27 / 0.25 (+0.72) |
    | decisions | 110 / 119 | 102 / 111 | 105 / 114 | 115 / 127 | 111 / 119 | 127 / 136 |
    Crash genes: coordinatorCrashChance 0.76, interleaved recoveries' second draw 0.18, first recoveries 0.18 per run
    (S4bO). **Why each tail-started recovery happens** (S4bO k1; P alike): own client waiting 88% (another's 12%);
    coordinator crashed 40%, live 60%; decision none sent 47%, **sent but not delivered to the Home node 0%**, delivered
    to it 38%; a planned recovery had started 79%. Coarse: crashed + no decision 19%, crashed + decision sent 21%,
    **live + no decision 28%** (a live coordinator stalled on dropped or held replies: the tail picks a Home run before
    its timeouts), live + decision sent 32%. Other: fast decisions S4bO 0.129 | 0.223 vs P 0.116 | 0.207 (1.11 |
    1.08x: **R40's fast-decision gap, 0.85x at the default workload, is absent**); X 1.00 | 0.81x; PA overtaken then
    delivered P 0.83, S4bO 0.41 | 0.46, X 0.76 | 0.86 per run (R39's 2.7 at the default workload was S4bO > P).
  - **(3) The code (for the user's question a).** A run's work is complete once every client has a reply
    (`isWorkComplete`); the run ends when the director returns nothing and the clock cannot advance. Clients get
    replies from their coordinator, or from the tail (`client told by replica`: a reachable replica has the txn
    Applied or Invalidated; `client lost`). Home runs come **only from the liveness tail** (progressLogChance 0), and
    only while the work is incomplete: `Tail.tail` returns before its `unstall` once the work is complete. A Home
    entry is offered whenever a home-shard replica's DefaultProgressLog has a Home timer (any HomePhase that expects
    progress: Undecided, AwaitReadyToExecute, ReadyToExecute); the tail runs one when nothing scheduled can proceed
    and its keyed pick takes the 'home' category (uniform among timeouts, Waiting, Home, local timeouts). HomeState
    stays Undecided until the replica learns the decision is **durably** stable (`durability().isDurablyStable()`,
    carried by the coordinator's or a recoverer's later messages, e.g. InformDurable), not merely when a Commit or
    Stable arrives: hence 38% of recoveries start at a node the decision did reach. `runHome` calls MaybeRecover with
    its progress token: CheckStatus to a quorum; if the merged status shows progress past the token (or durable, or
    a coordinator active) it reports the new token, else it recovers (RecoverWithRoute, or Invalidate if unknown).
    So a Home run recovers the first time if a quorum knows nothing newer than this replica, and the next time
    otherwise.
  - **What changes from R36-R42.** (i) R42's crash finding: at -ops 1-2 the legacy model already gives 1.1 crashes
    per run (0.62 of coordinators), and **crashModel=RUN raises crashes to 1.32** (its per-run expectation over 1-2
    transactions caps near 0.62 per coordinator, and recovery crashes double to 0.39): its parameters were set for
    the wrong workload. (ii) 'Tail recoveries are loss-driven (decisions not reaching home replicas)' is wrong at
    -ops 1-2: none are 'sent, not at node'; 40% follow a crash, 28% a live but stalled coordinator, 32% a decision
    that is not yet known durable. (iii) homeRuns=GENES now passes its tail marks (tail Home runs 0.46x, tail
    recoveries 0.43 | 0.48x) but triples Home runs (2.6 vs 0.96) and recoveries from Home runs (0.79 vs 0.43).
    (iv) seqFate=TOTAL raises tail Home runs 1.47x and tail recoveries 1.4x at -ops 1-2 (default: 1.0 | 0.92x).
    (v) R40's fast-decision gap and R39's overtaking ranking do not hold at -ops 1-2. (vi) R41's P4 speed-up is
    byte-identical behaviour regardless (its % was measured at the default workload); RarePanel results (R39-R42)
    were already at -ops 1-2 and stand. Q6 at -ops 1-2 is 0.02 per run (1.36 at the default), so R36-R42's Q6
    guards say little about the benchmarks.
  - **Proposal (for the user's crash decision):** make RUN's rates per transaction, not per run: each run draws a
    coordinator chance uniform in [0, 2c] and a first-recovery chance uniform in [0, 2r] with the decay as now; with
    c 0.3, r 0.05 that is about 0.45 coordinator + 0.04 recovery crashes per run at -ops 1-2 (and ~3 at 10
    transactions). Not built: the target should be the user's, given 1.1 crashes per run today. Queue 50's S4bOX
    therefore measures *more* crashes than S4bO, not fewer.
  - **Checkpoint R43 (2026-12-01).** Commit `c8b7531d` and notes. From now on screens run at -ops 1-2 (the default
    workload only as a secondary check). No requests.

- **2026-11-30 (22:05 task: the user's decisions on crashes, R-tail.md P2 and P5; in progress, checkpoint R42).**
  Bench `bench/A-crash/` (`screen.sh inv|panel`, classes copied to /tmp/A-r42; `/tmp/A-probe/Probe.java`: generator
  only, crash genes per run by source).
  - **Crash breakdown first (S4bO keys 1, 600 runs, this code; counts `crash origin <source> <flow>: <how>`).**
    Crashed flows 7.40 per run (~9.9 planned transactions per run at control; 6.49 coordinators start): original
    coordinators 6.41 (**4.73 from coordinatorCrashChance 0.5 per transaction, 1.74 from interleaveRecoveries
    drawing the crash again** for a transaction without a planned recovery, crossRecoveryChance 1: effective 0.675 per
    transaction); first recoveries (firstRecoveryCrashChance 0.75 when a second is planned) 0.99. Of all, 3.49 per
    run fire as dead crashes (slot never sent). **Unplanned flows draw no crash genes (0)**; node-down crashes are a
    subset (crashNodeChance 0.1: 0.59 COORD, 0.11 REC per run take the node down), not a source.
  - **Built (`388e413c`, all off by default; Scenario, schedule, known-schedule identical; features ff84d9c8bae89f58;
    FeatureCoverageTest and ExplainerSyncTest pass):**
    - `crashModel=RUN` (generation only): per run lambda_c ~ U[0, 2 coordCrashesPerRun=2], each transaction's
      coordinator crashes at min(0.75, lambda_c/n), drawn once (no re-draw in interleaveRecoveries); lambda_r ~ U[0, 2
      recoveryCrashesPerRun=0.4], decay d ~ U[0, 2 recoveryCrashDecay=0.4]: recovery k (any planned, the last
      included; also the one interleaveRecoveries adds) at min(0.75, lambda_r/n) d^(k-1). Generator probe: n=10 2.0
      coordinator + 0.41 recovery crash genes per run; n=2 1.2 + 0.43. Inventory (S4bO k1 600 runs): **crashed flows
      7.40 -> 2.43 per run** (COORD 2.05, REC 0.39; 0 crashes in 16.5% of runs, 5+ in 13%). Tail Home runs barely
      move (17.3 -> 17.0 per run): they are driven by decisions not reaching home replicas, not only by crashes.
    - `homeRuns=GENES` (P2): see the glossary (tail). First look (300 runs k1, before homeRunChance 0.6 -> 0.8 and
      max 3 -> 6): 11.2 scheduled Home runs per run, tail Home runs 17.3 -> 13.3, more Home runs in total.
    - `seqFate=TOTAL` (P5): the user's 'total fate' is mostly today's SEQUENCE already (cuts at slots, then the
      rest's per-round/per-shard fate DELIVER/DROP/FAIL at its own slot, DROP registering its timeout); what is not
      planned at the round's open is the liveness rules bringing segments forward. Under TOTAL the anchor, waiter and
      callback rules skip messages a sequence holds; kept: the earliest-due firing at quiescence (a clock jump, no
      need-driven choice), the drain after the work, restSupersededDrop (a drop), seqOlderFirst (order at the
      recipient; open question). Pair with seqClock=TAIL for slots past the run's events.
  - **Screen R42, marks fixed before running** (Inventory + QuorumAudit control 1,500 runs warm-up 300, keys 1 and
    2; arms on S4bO: K +crashModel=RUN, H +homeRuns=GENES, T +seqClock=TAIL,seqFate=TOTAL, C +seqClock=TAIL (to
    isolate TOTAL), KHT all; RarePanel @control 1200 s per arm K, H, T, KHT vs r40's S4bO). R's census patch not
    used: this code's own counts measure tail Home runs and recoveries by origin in every arm.
    - K1 (K, KHT): crashed flows per run <= 3.0 at k1 and k2; original coordinators' <= 2.5; recoveries' <= 0.6;
      runs without a crash >= 10%.
    - K2 (K): tail-started recoveries (unplanned HOME flows that send BeginRecovery, Home run from the tail) <=
      0.9x S4bO (the user's expectation; a failure is a finding).
    - H1 (H, KHT): scheduled Home runs >= 50% of all Home runs; tail Home runs <= 0.6x S4bO; tail-started
      recoveries <= 0.6x S4bO; scheduled runs at X's coordinator <= 15% of scheduled; protocol-share tail runs > 0;
      total Home runs <= 1.5x S4bO.
    - T1 (T vs C): early releases of sequence-held messages (seq early anchor|waiter|callback) 0; segment firings
      at the drain <= 1.1x C; tail share reported.
    - Guards (every arm vs S4bO): every control run passes; runs/s >= -10%; decisions <= +10% (H, KHT +15%); Q6 per
      run >= -10%; both orders >= -5 points; rec Q NEITHER per run >= 0.9x (K, KHT: >= 0.7x, crashes cut 3x).
    - RarePanel: no rate among rec Q NEITHER, NEITHER at minimal overlap, WP not reported, C-stbl-c, RA F2, F5, F6,
      C-rec-8c below 0.85x S4bO with non-overlapping 95% intervals (K, KHT: below 0.7x; fewer crashes lower
      crash-driven rates by design, reported).
  - **Screen R42 results, Inventory + QuorumAudit** (`r42.py S4bO K H Hb T C KHT KHTb`, per run k1 | k2; Hb, KHTb =
    after `fc71022f`'s void fallback; H, KHT before it, where 10.6 genes per run were not taken because at 1 key
    nearly every Home holder coordinates a key-sharing transaction). Every control run passed in every arm.
    - **K1 passes:** crashed flows 7.42 | 7.41 -> 2.38 | 2.37 (COORD 6.36 -> 1.99, REC 1.06 -> 0.39), 16.9% of runs
      without a crash. Guards pass: decisions +5 | +3%, Q6 1.37 | 1.32 vs 1.36 | 1.34, both orders -1.3 | -0.7
      points, rec Q NEITHER 0.95 | 0.91x, runs/s unchanged. Planned recovery starts 0.97 -> 0.36 per run.
    - **K2 fails: tail-started recoveries do not fall** (8.24 | 9.34 -> 8.61 | 9.35, 1.05 | 1.00x), nor tail Home
      runs (16.3 | 17.4 -> 16.8 | 17.3). The tail's recoveries are driven by decisions that never reach home replicas
      (S4bO's fates lose 55% of late parts), not by crashes: with crashes cut 3x they stay.
    - **H1 (Hb):** scheduled Home runs 26.8 | 26.7 vs tail 11.2 | 11.8 (70%, pass); scheduled at X's coordinator
      13.7 | 15.6% (k1 pass, k2 fails narrowly; void fallbacks); protocol-share tail runs 0.006 per run (> 0, pass,
      but tiny: the tail rarely picks Home while others are present); **tail Home runs 0.69 | 0.68x and tail
      recoveries 0.69 | 0.66x (fail, mark 0.6x); total Home runs 38.0 vs 16.3 (2.3x, fail, mark 1.5x)**; recoveries
      from Home runs in all 12.5 vs 8.2 per run. Guards: decisions +8 | +4% (pass), **runs/s -13 | -12% (fail)**, Q6
      1.46 | 1.37 (+7 | +2%), both orders -2.2 | -1.9 points (pass), rec Q NEITHER 1.10 | 1.02x. Reading: scheduled
      Home runs add to the tail's rather than replace them (the tail still runs entries of transactions whose chains
      ended, mean 3.4 planned runs, and entries keep reappearing while a decision has not reached a home replica).
    - **T1 (T vs C):** sequence-held early releases 0 (pass, by construction; C 53.8 per run); tail share 0 (C
      19.0%); **drain firings 13.7 | 13.2 vs C 7.3 | 7.5 (1.87x, fail)**: with nothing pulled forward, more
      segments are still due when the work completes; they are delivered after it (the plan's late arrivals).
      Gains: decisions -9 | -10%, runs/s +5 | +7%, **both orders 56.6 | 57.9 vs 52.0 | 53.5 (+4.6 | +4.4 points)**;
      Q6 1.37 | 1.33 (pass); rec Q NEITHER 0.91 | 0.89x (k2 fails the 0.9x guard narrowly); tail recoveries 0.92x.
    - **KHTb (combined):** crashes 2.38; tail Home runs 12.9 | 13.0 (0.80 | 0.75x), scheduled 26.9; tail
      recoveries 6.47 | 6.94 (0.79 | 0.74x) plus 6.83 | 6.51 scheduled; decisions +14 | +8% (pass, +15%); **runs/s
      -16 | -13% (fail)**; Q6 1.48 | 1.41 (+8 | +5%); both orders 51.3 | 53.3 (-0.7 | -0.2); rec Q NEITHER 1.05 |
      0.98x.

- **2026-11-30 (19:55 task: R-tail.md P4, P1, P3; in progress, checkpoint R41).** Read R-tail.md in full. Bench
  `bench/A-p4/` (`eq.sh <tag>`: Inventory control 400 runs keys 1|2 for P and S4bO, full output minus run speed and
  log lines, compared with `eq-base-*`; `prof.sh`, `leaf.py` (async-profiler, per frame); `speed.sh` (matched
  before/after runs/s, classes copied to /tmp); `p3.sh`, `tot.py <file> <regex>...` (per-run totals); `gates.sh`
  (build, four Fingerprints, the eight tests incl. ParallelBenchHeldOutTest)).
  - **P4 (`845bac17`, pure refactor; four Fingerprints byte-identical, eq outputs byte-identical for P and S4bO at
    keys 1 and 2; eight tests pass; BurnTest -s 1 956/0/41/2/1).** Profile first (S4bO, keys 1): the director is
    ~45% of the main thread; the hot spots were `roundsOf` (the rounds index rebuilt every decision), `Roles.firstReached`
    and the other Roles predicates (every round scanned per call), `Levels.RoundKind.of` (string tests per message),
    the pending-set scans only ~1-2%. Built: `Held` (held messages in the order held, indexed by round, each with its
    first-held number so that a search over the index breaks exact ties as the scan did; rebuilt if a request key is
    remapped); the waiter rule, anchor releases and rule E's reservations search the rounds holding messages (isShort
    asked for exactly the rounds the scan asked it for, since genes/keys are cached lazily); `Rounds.latestOf` (each
    flow's latest round) and `Rounds.roundsOf(label, kind)` (incremental, rebuilt only when a flow's label is set:
    `labelEpoch`) used by the engine and Roles; `Round.roundKind` cached; SEQUENCE's live sequences in a TreeSet by
    (due, order added) for arrivals and the drain's earliest-due search (a LinkedHashSet keeps the order added for
    olderFirst); the in-flight identity set presized. Not built: the 'new messages only' delta for step 1 and the
    crash-time drop of a flow's held messages (the profile shows no gain worth the risk; the step-1 loop is two
    identity lookups per message). **Runs/s, matched (`speed.txt`, 2 reps, 1200 runs warm-up 300, alternating):**
    P k1 47.1 -> 59.1 (+25%), k2 38.7 -> 49.2 (+27%); S4bO k1 41.5 -> 55.2 (+33%), k2 34.6 -> 44.3 (+28%); SEQUENCE's
    deficit vs ROUND k1 -12% -> -7%, k2 -11% -> -10%. (Observation: in the profile window 25-50 s into a 3,000-run
    Inventory, C2 compilation is 53-60% of all CPU samples; JIT warm-up is a large share of short benchmarks.)
  - **P1 (`8ac69d24`): option `waiter=SHORT|CALLBACK`** (default SHORT). Under CALLBACK, after the short-waiter rule,
    the oldest held message whose reply a live coordination awaits (a registered callback in `choices.awaitingReplies`,
    its round's flow not crashed; via Held's wait-key index; ties as the scan) is released before the tail ('levels
    release callback by <kind> request|reply'; under SEQUENCE its sequence's next segment, 'early callback'). Kept
    the short rule first (a union, as R's experiment measured), since a round whose callback is gone but which is
    short would otherwise lose its waiter. Text `waiter callback`; glossary (releases); coverage item waiter-callback
    (defaults claim waiter=SHORT). Scenario, schedule, known-schedule identical; features a1722d8ea6728a0c.
  - **P3 (`850437d2`): option `seqClock=EVENTS|TAIL`** (default EVENTS). Measured first (counts `levels late end`,
    once as the work completes; S4bO k1, 600 runs): events opened at the end vs the horizon: <0.5 19%, 0.5-0.75 17%,
    0.75-1 24%, 1-1.25 22%, >=1.25 19% of runs, so **no fixed horizon fixes it** (the run's length varies too much);
    sequences still holding messages at the end 12.6 per run, their slots within the horizon 12.3, past it 0.4; past
    the events opened by 1-5 events 1.7, 6-20 3.2, 21-50 4.1, >50 3.6. So the fix is the clock, not the horizon:
    under TAIL the slots count the tail's decisions as well as round events, and segments so brought due with no
    event to open fire at the window's head ('at tail slot', step 4'). Rule C is kept (the tail acts first; a slot
    only comes due after tail decisions). Result (600 runs k1): segment firings at the drain 14.3 -> 7.2 per run,
    sequences holding messages at the end 12.6 -> 6.3, at tail slot 20.5 per run, runs/s 44.7 -> 47.6. Text
    `seqClock tail`; glossary (sequence); coverage item seq-clock-tail (late-sequence claims seqClock=EVENTS).
    Scenario, schedule, known-schedule identical; **features 249032c3c12bcee9** over 178x; eight tests pass.
  - R's census (098bace5) applied uncommitted (conflicts resolved: its callback experiment dropped, P1 replaces it),
    built to /tmp/A-census (classpath /tmp/cp-A-census.txt), the worktree reset to HEAD: not in track-A.
  - **Screen R41 (marks fixed before running; `bench/A-p4/screen.sh`).** Arms on S4bO: W = +waiter=CALLBACK, C =
    +seqClock=TAIL, WC = both. Inventory (census on) + QuorumAudit, control 1,500 runs warm-up 300, keys 1 and 2;
    RarePanel @control 1200 s per arm (W, C, WC) vs r40's S4bO (behaviour unchanged since: P4 byte-identical).
    - W1 (W, WC vs S4bO): tail-started BeginRecoveries (census 'unplanned HOME sent RECOVER') per run <= 0.95x; tail
      Home runs <= 0.95x; drain decisions <= 0.7x.
    - C1 (C, WC): segment firings at the drain per run <= 0.6x; sequences holding messages at the end <= 0.6x.
    - Guards vs S4bO: runs/s >= -10%, decisions <= +10%, Q6 per run >= -10%, both orders >= -5 points, every control
      run passes; tail share and R39's overtaken-then-delivered reported.
    - RarePanel: no rate among rec Q NEITHER, NEITHER at minimal overlap, WP not reported, C-stbl-c, RA F2, F5, F6
      below 0.85x S4bO's with non-overlapping 95% intervals.
  - **Screen R41 results, Inventory + QuorumAudit** (`r41.py S4bO W C WC`, per run k1 | k2; census on in Inventory;
    S4bO's QuorumAudit counts equal r39's, as P4 is byte-identical).
    - W1: tail-started BeginRecoveries W 7.88 | 8.77 vs 8.36 | 9.41 (**0.94 | 0.93x, pass**), WC 0.94 | 0.93x; tail Home
      runs W 12.6 | 13.5 vs 13.5 | 14.6 (**0.94 | 0.93x, pass**), WC 0.93 | 0.91x; decisions at the drain W 9.6 | 10.6
      vs 14.7 | 14.9 (**0.66 | 0.71x: k1 pass, k2 fails narrowly**), WC 0.34 | 0.40x (pass). Callback releases 25.5 |
      25.0 per run (R's experiment: 35, on S3).
    - C1: segment firings at the drain C 7.3 | 7.5 vs 14.7 | 14.4 (**0.49 | 0.52x, pass**), WC 0.36 | 0.41x;
      sequences holding messages at the end C 6.4 | 6.6 vs 13.0 | 12.6 (**0.49 | 0.52x, pass**), WC 0.37 | 0.43x;
      at-tail-slot firings C 9.5 | 10.1, WC 5.8 | 6.1. C alone also lowers tail BeginRecoveries (0.95 | 0.95x) and
      Home runs (0.94 | 0.94x).
    - Guards (all arms vs S4bO, all pass): runs/s W 55.6 | 46.4, C 55.7 | 46.2, WC 57.0 | 46.7 vs 49.7 | 42.4 (load
      varied; the RarePanel ran alongside), decisions -2 to -3%, Q6 1.36-1.37 | 1.34 (within 1%), both orders within
      0.15 points, every control run passed (no non-passed outcome in 16 x 1,500 runs). Tail share (releases /
      deferred, callback releases counted as releases) W 36.0 | 34.2%, WC 34.5 | 33.1% vs 19.0 | 18.5% (C 19.0 |
      18.5%): reported, by construction. R39's overtaken-then-delivered PreAccepts unchanged (2.72 | 3.00 vs 2.73 |
      3.02; R expected a fall), preempted coordinators unchanged (0.75 | 0.78).
  - **Screen R41 results, RarePanel** (`r41-panel.out`, @control 1200 s per arm, 1,017,499 runs each; vs r40's
    S4bO, 845,494 runs; `../A-part/r40/panelcmp.py`). Per run, S4bO | W | C | WC: rec Q NEITHER 1.03e-1 | 9.94e-2 |
    1.01e-1 | 9.92e-2; NEITHER at minimal overlap 2.28e-2 | 2.24e-2 | 2.23e-2 | 2.22e-2; Q3 situation 3.9e-5 | 3.8e-5 |
    3.7e-5 | 3.8e-5; WP not reported 1.17e-3 | 1.13e-3 | 1.16e-3 | 1.14e-3; C-stbl-c 1.04e-2 | 9.9e-3 | 1.02e-2 |
    9.9e-3; RA F2 3.14e-2 | 3.01e-2 | 3.15e-2 | 3.01e-2, F5 8.8e-3 | 8.1e-3 | 8.6e-3 | 8.1e-3, F6 6.0e-3 | 5.6e-3 |
    5.9e-3 | 5.5e-3, F7 1.76e-3 | 1.67e-3 | 1.72e-3 | 1.66e-3, F8 runs 8 | 10 | 10 | 10; C-rec-8c 3.4e-3 | 2.5e-3 |
    3.2e-3 | 2.5e-3; C-rec-9 2.2e-3 in all. **Mark passes for all arms** (lowest listed ratio: W's F5 and F6 at 0.92x,
    below S4bO beyond noise but above 0.85x). C stays within 0.97-1.0x of S4bO everywhere except C-rec-8c 0.92x. **Not
    in the mark list: W and WC lower C-rec-8c (a recovery-wait case of the explainer) to 0.74x**; W costs 4-8% on the
    RA chain and C-stbl-c.
  - **Reading.** P4 is the substantive gain: +25-33% runs/s at identical behaviour. P3 (seqClock=TAIL) does what R
    proposed for SEQUENCE's drain (drained segments halved, the tail's recoveries -5% as a side effect) at no cost on
    the guards or the panel. P1 (waiter=CALLBACK) reproduces R's experiment (tail recoveries and Home runs -6..-7%,
    25 callback releases per run) but its earlier delivery of awaited messages costs some of the rare situations
    (C-rec-8c 0.74x, RA F5/F6 0.92x): fidelity against variety. R39's overtaking is not changed by either.
  - **Checkpoint R41 (2026-11-30 22:10).** Commits `845bac17` (P4), `8ac69d24` (P1), `850437d2` (P3) and notes.
    Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d identical; **features
    249032c3c12bcee9** (two new coverage items); the eight tests pass (XML 20:49, at `850437d2`); BurnTest -s 1 956/0/41/2/1 (at `845bac17`; no main-code change since).
    **Merge request:** track-A at this commit (test-side; P4 byte-identical and faster for every bench; P1, P3 off).
    **Request R41 (optional, detection power of P3):** from a clean worktree of this commit, arm S4bOC =
    S4bO's params + `,seqClock=TAIL`, R35's protocol as R39 (controls @control directed+guided 2 x 120 s loop-seed 51
    keys 1 and 2 -liveness-detects true, gate clean; quick 4 x 120 s seed 51; hard 8 x 600 s loop-seed 81; @unseen 4 x
    600 s seed 81; @heldout2 2 x 600 s seed 81); about 25 CPU-hours now (P4's speed-up); `bench/A41-S4bOC-<part>`;
    compare with A39-S4bO (S4bOC vs S4bO isolates the clock). Hard first if only part fits. W (waiter=CALLBACK) I
    would not measure for detection unless the user wants the waiter's fidelity regardless of C-rec-8c. Not defaults.
    For the user: P2 (Home runs as scheduled genes) and P5 (rule C) wait for you, as the coordinator said; R39's
    overtaking (2.7 per run) is untouched by P1/P3. Next: A39/A41 results; P2/P5 after the user's decision.

- **2026-11-30 (18:30 task: the fast-decision gap, 0.83-0.85x; RarePanel in the screens; checkpoint R40).** R39
  merged (11d2cdfb); track-A fast-forwarded (RarePanel 762d186d).
  - **Measurement (`468fb268` + this commit, counts only; all four Fingerprints identical; eight tests pass, XML
    19:29):** QuorumAudit `part coord fast path ...`, per original coordinator with a next round and per shard: under
    the default IF_ANY_DELAYED_OR_REJECTED (once a slow quorum is heard, any elector's slow vote, rejection, failure,
    timeout or slow mark abandons the fast path) the first such event; fast votes heard vs fq; whether the votes cast
    reach fq (achievable), fall short only by electors that never replied (short by delivery), or by slow votes cast;
    the delivery category of the first slow voter's request; the state of unheard electors at the next round.
    `bench/A-part/r40/` (`measure.sh`, QuorumAudit control 1,500 runs warm-up 300; S4bOF = S4bO with P's fates
    0.7/0.15/0.15, to split fates from held late parts; `P-qa2-k1`, `S4bO-qa2-k1`: the unheard-state count).
  - **Results (per run, k1 | k2).** Fast decisions P 0.220 | 0.257, S4b 0.155 | 0.179, S4bO 0.186 | 0.212 (0.85 |
    0.82x), **S4bOF 0.200 | 0.220 (0.91 | 0.86x): P's fates close 40% of the gap at k1, 25% at k2**. Medium Accepts
    rise (S4bO 0.234 | 0.249 vs 0.215 | 0.228, +9%); slow Accepts S4bO 5.82 | 5.87 vs 5.87 | 5.90. Per shard:
    - short by votes (slow votes cast leave fewer than fq fast votes even if all had voted): P 5.21 | 7.71, S4bO
      5.02 | 7.46: the votes are not the cause; the pool where the fast path was possible by votes is larger under
      SEQUENCE (P 1.10, S4bO 1.22, S4bOF 1.16 per run at k1), but converts less: taken P 0.226 (21%), S4bO 0.191
      (16%), S4bOF 0.207 (18%).
    - The extra losses are 'short by delivery' (P 0.583 | 0.888, S4bO 0.781 | 1.171, S4bOF 0.691 | 1.033), led by **a
      slow vote with a quorum heard while fast-voting electors were not yet heard** (P 0.213 | 0.310, S4bO 0.388 |
      0.574, S4bOF 0.344 | 0.519); the first slow voter's request came with the cut in 85-90% in both models.
    - The unheard electors at the next round (k1, 1,500 runs, counts): with two or more requests **held undelivered**
      and none lost, P 248, S4bO 575 (2.3x); with an elector already lost by its fate and none held, P 412, S4bO 299.
      So under ROUND the fast path is mostly cut short by a fate (FAIL/DROP at the event), under SEQUENCE by electors
      whose requests are still held in the late part when a cut member's slow vote completes a quorum.
  - **Reading.** The gap is the protocol's response to the delivery model, not a director mechanism: the coordinator
    correctly abandons the fast path on the first slow vote once it holds a slow quorum (IF_ANY_DELAYED_OR_REJECTED),
    and SEQUENCE's held late parts (the narrow-kept gain, 1.4-1.5x) bring the remaining electors' fast votes later
    than ROUND's catch-up blocks did; S4b's lower rest fates (DELIVER 0.45) add the rest (0.91 -> 0.85x at k1). Nothing
    stalls (no next round is at P's level since R39), and the medium path is taken more, not less. I propose no fix.
    If the user wants P's fast-decision rate, the levers are general and trade against narrow-kept: P's fates
    (0.7/0.15/0.15; S4bOF, which fails Q6 as S3 did, Q6 -28% in R36) or a PreAccept intermediate segment at the
    FAST level drawn earlier (Meta's skewed slot law, (d) in Design "Late messages"; not built).
  - **RarePanel (`r40/panel.sh`, BC's tool, @control 1200 s, 845k runs; P and S4b from `bench/BC-panel2`, the same
    seed and configurations, behaviour unchanged since; `r40/panelcmp.py`).** Per run, P | S4b | S4bO: rec Q NEITHER
    4.91e-2 | 1.02e-1 | 1.03e-1; NEITHER at minimal overlap with X's decision quorum 9.9e-3 | 2.19e-2 | 2.28e-2; Q3
    situation 2.1e-5 | 3.9e-5 | 3.9e-5; WP not reported 1.27e-3 | 1.09e-3 | 1.17e-3; C-stbl-c 1.11e-2 | 9.6e-3 |
    1.04e-2 (boundary 2.7e-3 | 2.8e-3 | 3.1e-3); RA F2 3.07e-2 | 2.92e-2 | 3.14e-2, F5 9.7e-3 | 8.2e-3 | 8.8e-3, F6
    6.6e-3 | 5.5e-3 | 6.0e-3, F7 1.35e-3 | 1.64e-3 | 1.76e-3, F8 runs 1 | 6 | 8; C-rec-8c 3.3e-3 | 3.1e-3 | 3.4e-3;
    C-rec-9 2.5e-3 | 2.3e-3 | 2.2e-3; C-rr-4a 12 | 7 | 6 events. So older-first keeps S4b's rare-situation gains
    (NEITHER 2.1x P, F7 1.3x, F8) and recovers most of what S4b lost against P (F2, F5, F6, WP, C-stbl-c: +7-9% over
    S4b, 0.91-1.02x P). C-rr-4a stays low (the coordinator suggested a -keys 2 panel for it).
  - (Process: I rebuilt the test classes while the panel ran; only QuorumParticipation changed, measurement only,
    which RarePanel does not call for its counts. And `pgrep -f measure.sh` matched zombie shells, so I now wait on a
    done file.)
  - **Checkpoint R40 (2026-11-30 19:35).** Commits `468fb268` and this one (measurement counts; notes); Fingerprints
    identical (features 420248c767cc26ac); the eight tests pass. **Merge request:** track-A at this commit (test-side,
    measurement only). No new benchmark request: queue 49 (S4bO) answers the detection question. For the user: the
    fast-decision gap is the protocol's response to held late parts plus S4b's fates; no fix proposed; the levers above
    if wanted. Next: A36/A38/A39 results when they land; a -keys 2 RarePanel if the coordinator wants C-rr-4a.

- **2026-11-30 (15:10 task: SEQUENCE's extra coordinations with no next round, by outcome; cause; fix as an option;
  checkpoint R39).** R38 merged (52173889).
  - **Measurement (`50e6eb19`, counts only; Scenario, schedule, known-schedule, features Fingerprints identical):**
    QuorumAudit `part coord end: <outcome>` for each original coordinator with no round after its PreAccept: the
    first of its reply to the client (HeartBeat = its coordination failed: preempted if a PreAcceptNack was heard,
    else timed out, failed requests, other; Invalidated; Applied/Lost) and its crash, else the run's end (crash and
    run end with the PreAccept's state then: all heard, a slow quorum heard with replies outstanding, short; and
    superseded / a recovery begun); `part coord preempted` (state at the Nack; the nacker's PreAccept; the
    preempting round), `part coord race` (slow quorum vs the first recovery round of X), `part coord PA overtaken`
    (a replica where a later request of another flow's recovery of X was delivered before X's PreAccept). Rounds
    records non-Ok reply classes and a submission's first client reply. (QuorumAudit counts are not features: no
    glossary entry needed.) `bench/A-part/r39/` (`measure.sh`, `sum.py <regex> <arms>`; control 1,500 runs, keys 1|2).
  - **Result (per run, k1 | k2; P = ROUND+LOW, S3 = SEQUENCE+LOW+restSupersededDrop 0.6, S4b = the R38 arm).** No
    next round P 1.150 | 1.131, S3 1.547 | 1.573, S4b 1.517 | 1.523. By outcome, P -> S3: **preempted (a
    PreAcceptNack heard) 0.763 -> 1.173 | 0.763 -> 1.195 (+0.41 | +0.43: all of the excess)**; invalidated 0.26 ->
    0.26; replied Applied 0.03 -> 0.05; Lost 0.06 -> 0.05; crashed before any outcome 0.04 -> 0.03 (so the crash is
    not the cause: R37's 'crashed after a slow quorum' coordinators were preempted first, then crashed); timed out,
    failed requests, run ended still waiting, superseded while waiting: about 0 in all arms. Of the preempted, at
    the Nack **short of a slow quorum** 0.71 -> 1.11 (a slow quorum heard, awaiting the fast path, 0.05 -> 0.07).
    The race (recovery of X begun before/after the slow quorum) is the same in both models (a recovery begins
    before the quorum at 4.57 vs 4.62 per run); what differs is **overtaking**: replicas where a later recovery
    request of X was delivered before X's PreAccept, the PreAccept delivered later, 2.20 | 2.33 -> 4.54 | 4.93
    (2.1x; S4b 4.11 | 4.40). The nacking replica's PreAccept was in flight over 100 calls in 40% (ROUND 27%).
    **Cause:** under SEQUENCE a round's late part arrives at its segments' slots (uniform over the remaining run)
    or by a liveness rule, with no regard to its recipients' later deliveries; under ROUND, composition (P-first:
    a later round's cut members get an earlier round's pending requests first) and catch-up deliver X's pending
    PreAccept before a recovery's Begin reaches the same replica (the quorum-completing request is P-first or
    catch-up in 576 of 1,362 coordinator quorums in 200 runs, under SEQUENCE early waiter/anchor 540). So the late
    PreAccept is overtaken at its recipients by its own transaction's recovery, sent many events later, the replica
    promises the recovery's ballot first and Nacks the PreAccept. The protocol responds correctly (a Nack defers to
    the recovery); the frequency is SEQUENCE's mechanism: a request sent before a recovery's timeout overtaken by
    the recovery's own requests at the same replica twice as often as under ROUND (and in a real system, rarely).
  - **Fix (option, off; `seqOlderFirst`):** under SEQUENCE, when a round of another flow of the same transaction
    opens its event, each held request of an earlier round of that transaction to a member of its cut, of fate
    DELIVER and whose round is still its flow's latest, is delivered before the event's deliveries at a keyed chance
    per (earlier round, recipient) (counts `levels seq older first <kind>: delivered|kept`; text `seqOlderFirst`).
    Fates are unchanged (DROP/FAIL rests are still lost at their slots), a segment met already is a counted no-op.
  - **Screen R39 (marks fixed before running; `bench/A-part/r39/measure2.sh`, Inventory + QuorumAudit, control
    1,500 runs warm-up 300, keys 1 and 2; P's and S3's, S4b's Inventory from r38, their QuorumAudit from r39).**
    Arms: S3O = S3 + seqOlderFirst=0.75; S4bO = S4b + seqOlderFirst=0.75; S3O1 = S3 + seqOlderFirst=1 (dose,
    descriptive).
    - O1 (S3O, S4bO): preempted coordinators per run <= 1.15x P's; no next round <= 1.10x P's (R1).
    - O2: PreAccepts overtaken at a replica, then delivered, per run <= 1.3x P's.
    - O3: fast decisions per run >= 0.85x P's (R1); narrow PreAccepts kept after 4 events >= 1.25x P's (R2:
      SEQUENCE's gain kept).
    - Guards vs P: runs/s >= -15%, decisions <= +15%, Q6 >= -10%, both orders >= -5 points; tail reported; S4bO's
      NEITHER marks (N1, N2) reported against S4b.
  - **Screen R39 results** (k1 | k2, per run vs P; `r39/sum.py`, `../sum.py`).
    - O1 **pass**: preempted S3O 0.772 | 0.795 (1.01 | 1.04x), S4bO 0.746 | 0.773 (0.98 | 1.01x); no next round S3O
      1.129 | 1.155 (0.98 | 1.02x), S4bO 1.115 | 1.157 (0.97 | 1.02x) (S3 1.55 | 1.57, S4b 1.52 | 1.52). The excess
      is gone.
    - O2: overtaken then delivered S4bO 2.73 | 3.02 (1.24 | 1.30x: **pass**, k2 at the mark); S3O 3.01 | 3.30 (1.37
      | 1.42x: **fail**); S3O1 (chance 1) 2.64 | 2.92 (1.20 | 1.26x). The residue: held requests the opening cut does
      not reach, or of superseded rounds.
    - O3: narrow PreAccepts kept after 4 events S4bO 87.5 | 87.9% (1.43 | 1.53x, **pass**; S4b 92.9 | 93.1), S3O 85.8
      | 85.9% (pass); fast decisions **fail narrowly**: S4bO 0.186 | 0.212 (0.85 | 0.83x; S4b 0.70 | 0.70x), S3O 0.87 |
      0.85x, S3O1 0.93 | 0.88x. The rest of the gap is not stalls (no next round is at P's): slow decisions rise
      instead (Accept SLOW S3O 6.13 vs P 5.87), i.e. coordinators that hear fewer electors' fast votes in time (late
      parts held, S4b's fates 0.45/0.3/0.25) take the slow path: the protocol's response to the delivery model.
    - Guards (S4bO vs P): runs/s in the screen -21 | -19% vs r38's P (machine load 5-6 now vs about 4.8 then);
      matched back-to-back (600 runs, warm-up 200): P 28.5 | 25.0, S4bO 25.6 | 24.0 (-10 | -4%, pass); S4bO vs S4b
      matched -3 | -1% (the option's cost). Decisions -2.9 | -2.2% (pass); Q6 1.363 | 1.343 (+3 | +9%, pass); both
      orders 52.0 | 53.5% (+4.0 | +5.3 points, pass); tail 19.0 | 18.5% (+5.8 | +4.6 points; S4b +7.4 | +6.2).
      Every control run passed (no outcome other than passed in the 12 x 1,500 runs of r39).
    - S4bO's NEITHER (vs S4b): N1 per-pair share 14.6 | 14.1% (P 11.2 | 11.1% as summed here: 1.31 | 1.27x; S4b 1.26 |
      1.22x); **N2 (NEITHER at minimal overlap with X's heard Accept quorum) 1.289 | 1.825 per run, 1.32 | 1.28x P**
      (S4b 1.19 | 1.16x): fewer preempted coordinators means more Accept quorums for recoveries to overlap.
  - **Reading.** The extra coordinations ending without a next round under SEQUENCE were preemptions: a recovery's
    Begin overtaking X's held PreAccept at a replica (2.1x ROUND's rate), which then Nacks. A mechanism of SEQUENCE
    (late parts blind to their recipients' later deliveries), not of more realistic delivery. `seqOlderFirst=0.75`
    removes it (stalls at P's level) and keeps SEQUENCE's gains (narrow PreAccepts kept 1.4-1.5x, both orders +4-5
    points, Q6 restored); N2 improves to about 1.3x. Fast decisions stay 0.83-0.85x P: slow path, not stalls.
  - **Checkpoint R39 (2026-11-30 16:55).** Commits `50e6eb19` (measurement counts only), `9daa17ea` (option
    `seqOlderFirst`, off; glossary; coverage item seq-older-first) and these notes. Scenario 3b97ed3b913d544d,
    schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d identical; **features 420248c767cc26ac over 1700**
    (the new coverage item); the eight tests pass (cleanTest, XML 16:52); BurnTest -s 1 956/0/41/2/1. **Merge
    request:** track-A at this commit (test-side). **Request R39 (the revised arm with older-first, against A35-P
    and A38-S4b):** from a clean worktree of this commit, arm S4bO =
    `-schedule-params late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25,restSupersededDrop=0.6,neitherHeadChances=0.2/0.5,neitherQuorum=true,seqHeadRank=true,placeAwayFromCoords=true,homeCoordChance=0.25,seqOlderFirst=0.75`;
    R35's protocol (controls @control directed+guided 2 x 120 s loop-seed 51 keys 1 and 2 -liveness-detects true,
    gate clean; quick 4 x 120 s seed 51; hard 8 x 600 s loop-seed 81; @unseen 4 x 600 s seed 81; @heldout2 2 x 600 s
    seed 81); about 30 CPU-hours; `bench/A39-S4bO-<part>`; hard first if only part fits. S4bO vs S4b isolates
    older-first. If S4bO's detections are at least A35-P's, I propose it (with seqOlderFirst=0.75) as generation 6's
    SEQUENCE. Not a default yet.
    Next: A36/A38 results when they land; the fast-decision gap (electors' votes heard before the slow path, by
    fates vs held late parts), if the user wants it closed.


- **2026-11-30 (14:30 task: dead-crash timing, a non-coordinator recoverer, progress-log placement; in progress).**
  R37 merged (80061124). Built (`dc918d82`, options off, Fingerprints identical but features 927feb1e4f9c0c1b over
  1658; eight tests pass): `deadCrashAt` IMMEDIATE|QUIESCENT (the dead-crash rule only once the director and its
  tail have nothing else to do; at decide time ready local work is already drained, so 'after local work' means
  after the clock-driven work, i.e. quiescence); `placeAwayFromCoords` (placement roles other than X_COORD and
  Y_COORD, and the void fallback, avoid every key-sharing coordinator); `homeCoordChance` (**proposal for (3)**: the
  tail's Home progress-log pick is at a key-sharing coordinator's node only at this keyed chance when another node's
  Home entry exists; the progress log still runs as often, only where differs, and coordinators still run it at the
  chance or when theirs is the only entry).
  - **Screen R38 (marks fixed before running; `bench/A-part/r38/`, as R36's measure.sh).** Arms: P; PD = P +
    deadCrashAt=QUIESCENT; S3D = S3 + deadCrashAt=QUIESCENT (vs r37/S3); PA = P + placeAwayFromCoords=true,
    homeCoordChance=0.25,neitherHeadChances=0.2/0.5,neitherQuorum=true; S4 = S3N2 + deadCrashAt=QUIESCENT,
    placeAwayFromCoords=true,homeCoordChance=0.25 (the revised arm).
    - D1: dead crashes after PRE_ACCEPT with nothing awaited -50% (PD vs P, S3D vs S3); S3D's coordinators with no
      next round <= 1.10x P's.
    - D2 (PD, S3D): crashed flows per run >= 0.9x; runs/s >= -10%; every control run passes.
    - N1 (PA, S4): recovery quorums per pair holding neither coordinator >= 1.5x P's share; N2 (NEITHER at minimal
      overlap with X's heard Accept quorum, per run) >= 1.3x.
    - H (PA): Home runs per run >= 0.8x P's; their share at coordinators falls (descriptive).
    - S4 guards vs P: runs/s >= -15%, decisions <= +15%, Q6 >= -10%, both orders >= -5 points; tail reported.
  - **Screen R38 results** (keys 1 | 2; runs/s noisy: queue 47 and U share the machine).
    - D1 **fail, and my diagnosis of R37 (2) was wrong.** Under QUIESCENT the dead crashes after PRE_ACCEPT with
      nothing awaited are unchanged (P 0.415, PD 0.415; S3 0.637, S3D 0.637 per run): the coordinator is not between
      a reply and its next send; its coordination has ended (nothing awaited, nothing in flight, at quiescence too),
      so the crash fires after a coordination that sent no next round, and the rule is not premature. Delaying it
      makes things worse: no next round PD 1.39 | 1.37 vs P 1.15 | 1.13, S3D 1.78 | 1.80 vs S3 1.55 | 1.57 (later
      crashes leave more time for recoveries to preempt). D2: crashed flows 7.41 per run in all arms (pass). So
      `deadCrashAt` stays off (legacy), and SEQUENCE's +0.22 coordinations ending without a next round remain to be
      explained (next: by the coordination's outcome, e.g. preempted, invalidated, timed out).
    - N1 **fail, narrowly**: NEITHER share PA 14.7 | 16.5% (1.36 | 1.49x P's 10.8 | 11.1%), S4 13.7 | 13.9% (1.27 |
      1.25x). N2 **fail**: PA 1.17 | 1.23x, S4 1.25 | 1.19x. Where it goes now (PA, k1, per run): recoverer a
      coordinator 9.79 -> 5.72, but too few non-coordinator replicas 2.85 -> 6.08 (the recoveries moved away from
      coordinators land in shards where no such quorum exists: three or more of the five replicas coordinate), and
      the head acts on what is left (NEITHER 0.58, was 0.27). **The binding constraint is topology.**
    - H pass (S4): Home runs 16.0 per run vs P 16.1; at a key-sharing coordinator 7.3 (45%) vs 11.8 (73%); PA
      alike.
    - S4 guards vs P: runs/s -5 | -9% (pass), decisions -3.8 | -3.9% (pass), Q6 +0.3 | +2.4% (pass), both orders
      +4.3 | +5.6 points (pass), tail +7.3 | +5.8 points (reported); no next round 1.81 | 1.83 (QUIESCENT's harm).
  - **Screen R38b (marks as R38's N1/N2 and S4's guards, fixed before running).** PAT = PA +
    coordinatorRoleWeights=0.3/0.4/0.3 (fewer replica coordinators: topology); S4b = S4 without deadCrashAt.
  - **Screen R38b results** (k1 | k2 vs P). PAT: N1 **fail narrowly** (per-pair NEITHER share 15.9 | 15.7%, 1.47 |
    1.41x; fewer pairs qualify, as fewer coordinators are replicas), N2 **fail** (0.77 | 1.01x); but quorums holding
    no key-sharing coordinator at all (the engine's count) 2.03 per run vs 0.27 (7.5x); guards: Q6 +18 | +13%,
    runs/s +15 | +6%, decisions -10 | -9%, **both orders 41.1 | 44.4% vs 48.0 | 48.2 (-7.0 | -3.8 points: fails
    k1)**. A topology change of the scenario, not a director composition: for the user, not adopted here. S4b (the
    revised arm): N1 **fail** (14.1 | 14.0%, 1.30 | 1.26x), N2 **fail** (1.19 | 1.16x), R1 **fail** (no next round
    1.52 | 1.52 vs 1.15 | 1.13; fast decisions 0.71 | 0.70x); guards pass: runs/s -6 | -8%, decisions -4.4 | -4.4%,
    Q6 +2.1 | +6.5%, both orders +4.5 | +5.6 points; tail +7.4 | +6.2 points (reported).
  - **Checkpoint R38 (2026-11-30 15:15).** Commits `dc918d82` (options deadCrashAt, placeAwayFromCoords,
    homeCoordChance; glossary; coverage items; features 927feb1e4f9c0c1b over 1658; Scenario, schedule,
    known-schedule identical; eight tests pass) and notes. **Merge request:** track-A at this commit (test-side).
    **Request R38 (the revised arm against A35-P):** from a clean worktree of this commit, arm S4b =
    `-schedule-params late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25,restSupersededDrop=0.6,neitherHeadChances=0.2/0.5,neitherQuorum=true,seqHeadRank=true,placeAwayFromCoords=true,homeCoordChance=0.25`;
    R35's protocol (controls @control directed+guided 2 x 120 s loop-seed 51 keys 1 and 2 -liveness-detects true,
    gate clean; quick 4 x 120 s seed 51; hard 8 x 600 s loop-seed 81; @unseen 4 x 600 s seed 81; @heldout2 2 x 600 s
    seed 81); about 30 CPU-hours; `bench/A38-S4b-<part>`; hard first if only part fits. Compare with A35-P and
    A36-S3N2: S4b = S3N2 + placeAway + homeCoord, so S4b vs S3N2 isolates the recoverer placement. Its screen: the
    guards and Q6 pass; the NEITHER marks fail at 1.3x (topology-bound), coordinators' stalls +33% unexplained.
    Not a default. For the user: (a) the 'most interesting' quorums are bounded by topology (half of recovery
    quorums are in shards where three or more replicas coordinate a key-sharing transaction); raising non-replica
    coordinators (PAT) gives 7.5x such quorums but changes the scenario's mix (both-orders -7 points); (b) the
    progress-log proposal (`homeCoordChance`) keeps Home runs at 16 per run and moves them off coordinators (73% ->
    45%).
    Next: SEQUENCE's coordinations ending without a next round, by outcome (preempted, invalidated, timed out);
    A36/A38 results.

- **2026-11-30 (14:05 task: fix the merge blockers; then R36 next items (1) where NEITHER quorums are lost, (2)
  coordinator stalls by reason; in progress).** The coordinator runs R36 (S3N2 vs A35-P, `bench/A36-S3N2-*`, queue
  47) at c43e2174.
  - **Merge blockers fixed (`ee4dd974`, no behaviour change):** glossary entries for the four R36 options
    (rank-heads: neitherHeadChances, neitherQuorum; sequence: restSupersededDrop, seqHeadRank) and the measurement
    match `levels scan `; FeatureCoverage items rest-superseded, seq-head-rank, neither-heads, neither-quorum
    (seqHeadRank=false claimed on late-sequence, neitherQuorum=false on neither-heads). Scenario 3b97ed3b913d544d,
    schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d identical; **features c9f7c569d56c70c1 over 1312**;
    the eight tests pass (cleanTest, XML times checked). Rule noted: a new option or count category needs its
    glossary entry and coverage claim in the same commit, and the eight tests after each change.
  - **(1) Where NEITHER quorums are lost** (`8589a25e`: engine counts `levels part recovery Q`, per recovery BEGIN
    round and shard when its flow sends its next round; 'coordinator' = X's or any key-sharing transaction's;
    `bench/A-part/r37/`, Inventory control 1,500 runs). P, keys 1 (per run, of 13.9): **recoverer a coordinator 9.79
    (70%)**, too few non-coordinator replicas in the shard 2.85 (20%), a coordinator in the cut 0.77 (at quorum
    0.58, above 0.12, below 0.07), a coordinator's reply from outside the cut 0.17, NEITHER 0.27 (2%). Keys 2 alike
    (15.5 / 4.7 / 1.5 / 0.27 / 0.49 of 22.4). With the head (PN2), the headed rounds end NEITHER 0.34 of 0.42
    eligible (81%; outside the cut 0.05, in the cut 0.03); S3N2 alike (0.38 of 0.43). **So the cut head works where
    it can act; 90% of recovery quorums are decided before the cut: by who recovers (planned placements 5.6 per run:
    Y_COORD 1.9, BOTH 1.7, X_ONLY 0.9, Y_ONLY 0.9, X_COORD 0.13, NEITHER 0.04; unplanned HOME recoveries by progress
    logs, 13 per run, at nodes the protocol picks) and by topology (three or more coordinators among a shard's
    replicas).** The levers for the user's 'most interesting' case are placement (a recoverer that coordinates
    nothing key-sharing) and topology (non-replica coordinators), not cut composition.
  - **(2) Coordinator stalls by reason** (`8589a25e`: QuorumAudit `part coord stall`; per run k1 | k2, P -> S3):
    crashed after hearing a slow quorum 0.49 -> 0.77 | 0.48 -> 0.79 (**+0.28: most of the +0.40**), a recovery of X
    begun with X undecided and a slow quorum heard 0.21 -> 0.34 | 0.23 -> 0.36 (+0.13), the rest unchanged (short
    of a quorum, decided by another flow). The crashes: **dead crashes** (a crash gene at a slot the flow never
    reaches fires once nothing of the flow is in flight) after PRE_ACCEPT rose 0.85 -> 1.09 per run (slot 1 0.29 ->
    0.36, slot 2 0.28 -> 0.36, slot 3 0.28 -> 0.36); split (uncommitted count `levels crash dead after <kind>:
    awaiting|nothing awaited`, 1,000 runs k1): with nothing awaited 0.42 -> 0.64 (+0.22), awaiting replies 0.44 ->
    0.45. **Diagnosis:** the coordinator has heard every reply it awaits and has nothing in flight, but has not yet
    sent its Accept (its next step is local work, not a message), and the dead-crash rule fires in that window.
    Under ROUND the coordinator usually completes its quorum while other requests of its round are still in flight,
    which holds the rule back; under SEQUENCE the reply completing the quorum is more often the flow's last
    message in flight. It is the director's doing (a premature rule), in both models, more under SEQUENCE. Fix to
    propose (next): a dead crash fires only once the flow's node has no ready local work either (or at the tail's
    quiescence), as an option with the legacy timing kept; screen R1 again (no next round, fast decisions) and the
    activations per run. The +0.13 'recovery begun while X undecided' is likely the same window (anchors reached
    while the coordinator is between replies and its next send), unmeasured.
  - **Checkpoint R37 (2026-11-30 14:25).** Merge request: track-A at `d2913d27` (test-side only; Scenario
    3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d identical; features
    c9f7c569d56c70c1 over 1312, the four R36 option items; the eight tests pass; measurement counts only since
    c43e2174, so R36's run at c43e2174 measures the same streams). No new measurement request. Next, in order: (a)
    dead-crash timing option (fire once the node has no ready local work, or at quiescence; legacy kept), screen
    R1 and activations, SEQUENCE and ROUND; (b) a placement role for a recoverer coordinating nothing key-sharing,
    with NEITHER heads, screen N1/N2 (mark 1.5x); (c) R36's results (A36-S3N2) when they land; then the revised
    arm's request.

- **2026-11-30 (task: the user's decisions on R35: LOW the default, some version of SEQUENCE to adopt; nail both
  down before generation 6; in progress).** Reference arm A35-P. Steps: (1) why SEQUENCE is slow, (2) is it
  qualitatively different (participation), (3) cut distribution, (4) revised arm + request.
  - **(1) Profile** (`bench/A-seqprof/`: `prof.sh`, async-profiler cpu 20 s on Inventory control keys 1, 4,000 runs;
    `diff.py` per-run ms by frame). Before: ROUND 55.8 r/s (17.9 ms/run), SEQUENCE (seq2 params) 44.0 (22.7 ms/run):
    +4.8 ms/run, of which the director's `decide` +3.2, the harness/protocol the rest. The cause: **SEQUENCE holds
    2.06x the in-flight messages and 3.9x the pending ones per decision** (`levels scan` counts, 600 runs: in flight
    24.8 vs 51.1, pending 11.5 vs 44.9; decide calls per run +12%, decisions +6.5%), and the director scans every
    in-flight message several times per decision. The largest avoidable item: `Rounds.roundOf` (new RequestKey,
    boxed `Objects.hash`, `isReply`) per message per scan, +1.2-1.4 ms/run; `roundsOf` (all rounds scanned per anchor
    check, 9% of ROUND's time); a `List.contains` in `gapAtEvent`. **Fixed (`db9f426b`, Fingerprints identical,
    seq2 counts identical):** SEQUENCE 44.0 -> 49.7 r/s (+13%), ROUND 55.8 -> 57.1 (+2%); gap 19% -> 13%. The rest is
    O(in-flight) per decision in the harness (`collect`) and the director's own scans (the identity set, step 1's
    registration loop, prelude's classification), cheap per message now; not removable without making the scans
    incremental (left: diminishing).
  - **Activations per run** (A35 hard, SP/P): 0.93-0.97 for most faults, 1.06 privileged-coord-wp, but
    FAST_QUORUM_MEDIUM_PATH 0.79/0.81 and PRIVILEGED_FAST_QUORUM_MEDIUM 0.89; A35's SP runs/s are -30% vs P (more
    than Inventory's -19%). Diagnosis in (2).
  - **(2) Participation** (`12d6f5e9`: `QuorumParticipation`, QuorumAudit 'part' counts; `bench/A-part/`: `qa.sh`,
    `part.py <regex> <arms>`; control 1,500 runs, keys 1 | 2; arms g5 (defaults), P (placeCoord=LOW), SP (seq2)).
    Per pair of conflicting transactions (X, Y) and shard, both coordinators replicas:
    - Recovery quorums holding NEITHER coordinator: g5 10.0% | 9.6%, P 10.8% | 10.4%, SP 10.7% | 10.4% of recovery
      quorums (both 33 | 33%, X's only 34 | 32%, Y's only 24 | 24%, in g5). LOW adds about 0.8 points; SEQUENCE nothing
      beyond LOW (+4% more recoveries per run). Of NEITHER's: begun before X's decision was sent 47% (P 50%, SP 53%);
      after, Q straddling the decision 0.55 | 0.64 per run (g5), 0.61 | 0.69 (P), 0.73 | 0.86 (SP: +19 | +25% vs P,
      the one conjunction SEQUENCE clearly raises); at minimal overlap (excess 0) with X's heard Accept quorum 0.87 |
      1.35 per run in all arms.
    - X's heard decision quorum vs Y's heard PreAccept quorum: SP has fewer minimal Accept overlaps (common 1 minimal
      1.86 vs 2.07 per run k1, -10%; common 0 -26%), more fast decisions' overlaps (common 3+ +20%); a single common
      voter that is Y's coordinator, X first at none: 0.59 vs 0.80 (-27%); neither coordinator +10%.
    - **Coordinator paths (why fewer activations):** SP vs P per run, k1 | k2: fast decisions 0.152 vs 0.220 | 0.179
      vs 0.257 (-31%), medium 0.208 vs 0.215 | 0.211 vs 0.228, slow 5.53 vs 5.87 | 5.60 vs 5.89 (-6%), **no next round
      1.44 vs 1.15 | 1.47 vs 1.13 (+25-30%)**: more coordinators never decide. Cause, as far as measured: under
      SEQUENCE the rest's DROP/FAIL (0.3 + 0.25 in seq2) hits rounds still waiting for it (the waiter brings the rest
      forward whatever its fate, and a dropped rest times out), where ROUND's losses fell a third on superseded
      remainders (rule B: the flow had moved on). seq2 matched the loss in amount, not in where it falls. Fewer
      coordinator decisions means fewer evaluations of the PreAccept outcome (the medium-path activations -20%).
    - So: SEQUENCE does not reach qualitatively new participation; it shifts timing (more straddling recoveries,
      more both-orders voters, narrow rounds kept), at the cost of coordinators' progress.
  - **(3) Cuts: review.** Cut levels (CUT ladder ONE, QUORUM-1, QUORUM, FAST, ALL, RANDOM[, NONE]): PreAccept first
    cuts 0.5/0.083/0.194/0.083/0.056/0.083 (PRIMARY profile, half of runs; else halfway to or equal to the base);
    every other kind the base 0.1/0.15/0.35/0.15/0.1/0.15 with FAST renormalised away: ONE 0.12, Q-1 0.18, Q 0.41,
    ALL 0.12, RANDOM 0.18 (recoveries' BEGIN included). Levels already put 0.41 on an exactly minimal quorum; the
    composition is what lacks mass: cut heads (ranked first, drawn per round and shard among present roles) are ANY
    0.5, ELECTOR, NON_ELECTOR, WITNESS, NOT_WITNESS 0.1 each, X_COORD, P_COORD 0.05 (recoveries under LOW: 0.01),
    Y_COORD 0.05 in G5 runs, for every kind alike. No head keeps BOTH coordinators out, so a recovery quorum holds
    neither only by chance (10% per pair, above); and under SEQUENCE a waiter's further segments rank by the mode
    seed, ignoring the cut's head. **Proposal (general, not per fault):** a head NEITHER_COORD (members neither X's
    coordinator nor any key-sharing transaction's), drawn first at a chance per round class (coordinators' rounds
    0.2, recoveries' rounds 0.5: most of a recovery's mass), the other heads sharing the rest as now; segments rank
    as the cut did (`seqHeadRank`), so a quorum topped up by a waiter stays of the head's members; levels unchanged
    (QUORUM 0.41 gives the minimal overlaps). Options `neitherHeadChances`, `seqHeadRank` (`42e006ab`).
  - **Revised sequence:** `restSupersededDrop` (`42e006ab`): a rest firing after its flow moved on is dropped at
    0.6 (rule B's analogue; no timeout registered, as rule B), else its fate; fates back to 0.7/0.15/0.15, so losses
    fall on superseded remainders as in ROUND, not on rounds in need.
  - **Screen R36 (marks fixed before running; `bench/A-part/measure.sh`, Inventory + QuorumAudit control 1,500
    runs warm-up 300, keys 1 and 2; reference P = placeCoord=LOW).** Arms: S3 = late=SEQUENCE,placeCoord=LOW,
    restSupersededDrop=0.6; S3N = S3 + neitherHeadChances=0.2/0.5,seqHeadRank=true; PN = P + neitherHeadChances=0.2/0.5.
    - N1 (PN, S3N): recovery quorums per pair holding NEITHER coordinator >= 1.5x P's share, keys 1 and 2.
    - N2 (PN, S3N): NEITHER and at minimal overlap (excess 0) with X's heard Accept quorum, per run >= 1.3x P.
    - R1 (S3, S3N): coordinators with no next round per run <= 1.10x P; fast decisions per run >= 0.85x P.
    - R2 (S3, S3N): narrow PreAccepts kept after 4 events >= 1.25x P's.
    - Guards vs P: runs/s >= -15%, decisions per run <= +15%, Q6 per run >= -10%, both orders >= -5 points, every
      control run passes; tail share reported (SEQUENCE failed it, +7.5 points; the user has accepted a sequence).
  - **Screen R36 results** (`bench/A-part/`, `sum.py P PN S3 S3N`, `part.py`; k1 | k2):
    - N1 **fail**: recovery Q per pair NEITHER: P 10.8 | 10.4%, PN 13.1 | 12.6% (1.21x), S3N 12.9% | (1.19x). N2
      **fail**: NEITHER at minimal overlap with X's heard Accept quorum, per run: P 0.98 | 1.42, PN 1.04 | 1.65
      (1.06 | 1.16x), S3N 1.08 (1.11x). The head is drawn (recovery rounds 15.4 per run, coordinator rounds 13.6) and
      enacted in the cut (28.5 in cut, 1.1 not), but the quorum a recoverer *hears* is barely moved. Likely cause (not
      yet measured): Q is the replies heard before the next round, and the reply side is not ranked by the head
      (unlevelled replies in 30% of runs deliver all at once; levelled replies are heard in keyed order; cut ALL/
      RANDOM, and late parts delivered before the next round, add members).
    - R1 **fail**: coordinators with no next round per run S3 1.55 | 1.53 vs P 1.15 | 1.13 (+35%), S3N 1.58; fast
      decisions 0.165 vs 0.220 (0.75x). So the diagnosis in (2) was wrong: S3 loses *less* than P (fate drop 21.3
      vs 32.8 per run) and stalls more coordinators. Partial cause measured: coordinator crashes with PRE_ACCEPT
      the last round sent 2.68 vs 2.44 per run (heard all 0.57 vs 0.36: the crash's reply level is met later, and
      by then more has arrived); the rest is unexplained (to measure: no next round by reason, crashed, preempted by
      a recovery, run ended).
    - R2 pass: narrow PreAccepts kept after 4 events 92.2 | 92.2% vs 61.0 | 57.3% (1.5x).
    - Guards vs P: runs/s S3 46.1 | 38.6 vs 51.4 | 42.2 (-10 | -9%, pass; with `db9f426b`), S3N -12 | -10% (pass);
      decisions -2.4 | -3.8% (pass); **Q6 per run S3 0.948 | 0.924 vs 1.325 | 1.234 (-28 | -25%, fail)**, S3N
      alike; both orders 59.0 | 59.9% vs 48.0 | 48.2% (+11 points); tail 26.9 | 26.7% vs 13.2 | 13.9% (+13.7).
      restSupersededDrop at 0.6 fires (e.g. BR rests superseded 5.7 drop per run) but does not restore Q6: with
      fates 0.7/0.15/0.15 the late parts end delivered too often (PreAccept voters 'both all' 8.75 vs 7.84 per run).
      PN (ROUND + heads) changes nothing else (guards within 1%).
  - **Checkpoint R36 (2026-11-30 14:00).** No arm passes all its marks. **Request R36 (optional; for the user's
    decision):** detection power of the revised sequence S3N2 against A35-P, as R35's protocol (from a clean worktree
    of this commit; reproducers carry their -schedule-params): arm S3N2 =
    `-schedule-params late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25,restSupersededDrop=0.6,neitherHeadChances=0.2/0.5,seqHeadRank=true,neitherQuorum=true`;
    N as queue40; controls (@control, directed+guided, 2 x 120 s, loop-seed 51, keys 1 and 2, -liveness-detects
    true; gate clean), quick (4 x 120 s, seed 51), hard (8 x 600 s, loop-seed 81, vs `A35-P-hard`), @unseen (4 x
    600 s, seed 81, vs `A35-P-unseen`), @heldout2 (2 x 600 s, seed 81, vs `A35-P-h2`); about 30 CPU-hours; bench names
    `A36-S3N2-<part>`. If only part fits: hard first (12 h). It answers whether the speed-ups and Q6's restoration
    recover SP's -3 hard detections; it does not test the NEITHER cuts (their screen failed). Not a default.
    Next session, in order (my plan regardless of R36): (a) rank the recovery's *heard* quorum by the
    cut's head (levelled replies of head members heard first; screen N1/N2 again); (b) count coordinators' 'no next
    round' by reason, SEQUENCE vs ROUND, and fix what is the director's doing; (c) Q6: seq2's fates (0.45/0.3/0.25,
    Q6 -7%) with restSupersededDrop; (d) then the revised arm (sequence + cuts + LOW) and its request against A35-P.
    Track U's rare-situation panel not used yet (not landed in this branch).
  - **Screen R36b (marks as R36's, fixed before running).** `neitherQuorum` (new option): a recovery round's cut
    whose head is NEITHER_COORD is exactly a quorum in that shard (its level replaced), so it is the quorum heard.
    Arms: PN2 = PN + neitherQuorum=true; S3N2 = late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25,
    restSupersededDrop=0.6,neitherHeadChances=0.2/0.5,seqHeadRank=true,neitherQuorum=true. N1, N2 for both; R1, R2
    and the guards for S3N2.
  - **Screen R36b results** (k1 | k2 vs P): N1 **fail** (NEITHER share per pair PN2 14.1 | 16.2% = 1.30 | 1.46x;
    S3N2 13.4 | 13.6% = 1.24 | 1.23x). N2 **fail** (PN2 1.05 | 1.09x, S3N2 1.09 | 1.10x). S3N2: R1 **fail** (no next
    round 1.54 | 1.56 vs 1.15 | 1.13; fast decisions 0.72 | 0.69x), R2 pass (narrow kept@4 93.0 | 93.1%), guards:
    runs/s 45.7 | 37.9 (-11 | -10%, pass), decisions -0.8 | -3.1% (pass), **Q6 per run 1.336 | 1.329 (+1 | +8%,
    pass: restored)**, both orders 52.5 | 53.8% (+4.5 | +5.6 points), tail 20.1 | 19.8% (+6.9 | +5.9, fails as SP's).
    PN2 (ROUND): runs/s +9 | +5%, decisions -5%, Q6 +0.5 | +1.4%, both -0.5 points.
  - **Reading.** (i) The revised sequence S3N2 (seq2's fates + restSupersededDrop 0.6 + heads) fixes Q6 and keeps
    SEQUENCE's gains (narrow rounds kept 1.5x, both orders +5 points) at -10% runs/s (from -20% with the speed-ups);
    its coordinators' stalls (+35% no next round, fast decisions -30%) are unexplained and the likely cause of the
    fewer activations per run. (ii) Cut heads move recovery quorums toward NEITHER by 1.2-1.5x at most: the marks
    (1.5x, 1.3x) fail; the head is enacted but something else bounds NEITHER quorums (to measure: per pair, the
    recoverer's role; the shards' count of non-coordinator replicas; Q's size above the minimum).

- **2026-11-29 (task: late messages per message, recovery placement, meta chances, recover-await-committed's entry;
  in progress).** Base 9bb548e1 (history cleaned; ids before c7937221 refer to `directed-burntest-history-20261127`).
  Design, account and pass marks: Design "Late messages per message, and recovery placement". Step 0 (measurement
  counts only, Fingerprints identical): `levels late <PA|other> after k`, `levels late PA narrow after k`, `levels late
  fates`, `direct placed at X's coordinator`. Before: `bench/A-late/before-*` (1,500 runs; k1 | k2): 53.1 | 45.9 r/s, decisions
  1075 | 1200, tail 13.16 | 13.91%, Q6/run 1.299 | 1.247, both 48.05 | 47.96%; narrow PA kept after 4 events 60.6 |
  57.5% (after 8: 35 | 32%); mixed late fates 1.6 | 5.8% of rounds; placed at X's coordinator 21 | 22%.
  The user's refinement (09:55): a delivery *sequence* per round, not per-message chances (Design (1) rewritten).
  - Built (uncommitted at first; options, defaults unchanged: `-schedule-params late=SEQUENCE,placeCoord=LOW`):
    `Schedule.Late`, `Segment`, `RoundGenes.seq` (text `seq=`), `drawnSequence` (salts u+15..), schedule text lines
    `late`, `placeCoord`; RoundEngine `Seq`, `fire`, `arrivals`, `early`, `holdReply`; the drawn mode NONE under
    SEQUENCE; Mutations `mutateSequence` (an extra round-operator field under SEQUENCE; mode case re-draws the seed
    only); placement role X_COORD (6th weight 0.05), excluded elsewhere under LOW, recovery cut heads on X's coordinator
    at 0.01; `Options.set` takes enums. Horizon: 224.6 events per run over 23.1 planned flows (keys 2, 400 runs): c = 10.
  - **Screen arm seq1** (sequence + placement low, `bench/A-late/seq1-*`; k1 | k2): M2 narrow kept after 4 events
    92.6 | 92.3% (before 60.6 | 57.5%: 1.53x, **pass**); after 8: 84.5 | 84.7% (35 | 32%). M1 segments at their slot
    51 | 53% (**fail**, mark 60%): early waiter 32 | 30%, drain 15 | 15% (slots past the run's end), early anchor 2%;
    mixed outcomes low. M3 placed at X's coordinator 7.0 | 7.3% (**fail**, mark 3%): by role 1.3%, void fallback
    (X's coordinator the only witness) 6.3%. Guards: runs/s 42.6 | 37.2 (-20 | -19%, **fail**), decisions -2.6 |
    -4.4% (pass), tail (releases / deferred) 26.0 | 25.6% (+13 points, **fail**; the waiter now brings segments
    forward), **Q6/run 0.853 | 0.793 (-34 | -36%, fail)**, both orders 68.8 | 68.8% (+21 points, a gain).
    Diagnosis of Q6: PreAccept voter sets are 'all' far more often (22,270 vs 11,701 pairs, k1), because the late
    parts' effective loss fell: before, 44% of late messages were lost (fate drop 32.7 + fail 33.0 + superseded drop
    32.3 of 225 per run); seq1 25% (54.5 of 214.6): the superseded rule's drops (rule B) are gone with catch-up.
  - LOW's void fallback changed: if X's coordinator is X's only witness, a replica that has not seen X (knowledge
    UNSEEN), and X's coordinator only if there is none.
  - **Arm place1** (placement LOW alone, ROUND): **passes everything**: M3 1.2 | 1.2% at X's coordinator (by role);
    runs/s 53.5 | 43.9 (+1 | -4%), decisions -0.3 | -0.3%, tail 13.18 | 13.89%, Q6/run 1.325 | 1.234 (+2 | -1%), both
    48.0 | 48.2%. Candidate default.
  - **Arm seq2** (sequence + LOW + fateWeights 0.45/0.3/0.25, the rest's loss matched to the old effective loss):
    M2 kept after 4 events 92.4 | 92.8% (1.52x | 1.61x, pass; after 8: 85 | 86% vs 35 | 32%); M3 1.2 | 1.2% (pass);
    M1 segments at their slot 54 | 56% (fail; early waiter 34 | 33%, drain 10%, early anchor 2%), mixed outcomes
    3.8 | 6.2% (mark 5%: one key passes; the sum.py share mixes event-time and rest-time counts, a weak measure);
    guards: Q6/run 1.203 | 1.163 (-7.4 | -6.7%, pass), decisions +5.0 | +2.5% (pass), both orders 59.8 | 60.8%
    (+12 points), **runs/s 42.3 | 36.0 (-20 | -22%, fail)**, **tail 20.7 | 20.6% (+7.5 points, fail)**. Every control
    run passed in all arms (6 x 1,500 runs). OperatorEffect: `bench/A-late/*-op-k*.txt`.
  - Why the two guards fail, as far as measured: (tail) under SEQUENCE the waiter brings a whole segment forward where
    the old model released single messages, and those deliveries count as releases; it is the designed work
    conservation (a coordinator short of its quorum needs the next segment), not a new stall. (runs/s) per decision
    +14% (decisions +5%): held messages stay in flight far longer (until their slot, uniform over the ~225 events of
    a run, or the drain), so every decision scans more in-flight and pending messages; no execution samples (JFR
    recorded none in this container), so not localised further.
  - Gates at this state (defaults unchanged): Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule
    89c18d243ec7d15d identical; **features cacf02353e4d7f61 over 1144** (two new coverage items: late-sequence,
    place-coord-low; claims late=ROUND, placeCoord=LEGACY on the defaults item); seven tests pass (LevelsTest's named
    placement weights now six), DirectedBurnTest three times. BurnTest -s 1 not rerun (no main-code change).
  - **Checkpoint: R35 (decision + measurement request, Requests below).** Not a default yet: sequence fails two
    guards and one mark fixed in advance; placement passes.
  - **Requests (R35), 2026-11-29.**
    1. *Decision for the user:* (a) placement LOW (`placeCoord=LOW`) as the generation-6 default: it passes. (b) The
       delivery sequence: its mechanism works (narrow PreAccepts kept 1.5x as often after 4 events, 2.5x after 8;
       common voters seeing both orders +12 points; Q6 -7%), at -20% runs/s and +7.5 points of liveness releases, and
       only 55% of segments at their own slot (a third brought forward by waiters, a tenth past the run's end). Also
       which rest-fate law: 0.7/0.15/0.15 (as today's round fate; seq1: Q6 -35%, because the superseded rule's drops
       went with catch-up) or 0.45/0.3/0.25 (seq2: the old effective loss of late messages, 44%). My proposal: run
       the detection measurement below first, then decide both defaults in one re-baselining.
    2. *Measurement (detection power, before any flip; generation 5 with options, so reproducers carry their
       -schedule-params):* from a clean worktree of this commit, two arms, P = `-schedule-params placeCoord=LOW`, SP =
       `-schedule-params late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25`; as run-queue40.sh (A34): N="-keys 1
       -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -director schedule -unrewarded @unseen-sites";
       per arm: controls (@control, directed+guided, 2 trials x 120 s, loop-seed 51, keys 1 and 2, -liveness-detects
       true; gate: clean), quick (QUICK of queue40, 4 x 120 s, seed 51), hard (HARD of queue40, 8 x 600 s, loop-seed
       81: compare with `bench/A34-hard`), @unseen (4 x 600 s, seed 81, vs `A34-unseen`), @heldout2 (2 x 600 s, seed
       81, vs `A34-h2`). About 30 CPU-hours per arm (hard 12 h, heldout2 7.3 h, unseen ~4 h, controls 4.3 h, quick
       0.5 h); if only one arm fits, SP (P alone already passed its screen). Bench names `A35-<arm>-<part>`.
    3. Then (after the decision): one re-baselining to generation 6 (plan below), KnownDetections re-recorded,
       U and E re-establish the held-out material.

- **2026-11-27 (20:05 task: fast-quorum-medium-path's entry; done). Checkpoint: R34.** Merged `directed-burntest`
  (543ed91d, fast forward). F42-repro's detection (trial 8, `-genome -203043195450083169`) replays under the defaults
  (agreement) and passes without the fault, no -nearby needed (`bench/A-known5b/fqmp.out`); added to
  SCHEDULE_DEFAULTS. recover-await-committed is still the only fault without a generation-5 reproducer (0/8 A34-hard,
  0/12 F42-repro). Gates: Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, features f1b08d76c3d7694d identical
  (features hashes only CONFORMANCE); **known-schedule 89c18d243ec7d15d over 16**; seven tests pass (DirectedBurnTest
  three times); BurnTest -s 1 956/0/41/2/1; unseen 4/4 f53cf6b2fea46480; heldout2 22/22 76f4fe8d50a3b2b8 (as now).
  **R34 (merge request):** merge track-A at this commit; test-side only, no controls needed.

- **2026-11-27 (18:35 task: fill KnownDetections, the pmk guard, catchUpHeadWeights; done). Checkpoint: R33.**
  Merged `directed-burntest` (e392428b, fast forward). Commit `21f798cc`; bench `bench/A-known5/`.
  - (1) From `bench/A34-hard`'s detecting trials (Reproducers -nearby 20, `found.out`: all 5 replay under the
    defaults and pass without the fault): **committed-no-wait** `676427726059561834` (invariant; its only detection,
    1/8), **recover-accept-skip-wait** `-847214821943596480` (agreement; 4/4 replay). discard-preaccept-deps at keys 2:
    not in A34-hard (keys 1), so a directed search (`discard-k2`, 2 x 300 s, seed 96): both found (149 s, 276 s),
    both replay; entry `7333486744534619212` (agreement). fast-quorum-medium-path and recover-await-committed: 0/8 in
    A34-hard, still without. **CONFORMANCE**: RD3_WAITS back, on recover-accept-skip-wait `-847214821943596480` with
    `-conformance true` (all 4 of its genomes report conformance; checked the rule is RD3_WAITS; `conf.out`).
  - (2) The privileged-multi-key guard: `buggy-shards.diff` applied (env-gated, reverted after), ParallelBench at
    keys 2 (`pmk`, 2 configs x 2 trials x 300 s, seed 95): **4/4 chosen in 0.8-12.8 s**. Replayed without the env
    (`pmk-current.out`): all pass; with it (`pmk-buggy.out`): all chosen. Entries: privileged-multi-key-fixed
    `4374494976813830604` (chosen with or without the fault: a two-shard txn "decided on the fast path" by one
    shard's votes, then invalidated) and privileged-multi-key `3384904322962871855` (buggy-chosen only with the fault,
    same class). **Unexplained:** the re-baselining's `pmk`/`pmk2` (270 s, nothing) contradict this; most likely the
    diff or env was not in effect then (not verifiable now).
  - (3) **catchUpHeadWeights is not defunct.** Full Fingerprint with the Options default null (and also with both
    defaults null): schedule 619dbd004d75c0cb, features 0f7bdd1779d70909 (actions differ in schedule:control runs
    131, 175, 191 of 200, schedule-keys2:control 18, 58 of 100, 9 features lines); reversed (the coverage
    perturbation): schedule, known-schedule and features all differ (not schedule:control nor keys2:control, which is
    why the earlier claims there were insensitive: sparse, role-coincident). Kept; claimed on `anchors-unrelated`
    (ops 2-4, keys 2: COVERED 10/100, READ 10/100), removed from UNCOVERED. Nothing to retire (glossary unchanged).
  - Gates at `21f798cc`: Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45 identical; **known-schedule
    5706739149fe51e8 over 15, features f1b08d76c3d7694d over 1000** (the added entries; nothing else differs); seven
    tests pass (DirectedBurnTest three times); BurnTest -s 1 956/0/41/2/1; unseen 4/4 f53cf6b2fea46480; heldout2
    22/22 (defaults5 16/16, scenario 6/6) 76f4fe8d50a3b2b8 (as now).
  - **R33 (merge request):** merge track-A at this commit; test-side only (KnownDetections, FeatureCoverage claims),
    no stream change, so no controls needed.

- **2026-11-27 (09:40 task: apply the single re-baselining; in progress).** The user's decisions: gap mechanisms
  G3, G5, G1, G6 as per-run shares (each on with chance 0.5, keyed on the run seed, written in the text); no aliases
  (old option names and text tokens rejected with one 'retired' message); P2 and O2 for all runs; generation 4 retired
  (5 the only one; 3 only if recover-await-committed cannot be re-found). Merged `directed-burntest` (321472c9, ff).
  Bench: `bench/A-rebase/` (`measure.sh <name>`: Inventory + QuorumAudit 1,500 runs warm-up 300, OperatorEffect,
  keys 1 and 2; `sum.py <names>` the guards; `gates.sh [notests] [heldout]`). Intermediate commits: KnownDetectionsTest
  and some FeatureCoverage claims fail by design until the re-recording at the end.
  - Step 1 (measure before): `before-*`: k1 50.1 r/s, decisions 1067, tail 13.15%, Q6/run 1.389, both 48.45%;
    k2 44.0 r/s, 1189, 13.86%, 1.290, 49.12%; mutations differing 25/120 (k1), 29/120 (k2).
  - Step 2, P2 (`fe58381d`): keyed tail for every run (Tail.keyedPick: hash of tailSeed, stable key, pick number:
    uniform at each pick). **Finding:** a per-key hash kept until picked (R's least-hash form) starves high-hash keys:
    decisions +36%, runs/s -45%; re-drawing every key's hash per pick fixed it. Guards (`p2`): 53.7 r/s, 1068, 13.33%,
    1.387, 48.45% (k2 44.6, 1188, 13.79%, 1.289, 49.12%). Schedule df3b6e805ed17a8b, known-schedule 86569652820dd0ca,
    features 7c2aa58551d44ba6; Scenario identical.
  - Step 3, O2 and O8 (`ea0a9b15`): QUIET once (kindActivity x 0.85, modeWeights four active modes); entry point
    once (`entryWeights` 3 rows x 4; maybeRecover/via genes, MAYBE_RECOVER operator, five CLI options retired; explicit
    `entryPoint=` token for tools). Guards (`o2o8`): k1 50.6 r/s, 1059, 13.43%, Q6 1.329 (-4%), both 47.03%; k2 42.7,
    1180, 14.28%, 1.341 (+4%), 48.49%; mutations 27/120 both. Schedule c2c56f86225ca7a7, known-schedule
    0bc4995e27023c72, features 34aa63ef0f254a5f. FeatureCoverage: 3 claims insensitive on the new stream
    (otherAnchorWeights, faultRecoveryWeights, crashEndsCoordination): re-pick at the end. **G3 note for step 6:** its
    slow draw is gated by the activity draw, now 0.85x as likely: keep its law with slow weights 0.647/0.118/0.176/0.059
    (the screened 0.7/0.1/0.15/0.05 with non-NONE / 0.85).
  - Step 4, P1 (`803f9ad0`): levels-native genome (no slot/position/shape/probe/late-reply/scatter/slow/startIndex
    genes; heal delay its own gene; 17 operators, Meta's 6 positions features and the antithetic mirror removed; options
    and CLI flags retired). Mutations differing 25 -> 51/120 (k1), 29 -> 60/120 (k2). Guards (`p1`): k1 49.9 r/s, 1066,
    12.75%, Q6 1.305 (-6%), both 48.02%; k2 44.4, 1199, 13.78%, 1.237 (-4%), 48.09%. Schedule 27b7bb7722b7cc1e,
    known-schedule 31927ec2991d0a79, features e506a0472023d787 over 940. ExplainerSyncTest passes alone (its FaultBench
    init fails in the combined run by test order: 'Cannot set ProtocolModifiers', as seen before). FeatureCoverage:
    meta claims fixed; insensitive claims re-picked at the end.
  - **Latent coupling found:** RoundEngine's per-shard decision (`mixKey(u) + 10`) and G3's slow level (`mix(u + 10)`)
    share salt u+10 of the same round key: fix in step 6 (G3 its own salt).
  - Step 5, P7(b) (`699e0381`): generation 5 only; reproducers `-schedule-defaults 5` + differing options; texts begin
    `generation 5`, constant lines gone, legacy line names renamed (see commit); `reproducerArgs` rejects reproducers
    without a generation; all retired options one message (`Schedule.RETIRED`). Schedule and known-schedule identical
    (texts are not hashed); features 45a795dfcbfb21f3 over 898 (levels-3 item gone). Generation 3: not kept; if
    recover-await-committed needs its two parameters, record them as `-schedule-params preAcceptCutProfileWeights=null,
    coordinatorAnchorProfileChance=0` (the draws differ anyway).
  - Step 6, gap shares (`d08d09bd`): `gapShares` 0.5 x4, keyed by levels seed (`Schedule.gaps`); screened weights
    (G3 adjusted for O2); G3 own salt u+14; stats `gap G<n> on`, `gaps on <k>` (400 runs: 47-52% each, all four 6.8%,
    none 7.3%). DirectedBurn now initialises FaultBench (ExplainerSyncTest's order failure fixed). Guards (`gaps`): k1
    57.3 r/s, 1075, 13.16%, Q6 1.299, both 48.05%; k2 46.7, 1200, 13.91%, 1.247, 47.96%; children differing 47, 56 /120.
    Schedule 083921c2eb400c45, known-schedule 7e653eaa28ca6705, features cc12385750f931cd over 940.
  - Step 7 leftovers (`6c8cd1f8`, identical): INERT/STREAM_ONLY empty; repair/normalise/END/now removed.
  - Step 8 renames (`a68225d4`, Fingerprints identical): COMMIT/RECOVER, modes NONE/COMPOSE/CATCH_UP/BOTH, superseded
    LINGER/DROP/DELIVER, Step/StepKind, unplanned, canonical role tokens, fateWeights, catchUpCommit; no aliases.
    Not done: the `levels ` count prefix.
  - Step 9, re-recording (`1818cf8d`): KnownDetections from fresh searches (`bench/A-rebase/search1`, 12 TUNED x
    240 s; `search2`, the 5 missing x 2 x 300 s; keys-2 discard-preaccept-deps 2 x 120 s), replayed by Reproducers
    under the defaults (`bench/A-rebase/repro`): 8 entries (instability, discard-preaccept-deps, stable-fast-ignore-
    promised, privileged-commit-fail-stable, medium-path-quorum, privileged-skip-earlier-wait, privileged-coord-wp,
    rejected-no-medium-path). **Not re-found**: committed-no-wait, fast-quorum-medium-path, recover-accept-skip-wait,
    recover-await-committed, discard-preaccept-deps at keys 2; privileged-multi-key oracle checks (`pmk`, `pmk2`)
    out. **Generation 3 not kept, against the letter of the user's fallback**: P1 removed the positions genes its
    pinned genome was drawn from, so a generation-3 entry cannot replay at all; SCHEDULE_PINNED removed. CONFORMANCE:
    one entry (RR8). FeatureCoverage re-placed; catchUpHeadWeights UNCOVERED (insensitive in 300 runs, possibly
    defunct: open question). parameters.md rewritten for generation 5.
  - Step 10, explainer `--tracked` regenerated, SMOKE OK (`9d604754`).
  - **Final gates at `9d604754`**: Scenario 3b97ed3b913d544d (identical), schedule 083921c2eb400c45, known-schedule
    636bb5476cbf1e21, features 7b68cbd3ed4ccf17 over 999; the seven tests pass (DirectedBurnTest three times);
    BurnTest -s 1 956/0/41/2/1; ParallelBench arg check (`bench/A-rebase/argcheck`, @control 1 x 15 s keys 2,
    liveness: 16 trials clean). Held-out gates fail by design: `unseen --current` prints no fingerprint line (its texts
    are retired); heldout2 6/22 (defaults4 0/16, scenario 6/6) 1dcd4401637954e9. **Checkpoint: R32** (controls,
    quick, hard vs queue 37's off arm; the commit for U and E).

- **2026-11-27 (task: P8, vocabulary with P4-P6, prepare the re-baselining; in progress).** Merged `directed-burntest`
  (57d6af06, fast forward).
  - **P8 done** (`8740c7d8`). Confirmed first: KnownDetections' SCHEDULE string and all 1,672 levels reproducer lines
    in `bench/` (grep of every line with `-schedule-delivery levels`) carry only the remaining values, and no
    `-schedule-params` in bench names `anchors` or a composition weight. Retired: binding KIND, starts PROGRESS_LOG,
    fetchGate NONE/DISSEMINATED, startAt REPLICA/WITNESS + StartRole, invalidateScope ROUTE, config SCENARIO,
    seededMutations/tailKeyed/startGene false, slowKey MESSAGE, adhocOptions DEFAULT, electorateCuts false,
    anchors=false, proposal 4's compositions. Options and text lines parse with the remaining value only
    (`Schedule.RETIRED_LEGACY`, `ScenarioOptions.retired`); texts without `anchors` or `fetchPhase` are rejected.
    **Held-out finding:** with the unkeyed tail removed too, unseen fell to 1/4: three of its four reproducers are
    schedule texts without a `tailKeyed` line (found with a temporary log of which of my checks fired, nothing of the
    material read). So the unkeyed tail (tailSeed 0) stays for texts; only the option is retired. Also kept: a text
    without `txn` lines takes Scenario's genome config; Meta.parse's `Options.legacy()` (chances 0,
    crashEndsCoordination false). Behaviour change only off the defaults: a parsed meta schedule's mutations now
    use seeded mutations and start genes (as drawn ones do).
  - Gates at `8740c7d8`: Scenario 3b97ed3b913d544d, schedule d9e28cb711a0ebee, known-schedule e4a9279f40bf810d
    identical; **features 06e430588738919a over 982 lines** = the R30 baseline with exactly the items legacy-values,
    start-replica, fetch-disseminated, start-witness, no-anchors, compositions, unseeded-mutations removed (checked by
    `/tmp/A-gaps/fphash.py` on the saved full output); seven tests pass; unseen 4/4 f53cf6b2fea46480; heldout2 22/22
    0ee429cb0a91b94f; BurnTest -s 1 956/0/41/2/1.
  - **P4** (`a98d12de`): one ladder `Levels.Level` + `Levels.Ladder` (CUT, REACH, INSIDE, REPLY, SLOW, INFERENCE)
    replacing CutLevel, Reach, Inside, Reply, Slow, Suspect; positional vectors and stepping mutations index the
    use's ladder (every `ordinal()` on a level replaced by `ladder.index`); text names unchanged.
  - **P5** (`0918475f`): one role vocabulary `Roles.Role` + `Roles.RoleSet` (CUT_HEADS, CATCH_UP_HEADS, Y_HEADS,
    PLACEMENT, FAULT_TARGETS, COORDINATOR, VOTES, FETCH/READ/AWAIT_SOURCES) replacing Placement, NodeTarget,
    ScheduleConfig's CoordinatorRole and VoteRole, Sources.Role and the head string arrays; each member keeps its
    use's printed token (OTHER_COORDINATOR, COORDINATOR, Y_COORDINATOR, OWN_COORDINATOR, !WITNESS, ANY_FETCH...) for
    texts and counts. **Named weights** in `-schedule-params`: `QUORUM:0.35/ALL:0.1` (others 0; length the current
    vector's, longer if a later member is named); `fateWeights` alias. LevelsTest.testNamedWeights.
  - **P6, preserving part** (`cd5dafc9`): `RoundEngine.AnchorPoint`/`AnchorSet` (RECOVERY_ANCHORS, also faults',
    COORDINATOR_ANCHORS, OTHER_ANCHORS, FETCH_ANCHORS), named by spec (`PA:d:QUORUM`), writable by name;
    `Schedule.Vocabulary` the common interface. The heal delay as a keyed gene is stream-changing: in the plan.
  - **Vocabulary pass, preserving part** (`17883ff9`, `a28ef59d`, explainer `55ad0d3d`): Delivery enum and
    Options.delivery gone (the `delivery LEVELS` line stays: it carries the round events' genes; absent = positions
    text, rejected at parse); `-schedule-defaults` alias; `Parts` -> `Rounds`; glossary merges (event-order and
    unrounded into round-event, txnid-skew into timestamps). **Finding: count strings feed the features (and so the
    fingerprints)**, so renames that change them (RoundKind DECISION->COMMIT and BEGIN->RECOVER, the modes
    QUIET/LOCAL/REMOTE/FULL -> NONE/COMPOSE/CATCH_UP/BOTH, superseded NONE/DROP/ALL -> LINGER/DROP/DELIVER, PartKind,
    Part -> Step, adhoc -> unplanned in identifiers and counts) are not preserving: moved into the re-baselining (plan
    step 8). The `positions` glossary entry stays until P1 removes the inert genes it lists.
  - Gates at the head (`55ad0d3d`), identical at every commit since P8: Scenario 3b97ed3b913d544d, schedule
    d9e28cb711a0ebee, known-schedule e4a9279f40bf810d, features 06e430588738919a over 982; seven tests (DirectedBurnTest
    run three times); BurnTest -s 1 956/0/41/2/1; unseen 4/4 f53cf6b2fea46480; heldout2 22/22 0ee429cb0a91b94f.
  - The re-baselining is planned (Design, "The single re-baselining: plan"), not applied. **Checkpoint: R31.**

- **2026-11-26 (15:10 task, done): G6 widened removed** (the coordinator's decision: it failed its purpose, M3 = 0).
  Reverted `2a7dbf8b` and its explainer commit `d1e0a850` (`647785a6`, `d057d2d2`: `timeoutLost`, `levelsTimeoutLost`,
  `lose`, the timeout-lost item, the test arm, the glossary sentence; the explainer back to its R28 state, which
  matches the code again); kept the counts by source (`8822e69f`). parameters.md row "(removed) `timeoutLost`" with
  why it cannot work (due in round events after the run's last event). Gates: all four Fingerprint lines as R28
  (features 616aba9b3b4f2d08 over 1296 lines); seven tests pass; BurnTest -s 1 956/0/41/2/1; unseen 4/4
  f53cf6b2fea46480; heldout2 22/22 0ee429cb0a91b94f. **Checkpoint**: R30. Waiting for queue 37/38's detection results and
  the user's decisions (P8, vocabulary, re-baselining).
- **2026-11-26 (14:05 task, in progress): G6 widened to isolation losses (R-gaps.md 6).** Merged `directed-burntest`
  (2d23ba3b, then the R-gaps 6 merge, fast forward).
  - **Measurement** (`8822e69f`; all gates identical, features 616aba9b3b4f2d08): every DROP decision of a message
    whose reply is still awaited records its loss source by request key, by category: `levels fate drop` FATE_DROP,
    `levels reply fate drop` REPLY_DROP, `levels superseded drop` SUPERSEDED, `isolated sender` ISOLATED_REPLY (a
    reply) / ISOLATED_WAITER (a request), `crashed` CRASHED, `... isolated drop` of a reply ISOLATED_WAITER, else OTHER.
    Each TIMEOUT of an awaiting counts `timeout source <S> by tail|levels` (S: the loss source, else CRASHED if its
    flow crashed, else OTHER; levels also `(replica isolated|not isolated)`); at the end `timeout source <S> never`
    (still awaited) and `gone` (a loss whose awaiting was cancelled by its coordinator, untimed). In `stats()` only.
  - **Widened G6 built** (`2a7dbf8b`): `lose(message, isolation)` in ScheduleDirector (adds to `lost`), overridden in
    RoundEngine to register the awaiting (if still awaited) at `eventCount + n` by the round's G6 genes; the three
    sites use it (G1's drop with isolation false, so it registers whatever timeoutLost). A fired levels timeout removes
    its `lost` key. `timeoutLost` (Options true; Schedule materialises `weights != null && timeoutLost`; text
    `levelsTimeoutLost` printed with `levelsTimeouts`, absent: false = as first built). Gates: identical except
    features 1d3260dedb594fa9 over 1338 lines (without the new item 616aba9b3b4f2d08); seven tests; held-out 4/4,
    22/22; BurnTest -s 1 956/0/41/2/1.
  - **Pre-screen finding** (100-run trials, debug counts since removed): ISOLATED_REPLY awaitings are registered
    (about 0.6 per run) but none fired by levels: the tail's `tail lost timeout` takes them first, while still 1 to 16
    events from due (no round events follow: the replica is isolated late, other replicas complete the work, the run
    quiesces). Counting from the loss in round events therefore rarely reaches due for these. M3 may fail by design.
  - **Screen done** (`bench/A-gaps/screen3.sh g6w`, snapshot `snap-g6w`, one core; summary `g6w-sum.sh`; files
    `g6w-inv-k{1,2}.txt`, `g6w-qa-k{1,2}.txt`, `g6w-crr-{off,built,widened}.txt`). Results under Results, "G6 widened".
    **Verdict, by R's rule fixed in advance: the widened arm fails only M3 (ISOLATED_REPLY timeouts by levels 0.000
    per run, mark 0.3), and the as-built arm passes M1 on its own sources (-37.5% / -36.9%), M2, M4, M5 and the guards:
    so "as built accepted instead".** Widened passes M1 narrowly (-30.2% / -30.8%), M2, M4, M5 and every guard.
  - Explainer regenerated (`--tracked`, SMOKE OK). Final gates at the head: as the mechanism commit (seven tests
    pass, run twice; held-out 4/4, 22/22). **Checkpoint**: R29.

- **2026-11-26 (13:00 task, in progress): screen procedure fixed; G6, G1.** Merged `directed-burntest` (47c85d67).
  - **Procedure fix** (`a commit "Inventory and QuorumAudit: -warmup"`): both tools take `-warmup <runs>` (default 0):
    that many genomes per arm, alternating arms, run and discarded before measuring; runs/s to one decimal. Check:
    with `-warmup 300`, arms " | |G3" run at 53.0 / 53.0 / 53.0 runs/s (`g3-qawarm-k1.txt`; without it the first arm
    ran at 47 and later ones at 55). New script `bench/A-gaps/screen2.sh` (warm-up 300; `KEYS`, `QAONLY`, `PAR`,
    `CPFILE` env), `snap.sh <name>` (snapshot of build/ so screens run while the tree is rebuilt; prints a cp file),
    `crr.sh` takes `CPFILE` too.
  - **Q6 guard re-read with the fix** (QuorumAudit, warm-up 300; per CPU-hour = Q6 per run x runs/s):
    G3 k1 +0.4% (Q6 1.389 -> 1.394, 53.0 -> 53.0 runs/s), k2 +1.2% (1.291 -> 1.292, 43.3 -> 43.8): **pass**.
    G5 k1 +0.9% (1.389 -> 1.369, 51.8 -> 53.0), k2 +2.2% (1.291 -> 1.310, 42.5 -> 42.8): **pass**
    (`g3w-qa-k2.txt`, `g5w-qa-k{1,2}.txt`). So **G3 and G5 pass every mark and guard**. (Their other runs/s guards
    were "up" under the bias, so their verdicts stand.)
  - **G6 built** (`f7ae7c55`): gates identical except features 9f1abac6ec7d70cf over 1254 lines (without the new
    item's 42 lines 0fa7c8c108cccff8). Screen g6 running (screen2.sh + crr.sh, snapshot `snap-g6`).
  - **G6 screen** (fixed procedure; `g6-inv-k*.txt`, `g6-qa-k*.txt`, `g6b-inv-k*.txt` (with the new quiescence
    counts, `87a3a434`), `g6-crr-*.txt`; arms off | timeoutDelayWeights=0.5/0.5; off -> on per run):
    - `levels timeout fired` per run, k1 >= 3: **pass** (8.19; k2 8.46); of those short >= 30%: **pass** (77%).
    - `tail AWAITING_REPLY` per run down >= 25%: **FAIL** (13.06 -> 11.91, -8.8%; k2 14.42 -> 13.26, -8.1%).
      Registered 13.4 per run, fired 8.2, no-op 4.7 (the awaiting already gone): most tail AWAITING_REPLY timeouts
      are not of a round's own fate-DROP requests (superseded remainders, crashed flows 'tail crashed timeout' 16.6,
      isolation), which G6's minimal form leaves to the tail by design (R-gaps 2, Scope).
    - decisions per run not up > 10%: **pass** (-1.4% / -1.4%).
    - coordinations failing with Timeout before quiescence >= 0.3 per run: **pass** for recoveries (the direct
      starts' coordinations; the original coordinators' failures have no hook): 0.083 -> 0.435 (k1), 0.070 -> 0.385
      (k2). Recoveries begun (direct starts) reported: Recover failed Timeout 0.38 -> 0.49, Preempted 0.74 -> 0.78.
    - guards: outcomes clean; runs/s 51.8 -> 53.9 / 43.2 -> 44.6; tail share 13.15 -> 13.05%; Q6 per CPU-hour
      +4.7% / +4.2%; both-orders share 48.4 -> 48.4%; C-rr per 1,000 (k2) 3a -2.4%, 4b -2.3%, 4a 9.8 -> 10.7: pass.
    - **Verdict G6: one mark fails (tail AWAITING_REPLY -9%, mark -25%); not accepted under R's rule.** Marks not
      moved. A wider scope (superseded remainders' drops too) is R's to propose.
  - **G1 built** (`4e75bbe3`; measurement commit `87a3a434` before it): gates identical except features
    616aba9b3b4f2d08 over 1296 lines (without the new item's 42 lines 9f1abac6ec7d70cf); seven tests pass; held-out
    gates hold; BurnTest -s 1 956/0/41/2/1.
  - **G1 screen** (`g1-inv-k*`, `g1-qa-k*`, `g1-crr-*`; arms off | replyFateWeights=0.85/0.15):
    - `levels reply fate drop` per run k1 >= 3: **pass** (10.36; k2 11.05); short at the drop >= 20%: **pass**,
      narrowly (21.9%; k2 20.5%); tail lost timeout up (reported): 3.05 -> 6.92; decisions not up > 10%: **pass**
      (+0.7% / +0.6%).
    - guards: outcomes clean; runs/s 52.0 -> 52.9 / 42.5 -> 42.9; tail share 13.15 -> 13.97% (k1), 13.86 -> 14.43%
      (k2) (<= 2 pp); Q6 per CPU-hour +3.2% / +2.6%; both-orders share unchanged; C-rr per 1,000 (k2) 3a +2.3%,
      4b +1.5%, 4a 9.7 -> 9.9: pass. **Verdict G1: passes.**
  - **Accepted gaps: G3, G5, G1** (G6 fails one mark). Stacked on-arm checked to parse and act (20 runs, keys 2: slow
    marks, Y_COORD in cut, reply fate drops all present). Explainer regenerated (`d2f95850`). **Checkpoint**: R28.
- **2026-11-26 (11:50 task, in progress, on `track-A`): P10, then the gaps G3, G6, G1, G5** (R-gaps.md). Merged
  `directed-burntest` (7f3ec529, fast forward). Gates after every commit: `/tmp/A-nopos/gates.sh` (all identical to
  the baselines below unless said).
  - **P10 done** (five commits, all gates identical: Scenario 3b97ed3b913d544d, schedule d9e28cb711a0ebee,
    known-schedule e4a9279f40bf810d, features 0eea5778dbb63be2; the seven tests pass; unseen 4/4 f53cf6b2fea46480;
    heldout2 22/22 0ee429cb0a91b94f):
    - `3eed5ef5` step 1: `earlyOf` confirmed unreachable (made to throw: all gates identical), then removed with
      probeOf, orderOf, positions compose/pivotOf and holds, footprints, probe nodes, key, PendingOrder, AuxEvent,
      aux parts, TIMEOUT parts, the deferred flag (stat "parts deferred", always 0, gone); `resolve(RECIPIENT)`
      asserts (the engine's resolveLevels resolves it). **redraw's position logic stays**: it draws from the run's
      stream (later tail picks) and moves heals' positions, which levels reads: for the re-baselining.
    - `da4367b9` step 2: text keys `wave`, `aux`, `order=`, `relative` rejected (RETIRED_VOCABULARY); Schedule.Wave
      and its uses gone (Mutations, Minimisation, Families' withheld/deliverReplies, Achievability's withheld units).
    - `859937f7` step 3 `Tail`; `53a910e5` step 4 `Starts`; `5d8f3b87` step 5 `Failures`: collaborators holding
      the director (`d.`), the state stays in ScheduleDirector (2,319 -> 1,009 lines). Glossary code refs updated.
    - Not done (wait for the vocabulary decision): Parts/Part renames. The explainer traces still carry the removed
      "parts deferred" stat: regenerate (--tracked) with the gaps' commit.
  - **G3 built** (`9294579e`): slowLevelWeights (null default), keyed u+10, gated by the round's activity draw (u+6,
    kindActivity); marks enacted in the window after the fates, before any reply (SLOW on the request's
    AwaitingReply). Text `levelsSlow`, round token `slow=`; LV_ROUND gains the field only while set; glossary
    `slow-levels`; FeatureCoverage `slow-levels` (+`-keys2`); DirectedBurnTest arm. Gates: all identical except
    features a721896f80d0a951 over 1110 lines; recomputed without the 84 new lines it is 0eea5778dbb63be2
    (`/tmp/A-gaps/fphash.py` on the full output: Java's combined hash over the features block). Measurement:
    `levels slow abandoned fast path` at the coordinator's first post-PreAccept round = an Accept while some elector
    of X's PreAccept is marked slow and every shard has fewer than e+1 heard non-fast votes (Round.fastVote), and
    `levels slow fast votes pending` = slow electors whose reply was not yet heard then.
  - **G3 screen** (`bench/A-gaps/`: `screen.sh`, `per-run.py` per-run means; `g3-inv-k{1,2}.txt`, `g3-qa-k{1,2}.txt`;
    arms off | slowLevelWeights=0.7/0.1/0.15/0.05; per-run values off -> on). R's marks, fixed in advance:
    - PA FAST_EXCLUDED enacted per run, keys 1 >= 0.3: **pass** (planned at the level 0.749, no void step; 0.867
      counting rounds that voided down to ONE). Void + short share of PA draws above NONE <= 40%: **pass** (23.8%).
    - abandoned fast path per run >= 0.2 / 0.2: **pass** (0.446 / 0.449); with a slow elector's vote pending >= 50%:
      **pass** (91% / 92%).
    - medium paths (QuorumAudit coord path MEDIUM) not down > 10%: **pass** (up: +16% k1, +17% k2). Fast paths
      (reported): -18% k1, -17% k2 (below the 50% flag).
    - guards: inconclusive/limit 0 in both arms (pass); runs/s 47 -> 54 (k1), 40 -> 45 (k2) (pass); decisions +1%
      (pass); tail share 13.15% -> 13.14% (k1) (pass); both-orders share of common-voter pairs 48.4% -> 48.3% (pass).
      **Q6 per CPU-hour (single common voter, QuorumAudit) +17% k1, +16% k2: outside +-15%, so FAIL as written**,
      in the favourable direction and entirely from runs/s (Q6 per run +0.4% / +0.1%). Suspected confound: the off arm
      runs first in the JVM (JIT warm-up). **Confirmed** (`qarev.sh`, arms reversed, k1, `g3-qarev-k1.txt`): the first
      arm runs at 47 runs/s and the second at 55 whichever it is (on first 47, off second 55); Q6 per run 1.394 vs
      1.389. So with the order effect removed Q6 per CPU-hour is within the guard; as the protocol measured it, it is
      not. **Protocol issue for R and the coordinator**: runs/s and per-CPU-hour guards compare a cold first arm with
      a warm second one; add a warm-up arm (e.g. `-arms " | |<on>"`, discard the first) or alternate orders.
    - C-rr per 1,000 runs, keys 2 (`crr.sh`: FaultBench control directed, conformance, 120 s per arm; `g3-crr-*.txt`):
      3a 1165 -> 1158 (-0.6%), 4b 5922 -> 5877 (-0.8%), 4a 10.1 -> 10.0 (at or below 10: reported): **pass**.
    - **Verdict G3: every mechanism mark passes; one guard (Q6 per CPU-hour) fails as measured, by the order artefact
      above.** Candidate for the coordinator's detection-level run (TUNED hard configs + @unseen, off vs on).
  - **G5 built** (`e13eed91`): eighth cut head Y_COORD (only with an eighth weight). Gates identical except features
    0fa7c8c108cccff8 over 1212 lines; without the new item's 102 lines a721896f80d0a951.
  - **G5 screen** (`g5-inv-k*.txt`, `g5-qa-k*.txt`, `g5-crr-*.txt`; arms seven | eight weights 0.45/.../0.05):
    Y_COORD in cut per run 10.07 (k1) / 15.69 (k2), marks 1.0 / 0.5: **pass**; void-absent share of its draws 19.6% /
    19.0% (<= 60%): **pass**. Guards: outcomes clean; decisions -0.0% / -0.7%; tail share 13.15 -> 13.26% (k1),
    13.86 -> 13.76% (k2); both-orders share 48.4 -> 48.5% / 49.1 -> 49.1%; C-rr per 1,000 (k2) 3a -1.0%, 4b -0.3%,
    4a 9.7 -> 9.1 (reported): pass. Q6 per run -1.4% / +1.5%, but **per CPU-hour +16% / +17% as measured: the same
    order artefact** (runs/s 47 -> 55, 40 -> 45/46). Medium paths -1.6% / -6% (no mark for G5). **Verdict G5: marks
    pass; the Q6 guard fails as measured, by the artefact.**
  - Explainer regenerated (`76c47638`, SMOKE OK). `BurnTest -s 1`: 956/0/41/2/1.
  - **Checkpoint** (context): R27 below. G6 and G1 not started (hooks below).
  - Next: **G6** then **G1** (not started). Hooks, as found in RoundEngine:
    - G6: Options/schedule `timeoutDelayWeights` (TAIL/EVENTS, null), copied in `random` and `carry` like
      slowLevelWeights, text `levelsTimeouts`; RoundGenes token `to=TAIL|EVENTS:<n>` (null: drawn); a
      `Schedule.drawnTimeout(key)` (class at u+12, n = 1 + floor(unit(u+13) * RoundEngine.HEAL_EVENTS)). In `open`'s
      fates loop, case DROP: register `message.awaiting()` with due = eventCount + n in a list sorted by (due,
      orderKey). New step after 1a in `redecide`: the first due registration whose awaiting is still in
      choices.awaitingReplies -> `Decision.of(awaiting, TIMEOUT, "levels timeout fired")` (+ "(short)"/"(not short)"
      by isShort(round)); gone -> "levels timeout no-op". LV_ROUND's `extra` list gains the field.
    - G1: `replyFateWeights` (DELIVER/DROP, null), u+11, text `replyFates`, token `rfate=`; at step 3 where
      `shouldHear` is false under LEVELLED: fate DROP -> `Decision.of(reply, DROP, "levels reply fate drop")` and
      `lost.add(requestKey(reply.dst(), reply.requestId()))` (with G6 on and the round's class EVENTS, also register
      the awaiting), else pending as now.
    - Each: glossary entry (R-gaps text), FeatureCoverage claim, DirectedBurnTest arm, gates, then the screen
      (`screen.sh`, `crr.sh`, and `qarev.sh` for the order check). R's marks in R-gaps.md 2 and 3.
    - New counts G6 needs that the engine cannot see directly: "coordinations failing with Timeout before
      quiescence" (no hook yet; report as not measured unless one is found).
- **2026-11-26 (11:20 task, in progress, on `track-A`): R-simplify's preserving proposals** (P3, P7, P10, P9's
  preserving merges; P4-P6 held for the vocabulary decision; P1/P2/P8 with the user). Merged `directed-burntest`
  (be1b3b0b, fast forward). Gates script: `/tmp/A-nopos/gates.sh` (build, Fingerprint four lines, the five tests +
  LevelsTest + OperatorEffectTest, both held-out gates; ~2 min). Baselines to keep: Scenario 3b97ed3b913d544d,
  schedule d9e28cb711a0ebee, known-schedule e4a9279f40bf810d, features 0eea5778dbb63be2; unseen 4/4
  f53cf6b2fea46480; heldout2 22/22 0ee429cb0a91b94f.
  - `3711b805` **P3 done**: `OperatorEffect.INERT` (17 operators, with genes) + `OperatorEffectTest` (enabled and
    unlisted: must change a child at 1 or 2 keys; listed: at most 2%: ORDER_ALL changes 1/90 at 2 keys, through a
    heal's delay). FeatureCoverage's **read check**: schedules materialised, the field perturbed only in what the run
    reads (`Schedule.carry`, a re-copy of the parameters `random` copies into the schedule, identity with the drawing
    options: checked; and the run's options). Of 107 claims on Options fields, 57 are read; the unread ones are
    listed GENERATOR (41: live genes drawn at generation, incl. local timeouts, crash/recovery/fault/vote chances,
    structural enum values) or STREAM_ONLY (9: probeChance, lateReplyChance, scatterChance, scatterParts, slowChance,
    compositionChance, startGene=true, shardGenes, metaShapeChance). FeatureCoverageTest fails on an unlisted unread
    claim or a listed read one (~55 s now, was ~35 s). Gates all identical.
  - `b813fb94` **P9's preserving merges done** (O6, O7): `faultAnchorWeights` (node faults' anchors; default = the
    recoveries' values they used), `otherAnchorWeights` (1/1/1; `pick` on equal weights draws as the uniform index
    did: exact in doubles), `fetchPhaseWeights` (a planned fetch's anchor phase; split from the gate's
    `fetchChances`, whose name stays until the vocabulary pass). Each is carried in the text (`faultAnchors`,
    `otherAnchors`, `fetchAnchors` lines) only where it differs from what a text without the line uses, so stored
    texts and held-out reproducers replay unchanged. O2 (QUIET once) and O8 (entry once) change the stream: for the
    batch. Gates identical.
  - `98adccf6` **P7(a) done**: the 26 `Schedule.Options` fields with legacy initialisers now hold the effective
    defaults; `ScenarioOptions` takes its schedule defaults from them (`SCHEDULE_DEFAULTS`; its DEFAULT_SCHEDULE_*
    constants gone), its command-line fields stay as the surface. `Options.legacy()` keeps the former values for the
    two readers that relied on them: `Meta.parse` (a parsed meta line's unprinted options: so a drawn meta schedule
    and its parsed copy still differ in e.g. config, binding; a latent inconsistency, for the batch) and
    `ScheduleDirector.ADHOC_OPTIONS` (adhocOptions DEFAULT, legacy). LevelsTest's `new Options()` now means the
    defaults; it passes. **P7(b) (a generation plus non-defaults in reproducers) deferred to the re-baselining**: it
    changes every printed reproducer. Gates identical.
  - Explainer regenerated (--tracked): the traces differ in their commit stamp and the three new parameters in
    `runParams` only.
  - **Not done: P10** (positions residue out of ScheduleDirector, collaborators Starts/Failures/Tail, Parts/Part
    renames). Plan for the next session: (1) confirm R's claim that node faults' RECIPIENT resolution no longer reaches
    `earlyOf` under levels (RoundEngine.resolveLevels), e.g. by making `earlyOf` throw and running the gates;
    (2) delete what only explicit texts reach: `earlyOf`, `probeOf`, `orderOf`, positions `compose`/`pivotOf`, waves
    and aux parts, PendingOrder, the inert PartKinds; the text keys for waves/aux/order/relative then rejected as
    retired (no stored text has them? check KnownDetections and the held-out gates); (3) the collaborators, one
    commit each; the renames wait for the vocabulary decision (they are P4-P6-like). Each commit: the gates script.
  - P4-P6 held: they rename enums and weight vectors' vocabularies; mechanical but they change option names and text
    tokens (aliases needed), so they wait for the vocabulary decision. **Checkpoint.**
- **2026-11-26 (10:30 task, done): nopos steps 3-5** (the coordinator: continue track-A-nopos; keep the inert genes for
  one deliberate re-baselining later). On `track-A-nopos`, three commits after `52c7e791`:
  - `16f2f881` step 3: the extraction tools on positions texts removed: ScheduleExtract, Extraction,
    OrderSensitivity, SearchWorkbench, FaultBench `-seed-corpus`, Contrast's minimal-schedule positives (`-minimal`,
    `-seeds`; positions reproducers among its bench positives are skipped as retired). Relaxation keeps only
    `levels()` (LevelsTest, Achievability). Minimisation stays. Achievability (U's tool) keeps its levels families,
    withheld and start units; its positions families, recipients/order units and `-parts` went (they redrew inert genes).
  - `7f0e68bd` step 4: stances, selectors, relations (relationGraph with RANDOM and its 4 chances, overlap modes,
    pivots, probe kind FIRST and probeFirstChance) and windows removed, with Meta's STANCES/SELECTORS/RELATIONS, its
    SELECTION group and its order models (`-schedule-order-models`), the RELATION and WINDOW operators (weight 0
    unless enabled: removing them leaves `pick`'s draws unchanged), DirectedBurnTest's relations/selectors arms, and
    their FeatureCoverage INERT/DEFUNCT entries (DEFUNCT is now empty). `-schedule-stances/-selectors/-relations/
    -order-models` and the text keys `stance=`/`window=`/`selector=`/`rel=` are rejected with
    `Schedule.RETIRED_VOCABULARY`. Meta lines with them off (and `order=UNIFORM`) still parse.
  - Step 5, the gates (code at `7f0e68bd`; the later commit adds only the explainer and notes):
    - Fingerprint: **Scenario 3b97ed3b913d544d**, **schedule d9e28cb711a0ebee**, **known-schedule e4a9279f40bf810d**
      identical; **features 9e24dccecb6d47d8 -> 0eea5778dbb63be2 actions fbeb49c50801619e** (1026 lines). Per-line
      diff against the pre-step-4 build: only `features-meta:control` differs (26 of its 40 runs; Meta draws fewer
      features, no SELECTION group and no order model) and the combined line. Every other line is byte-identical.
    - The five tests (KnownDetectionsTest, DirectedHarnessTest, DirectedBurnTest, FeatureCoverageTest,
      ExplainerSyncTest) and LevelsTest pass, twice (DirectedBurnTest is seeded by nanoTime).
    - `BurnTest -s 1`: 956 acks, 0 recovered, 41 nacks, 2 lost, 1 truncated.
    - Explainer regenerated (`explainer/tools/examples.sh /tmp/cp-wt-A.txt --tracked`, SMOKE OK). The traces differ
      only in their commit stamp.
    - Held-out: `heldout/unseen/fingerprint.sh --current <wt-A>`: matched=4/4, current=f53cf6b2fea46480.
      `heldout2/fingerprint.sh --no-positions /tmp/cp-wt-A.txt`: 22/22, combined 0ee429cb0a91b94f. (The script
      reads the classpath argument: a bogus classpath file makes it exit 1 with no line.)
  - **Inert genes kept (the coordinator's decision).** These are stream-changing simplifications for ONE deliberate
    re-baselining, followed by U and E re-verifying the held-out material. Each is drawn at the levels defaults,
    or moved by a weighted operator, but no engine reads it:
    - slot positions (`early`/`late`, flow `start`) and their operators MOVE, SWAP, REVERSE, ORDER_FLOW, ORDER_ALL;
    - shapes and fast-quorum cuts (`shapeWeights`, `fastQuorumChance`, operator CUT), recipient orders (`orderSeed`,
      operator RECIPIENTS), late fates (operator FATE);
    - probes (`probeChance`, the probe kind weights, operator PROBE), late replies (`lateReplyChance`, LATE_REPLY),
      scatter (`scatterChance`, `scatterParts`, SCATTER), local timeouts (`localTimeoutChance`, LOCAL_TIMEOUT);
    - adhoc options (`adhocOptions` RUN/DEFAULT), `slowKey`, `electorateCuts`, `minSlow`/`maxSlow`, and the
      composition weights (`comp*`, read only by the positions model);
    - Meta's PROBES, LATE_REPLIES, SCATTER, LOCAL_TIMEOUTS, SHAPES, FAST_QUORUM (they act only on the above).
    - Removable without a stream change (candidates for the review, not done): the explicit-only vocabulary that no
      tool writes now (slot `waves`, `relative`, `order=`, flow `aux` waves), and with them the remaining
      positions machinery in ScheduleDirector that only they and probes reach. One exception: `earlyOf`/`probeOf`
      also serve node faults targeting RECIPIENT under levels, so they need a levels replacement first, and that
      changes the stream.
  - Request **R25** (merge). **Checkpoint.**
- **2026-11-26 (earlier; steps 1-2 of nopos):** nopos + the defunct list (the user: "go"). Merged
  `directed-burntest` (1321c43e) into `track-A` (fast forward) and into `track-A-nopos` (8005565d). Gates at the
  start, all pass: Fingerprint Scenario 0eb4d766afcbc06c, schedule d9e28cb711a0ebee, known-schedule
  e4a9279f40bf810d, features 9e24dccecb6d47d8, features-positions 6f1f68dd6a84488e; heldout-unseen 4/4
  current=f53cf6b2fea46480; heldout2 `--no-positions` 22/22 combined 0ee429cb0a91b94f. Plan (one commit each, gates
  after the last): (1) crashEndsCoordination and relationGraph RANDOM (defunct); (2) the positions decision path and
  Delivery.POSITIONS, with the positions-only genes and vocabulary, Meta's positions draws, the extraction tools on
  positions texts, features-positions; (3) LEGACY_REVIEW_ROUND, legacy KnownDetections entries, legacyScheduleArgs'
  positions mapping (absent options -> "retired" error); (4) glossary/explainer regenerated (--tracked), notes,
  capability gaps. Progress: see the commits after 8005565d.
  - **crashEndsCoordination is not defunct** (`5f9462f0`). Removing it changed the schedule line: 9 of the 150
    schedule-guided runs, and a few features runs, though 440 random runs showed no difference. It stays, claimed on
    schedule-guided. Lesson: an insensitive perturbation over a few hundred random runs is not proof; the whole
    Fingerprint decides.
  - **Stream constraint (decision):** the levels defaults still draw the positions-era slot genes: slots' positions
    and shapes, probes, late replies, scatter, local timeouts, and the adhoc genes' options. Weighted mutation
    operators also touch them under levels (MOVE, SWAP, REVERSE, ORDER_*, RECIPIENTS, CUT, LATE_REPLY,
    LOCAL_TIMEOUT, PROBE). So removing them shifts the random stream, and with it every recorded genome, held-out
    ones included. They stay as inert vocabulary (`FeatureCoverage.INERT`). Removing them is a deliberate
    re-baselining, for the user. Removable without a stream change: what is drawn only when its chance is above 0
    and has no weighted operator: stances, selectors, relations (and relationGraph), windows.
  - Commit 2 (the positions decision path, selection and legacy): ScheduleDirector is abstract (RoundEngine is the
    engine), with the positions decide path and 21 members only it used removed (2,579 lines, from 3,273).
    Delivery has LEVELS only. A text without a `delivery LEVELS` line, `-schedule-delivery positions`, or a
    reproducer without `-schedule-delivery` is rejected with `Schedule.RETIRED_POSITIONS`. `legacyScheduleArgs`
    keeps only absent levels-defaults -> 1 (rejected as retired when parsed). LEGACY_REVIEW_ROUND and
    LEGACY_SCHEDULE are gone; KnownDetections.FINGERPRINT = SCENARIO. The features-positions corpora and line are
    gone. Gates at commit 2:
    - Fingerprint: **Scenario 3b97ed3b913d544d actions 3a0be3f98ab0b98b over 2987 lines** (was 0eb4d766afcbc06c over
      2989: the two legacy entries gone, as predicted); schedule d9e28cb711a0ebee, known-schedule e4a9279f40bf810d
      and features 9e24dccecb6d47d8 identical.
    - The five tests pass.
    - Held-out: unseen 4/4, current=f53cf6b2fea46480; heldout2 22/22, 0ee429cb0a91b94f.
  - **Session ended here for context.** Next, in order (commit each, Fingerprint after each):
    3. Remove stances, selectors, relations (with relationGraph, RANDOM and its 4 chances: DEFUNCT) and windows.
       They are drawn only when their chance is above 0, and RELATION and WINDOW weigh 0 unless enabled, so the
       schedule, known-schedule and held-out hashes should stay. Meta's STANCES, SELECTORS and RELATIONS draws go
       too: the features `meta` item then changes; say so. Move their FeatureCoverage INERT listings to removed.
    4. The extraction tools built on positions texts: Extraction, ScheduleExtract, OrderSensitivity, SearchWorkbench,
       Contrast/PrefixContrast's minimal-schedule positives, FaultBench `-seed-corpus`, and Relaxation's positions
       relaxations (keep the levels ones LevelsTest uses). Check first who calls them (DirectedBurnTest, LevelsTest).
    5. The gates after the last commit: Fingerprint; the five tests; `BurnTest -s 1`; explainer regenerated
       (`explainer/tools/examples.sh --tracked`, see explainer/README.md); both held-out scripts (commands as in
       the coordinator's message); the request.
  - **Capability gaps to revisit under levels** (positions-only mechanisms with past evidence of value; not
    re-implemented):
    - late replies and local timeouts (positions stage 2; with them the schedule director found two more faults:
      privileged-commit-fail-stable's legacy entry was found with late replies 0.3 and local timeouts 0.3);
    - slow replies and scattered late parts (adopted after bench/stack1-slowscatter, PLAN 6.6). Under levels,
      `slowChance` still acts through the shared slow-key draws (covered on the schedule line); scatter does not;
    - probes (a recovery's round reaching a chosen replica first, including probeFirstChance with relations).
    Under levels the nearest equivalents are the reply levels, the catch-up modes and anchors. Whether they reach
    the same states is a question for the review.
  - **PLAN's last positions-replaying commit (proposal):** `directed-burntest` at 1321c43e (the merge base of
    track-A-nopos's removal; on track-A-nopos, 5f9462f0, which adds only test-side FeatureCoverage changes).
- **2026-11-26: feature coverage** (the user: before removals and a simplification review, every live feature in at
  least one fingerprint). Test and measurement code only. Results "Feature coverage"; `bench/A-features/`.
  - `FeatureCoverage` (tool) and `FeatureCoverageTest`: every `Schedule.Options` field, every `ScenarioOptions` field
    not mirrored into it, each value of an enum or boolean field, and each of Meta's 20 draws is either claimed by an
    item or listed (UNCOVERED / DEFUNCT, with reasons). An item is a prefix of an existing line, or a corpus of the
    new features lines. Each claim is **checked by perturbation**: rerun the item with the field halved, reversed,
    flipped or moved to the next constant, and at least one run's decisions, actions, features, states or outcome
    must change. All 220 claims hold. The test fails on a new field or value that is not accounted for (shown with a
    dummy field) and on a claim that no longer holds.
  - New Fingerprint lines (the existing three identical): **`features combined 9e24dccecb6d47d8 actions
    5f69ae287e2a0619`** (1026 lines; 21 corpora plus `KnownDetections.CONFORMANCE`: 2 conformance-oracle violations),
    and **`features-positions combined 6f1f68dd6a84488e actions 75b703d1580b9473`** (458 lines, 9 corpora; goes with
    nopos). About 1,900 runs. Fingerprint's time is unchanged within noise (18-25s here).
  - Defunct candidates: `crashEndsCoordination` (both values behave alike in every run measured), `relationGraph=RANDOM`
    (nothing sets it) and the 4 chances read only under it. Uncovered: `awaitSourceWeights`, `electorateExcessWeights`
    (both insensitive wherever tried; possibly defunct), the CPU budget, `-schedule-params` text, the off values of the
    observers, and the liveness outcome.
  - The three tests and FeatureCoverageTest pass. Request R24. **Stopped: waiting for the user's direction.**
- **2026-11-26 (04:20 task): nopos prerequisites** (the coordinator; queue 35, `bench/A29-search-*` seed 71, found
  0/64 for recover-await-committed, propose-no-mark-unstable, privileged-multi-key, not-accept-precommitted).
  Merged `directed-burntest` (fast forward to `6e11c68a`). Results "Nopos prerequisites"; `bench/A-pmk/`.
  - recover-await-committed: A26-hard-c3 trial 0's printed reproducer (`-schedule-levels-defaults 3`, genome
    `-7591234820111947251`) **still detects** ("invariant", the same linearizability violation) and passes without
    its faults. Recorded as `KnownDetections.SCHEDULE_PINNED` (options `SCHEDULE_LEVELS_3`). A22-hard-c2 trial 0 is
    the same genome under generation 1 + c2 params (retired), so not needed.
  - privileged-multi-key's false-positive check: replaced under levels defaults 4 by two "passed" entries at keys 2
    in `SCHEDULE_DEFAULTS` (privileged-multi-key-fixed `1605306738312304014`: a fast quorum in one shard, the
    original class; privileged-multi-key `-161730783752288039`: a slow quorum). Found by reverting ChosenValues'
    shards to one replica's route (`bench/A-pmk/buggy-shards.diff`, not committed) and searching: 7s and 5s CPU.
    Both report "chosen" with the old oracle and "passed" with the current one (faults on and off). The legacy
    entry stays in ALL until nopos removes it.
  - Fingerprints: Scenario `0eb4d766afcbc06c` and schedule `d9e28cb711a0ebee actions a62c7930f3f08de3` identical;
    **known-schedule `4f830f8cd93dae6a` -> `e4a9279f40bf810d actions 026e1ef5a5f54e3f`** (3 entries added, 17
    lines). The three tests pass. A-nopos.md's prerequisites updated on `track-A-nopos` (`e6490a9d`, merging `track-A`). **Stopped: waiting for
    the user's direction on nopos.**
- **2026-11-26 (night, resumed): the coordinator's answers after R21** (merged 57e6183b): remove the off-by-default
  positions-era options used only by tests and old scripts; Meta only if it acts only under positions; then Part 2
  (clock advance), then track-A-nopos (prepared only). Merged `directed-burntest` (849e3c10, fast forward).
  - `c6f4b6f3`: blend and drawn aux positions removed. `7fea647c`: early recoveries (with their gene) and the
    generator's drawn start roles removed (the start-role gene stays: ScheduleExtract and Relaxation use it).
  - `4abd6692`: **a determinism bug fixed**: `RoundEngine.resolveLevels` iterated `cutOfRound` in identity-hash order
    and binds rounds to slots as it meets them, so under `-schedule-bind kind` a run could depend on identity hashes
    (DirectedBurnTest's bind-kind arm failed for genome -1680196965497303109 after `c6f4b6f3` shifted allocations;
    reproduced at `887aeaf3` with `-XX:hashCode=4`; 0 of 400 random genomes differ across hash modes, default
    binding or kind). Now in event order; Fingerprints identical.
  - Not removed: stances, selectors, relations: the extraction tools (ScheduleExtract, Relaxation, SearchWorkbench)
    still draw and score them, so they go with the positions vocabulary to track-A-nopos. Meta kept: it acts under
    levels (run-structure chances); parameters.md says what Meta and the run profiles each draw.
  - All commits: Fingerprints identical (Scenario, schedule, positions `d1c3c35082c56896`, known-schedule); the three
    tests, ExplainerSyncTest and LevelsTest pass (ExplainerSyncTest failed twice once, then passed twice unchanged:
    watch it).
  - Part 2 step 1 (`2c6e28fd` measurement, Results "Part 2, step 1"): **neither clock**: expiry against `now` is nil
    and TxnIds come from the scenario's logical clock; under levels TxnId order equals op order (positions: half of
    the INCREASING pairs invert), the INVERTED gene falls back twice as often. Step 2: TxnId skew built
    (`txnIdSkewWeights`, off) and screened: **NULL** on fast votes, MEDIUM, fast paths, both orders and Q6. No
    request. **Checkpoint 29.**
  - `track-A-nopos` (`e7b7deaf`, one commit on `track-A`): the plan for removing the positions model
    (`plans/tracks/A-nopos.md`: what goes, what stays, what is needed first, the order of steps). Nothing removed;
    for the user.
- **2026-11-26 (overnight): the cleanup pass, then clock advances** (the coordinator, 11-25 23:35; the user: "proceed
  with the cleanup pass overnight, and clock advances make sense as a feature"). Merged `directed-burntest`
  (`0116846d`, plans only). Results "The cleanup pass".
  - (a) `a1c156e8`: KnownDetections re-recorded under the current defaults (`SCHEDULE_DEFAULTS`, the defaults pinned
    as printed). New tool `Reproducers` (replays candidates under the defaults; `-nearby N` tries mutations of one
    that no longer detects). 12 TUNED faults have a reproducer; none yet: recover-await-committed (search
    `bench/A-repro-search` running), not-accept-precommitted, propose-no-mark-unstable (never found by the schedule
    director), privileged-multi-key and replica-execution (excluded from benches: intra-node / stalls).
    Fingerprint's Scenario baseline keeps hashing the old list (`KnownDetections.FINGERPRINT`); the new entries are a
    third line `known-schedule combined 4f830f8cd93dae6a`.
  - (b) `55f4f187`: the review round's legacy rules retired. `887aeaf3`: levels generations 1-2 retired
    (seeXWait, laterCoordinatorHeads, event orders 0/1, levelsCrashAfterSend, the crash at the send, no dead
    crashes); `-schedule-levels-defaults 1|2` still parse under positions (no-ops there, so every positions reproducer
    and KnownDetections' legacy entry replay), and are rejected under levels with a clear message. Both commits:
    Fingerprints identical (also generation 3 and positions), the three tests, ExplainerSyncTest, LevelsTest pass.
    Inventory and what is left in Results "The cleanup pass".
  - Fresh search for the missing ones (`bench/A-repro-search`, `run.sh`, seed 61, 2 x 600s each, ~1 CPU-hour):
    recover-await-committed, propose-no-mark-unstable, not-accept-precommitted all 0/2 (activated 14.4, 11.6, 0.2 per
    second). `BurnTest -s 1` unchanged (956/0/41/2/1).
  - (c) not started: the positions model stays on `track-A`; no `track-A-nopos` yet (see Results for its scope).
  - **Checkpoint 28: the cleanup pass's first part is ready to merge** (behaviour-preserving: all Fingerprints
    identical, so no controls needed; request R21). Part 2 not started.
  - **Next session:** (b) the remaining inventory rows marked "next?" (the off-by-default positions-era genes:
    confirm with the coordinator, they were other tracks' experiments), then (c), then **Part 2: clock advance per
    round event under levels** (design notes in Results "The cleanup pass", end).
- 2026-11-19: design written (below). A1 implemented: `92101543` (the binding mechanism, old binding still the
  default; Fingerprints identical), `0b212c1b` (the new binding as default; new schedule Fingerprint), `99db7d4f`
  (rounds bind in the order sent, a guard; per-gene kind stats; Fingerprints identical). Tests pass
  (`KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` 12 runs in total, randomly seeded), `BurnTest -s 1` unchanged,
  a short control smoke run clean. Measured with `Inventory`.
- **Main finding: A1 works as designed but changes gene usage by ~nothing** (slots not begun 6.42 -> 6.49 per run).
  The fast path's skipped Accept, which PLAN.md 6.7/6.9 named as the cause of dead slots, accounts for ~0.13 of 6.4
  dead slots per run. Dead slots come from crashes (2.8 per run, by design) and from flows that stop sending because
  another flow decided (2.95 per run), then recoveries that never take a ballot (0.74) or never start (0.28). See
  Results.
- Checkpoint 1 reached; the coordinator ran R1 (1) and (2) (`bench/A1-controls`, `bench/A1-quick`, at `23df5cba`) and
  deferred (3).
- 2026-11-19 (resumed): A2 done. `148b832b` (classification fix under `ORDER`: a recovery's ballot-less rounds are its
  own; nothing follows a CommitInvalidate; new Fingerprint), `af450d36` (direct starts, old start mode still the
  default; Fingerprints identical), `081170ae` (direct starts the default; new Fingerprint). Tests pass
  (`KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` 9 more runs), `BurnTest -s 1` unchanged, control
  smoke clean. Measured with `Inventory` (Results, "A2").
- Checkpoint 2 reached. R1 results (coordinator): `bench/A1-controls` clean (16 arms, 0/2 each, no inconclusive
  runs); `bench/A1-quick` the same as base2-quick (4/4, 4/4, 4/4, instability 3/4). R2 is queued at `b18c7507`.
- 2026-11-19 (resumed again): the coordinator's answers to the open questions, then A3.
  - `bfb13b29`: a crashed coordinator's coordination ends at its node (fidelity fix; new Fingerprint).
  - `e2be0948`: planned recoveries may start through MaybeRecover (a gene, 0.2 per recovery; new Fingerprint).
  - `e7639c56`: A3 adhoc flows, still off by default (Fingerprints identical).
  - `e664c646`: adhoc flows on by default (new Fingerprint).
  - `2dfa59c6`: an interleaving stat (Fingerprints identical).

  Tests pass (`KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` 10 more runs), `BurnTest -s 1`
  unchanged, control smoke clean (`bench/A3-ctl-smoke`).
- Checkpoint 3 reached. R2 (A2 at `b18c7507`): controls clean in both modes, no inconclusive runs; quick 4/4 on all
  four (instability 4/4, MTTD 49s). A1+A2 merged into `directed-burntest` (`040509ae`). R3 running.
- 2026-11-19 (resumed a third time): A3b.
  - Merged `directed-burntest` (`6ed9da2f`): Fingerprints as before the merge, tests pass.
  - `835925e1`: MaybeRecover share 0.1 (the coordinator's decision).
  - `9f9254bb`: A3b, scheduled progress log runs, a per-run chance drawn last, off by default (Fingerprints
    identical).

  Measured with `Inventory` and a control smoke run.
- **Checkpoint 4 reached: waiting for R4 (A3b's controls and quick runs) before any default change.**
- 2026-11-19, while R4 runs. Two items.
  - `3594561f`: the slow-mark fix Track D reported, plus a second bug the new test found (Fingerprints identical).
  - Profile of `CpuTime.nanos`: not material, so no change made. See Results, "Profile".
- 2026-11-19 (after the VM restart): behaviour-preserving speed-ups of `decide()`.
  - `e84ed2d9`: `ThroughputCheck`, a tool.
  - `0ede3f45`: the speed-ups.

  Fingerprints identical; decision hashes identical before and after over 7 option sets; tests pass. Throughput +8%
  at the defaults, +35% with `-schedule-progress-log 1`. See Results, "Speed-ups".
- 2026-11-20: the fetch gate (the user's request via the coordinator).
  - Merged `directed-burntest` (`07621fa7`, a fast forward: plans only).
  - `e2e73caf`: `-schedule-fetch-gate none|decided|disseminated`, default none (Fingerprints identical).

  Tests pass (`KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` twice). Main code is untouched, so
  `BurnTest -s 1` was not re-run. Measured with `Inventory`; the control smoke run is clean. See Design "Fetch gate"
  and Results "Fetch gate".
- Checkpoint 5 reached; the coordinator reviewed the gate. R5 is superseded by R6.
- 2026-11-20 (continued): the user's protocol-exploration defaults, to be measured as a stack afterwards.
  - `50e36132`: the fetch gate `disseminated` by default, and `decided` dropped. New schedule Fingerprint
    `5f6eb83c804dd6da`.
  - `b86370c3`: direct Recover and Invalidate starts (`-schedule-direct-recover`, `-schedule-direct-invalidate`,
    default 0). Fingerprints identical.
  - `7214e09b`: defaults 0.6 and 0.15. New schedule Fingerprint `88bc254b2c7a0f58 actions 674b2e3805500ea6`; Scenario
    unchanged.

  Tests pass (`KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` 3 times, including
  `testPerturbedSchedulesRun`). The control smoke run is clean (`bench/A-head2-ctl-smoke`). See Design "Direct Recover
  and Invalidate starts" and Results "New defaults".
- Checkpoint 6 reached. R6 (coordinator, at `13ab8a5b`): the quick configs went 4/4 on all four. The controls had 0
  detections but 2 inconclusive runs, both replica-execution-fixed directed, over the 2s CPU limit.
- 2026-11-20 (continued): the inconclusive runs diagnosed as a director artefact of the fetch gate's tail rule.
  - `fd5698da`: the fix, plus a test (`DirectedBurnTest.testFetchGateTailDoesNotStarve`). New schedule Fingerprint
    `a6980a651f7854fd actions 8b000ce8743241b1`; Scenario unchanged.

  Tests pass (`KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` 3 times). The smoke run is clean
  (`bench/A-tailfix-ctl-smoke`). See Results "R6's inconclusive runs".
- **Checkpoint 7 reached: waiting for R7 (R6's controls re-run at `fd5698da` or later), before stack2.**
- R7 clean (coordinator); merged into `directed-burntest` (`f59e2251`); stack2 running at bench-merge1.
- 2026-11-20 (continued): A7, antithetic orderings (the user's idea).
  - Merged `directed-burntest` (`5f6e60c5`; others' oracle code only).
  - `49d23e5f`: `Genome.mirror` (lineage step `a`), `-schedule-antithetic P` (default 0), the `Antithetic` tool, and
    Inventory `mirror` arms. Fingerprints identical.

  Tests pass (`KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` 3 times). Measured with Inventory and
  `Antithetic`; control smoke run with it on. See Design "A7" and Results "A7".
- **Checkpoint 8 reached: waiting for R8 (quick and hard configs, antithetic 1 against 0).**
- 2026-11-20 (resumed): the coordinator's stack2 result (TUNED mean P@600s 0.31 -> 0.21 against stack1-slowscatter,
  every resolvable config lower, none significant alone) and Track U's R1/R2 replays (DIRECT starts break 7 of 14
  routes, mostly by the start node). Asked to diagnose and design, not run.
  - `50ba265d`: `-schedule-start-at replica|witness` (default replica, so Fingerprints identical) and start-node
    relation stats. Tests pass; 4,000 control runs clean with `witness`.
  - Diagnosis in Results, "Stack2's drop". Request **R9** (below).
- **Checkpoint 9 reached: R9 designed (not run); R8 still queued.**
- 2026-11-23: R8 and R9 are on hold (the user's direction, via the coordinator). Task: model recovery placement with
  a role gene, then request its measurement.
  - `380ef991`: `-schedule-start-at role`, the `place=<role>:<index>` gene, the PLACEMENT mutation operator, and
    `ScheduleContext.witnesses` (from ProtocolModel). The default stays `replica`, so Fingerprints are identical.
  - Checks:
    - Tests pass (DirectedBurnTest 3 runs with fresh seeds; KnownDetectionsTest, DirectedHarnessTest).
    - `BurnTest -s 1` is unchanged (956/0/41/2/1).
    - Inventory with `role`: 4,000 control runs clean (`bench/A-startnode/inv3-role.txt`).
    - Control smoke with `role` (`bench/A-role-ctl-smoke`, the 8 @control configs, directed, liveness, 100s each): clean, 0 detections, no inconclusive runs.
  - Design in Design, "Recovery placement by role"; numbers in Results; request **R10** (replaces R9); regeneration
    sketch under Design.
- **Checkpoint 10 reached: waiting for R10.** R8 stays on hold until the coordinator says otherwise.
- 2026-11-23 (continued): the user's decisions on checkpoint 10. R10 was not queued; this round's changes join its
  candidate arm.
  - `485b7784` adds three features, all off by default (Fingerprints identical):
    - the entry point as a distribution conditioned on what the start node knows (NEITHER allowed for every entry
      point, at a low role weight);
    - the direct Invalidate's shard as a keyed gene (`-schedule-invalidate-scope shard`);
    - fetch chances by phase (`-schedule-fetch-gate phase`).
  - Checks:
    - Tests pass (DirectedBurnTest 3 runs with fresh seeds; KnownDetectionsTest, DirectedHarnessTest).
    - `BurnTest -s 1` is unchanged (956/0/41/2/1).
    - Inventory: `bench/A-startnode/inv4-set.txt` (keys 1) and `inv5-keys2.txt` (keys 2). Every run passed.
    - Control smoke with the whole set (`bench/A-set-ctl-smoke`, 8 @control configs, directed, liveness, 100s
      each): 7 clean.
      - replica-execution-fixed reported an "invariant" that was a NullPointerException in my start-node relation
        stat of `50ba265d`. A round of a flow with no transaction has no label, and `witnessed` dereferenced it.
      - The stat runs in every start mode, so the bug reached the default `replica` mode too. It is not merged
        anywhere (only `track-A` contains `50ba265d`).
      - Fixed in the commit after `485b7784` (Fingerprints identical). The reproducer now passes, and a re-run of
        replica-execution-fixed and control (`bench/A-set-ctl-smoke2`, 100s each) is clean. Tests re-run after the
        fix pass.
  - Design: "Recovery placement by role" (updated), "Direct Invalidate's shard", "Fetch chances by phase", and
    "Probability parameters" (the list the user asked for). R10 is updated (Requests).
- **Checkpoint 11 reached: R10 (the whole set against stack2) ready to queue.** R10 is running in queue 15, at
  `0f0c735b`.
- 2026-11-24: Track R's review round (`git show track-R:plans/tracks/R-review.md`, sections 1.3, 3.2). The user
  agreed to proposals 2, 3, 6, 7, 9, 10, 11 and 12. Not to start: 1 (keyed within-part order), 4, 5, 8.
  - **This session ended at the plan, because its context was long.** No code was written for this round. The
    plan, in order, is "R-review round: plan" under Design. Each step is behind an option with a legacy value:
    printed only when it differs, absent meaning legacy in `legacyScheduleArgs`, drawn last and only when enabled.
  - **Next session:** do the steps in the plan's order. After each, run Fingerprint, then commit and update these
    notes. Every Inventory and control smoke also runs at `-keys 2`.
- 2026-11-24 (resumed): the review round, under the user's new defaults policy (superior behaviour as default,
  legacy as option value; build each step at legacy with Fingerprints identical, flip all defaults in one final
  commit with R10's set). Steps so far, each Fingerprints identical:
  - `edc1ba94` step 1 (named constants, `-schedule-params name=value,...`).
  - `a2fc6523` step 2 (salts for the seeded draws; ADHOC_FLOW, FETCH_DRAW, PROGRESS_LOG_DRAW).
  - `6563c628` step 3 (`tailActionChance`; `-schedule-tail-keyed`).
  - `04526b5f` step 4 (`-schedule-start-gene`).
  - `73a375ba` step 5 (`-schedule-crash-node`), `a4a7fa0f` step 6 (`-schedule-slow-key`), `2a9254af` step 7
    (`-schedule-adhoc-options`), `b6fcf1c1` step 8 (`-schedule-electorate-cuts`), `43fbc646` step 9
    (`-schedule-per-shard`). Tests pass at legacy after step 9.
  - **`e02cb020`: the defaults flip** (R10's set plus the review round's, in one commit). New schedule Fingerprint
    `d910738ed5a038d7 actions 2d5816322f4187ac`; Scenario unchanged. `Fingerprint -schedule-args <legacy values>`
    replays the old `a6980a651f7854fd` exactly. Tests pass (DirectedBurnTest 3 times), `BurnTest -s 1` unchanged
    (956/0/41/2/1). Inventory: every new behaviour enacted at keys 1 and 2, 2,000 runs, all pass. Control smoke
    (8 @control configs x 35s, directed, liveness) clean at keys 1 and 2.
- 2026-11-24 (later): the user agreed to proposals 8 and 4 (design in Design, "Proposals 8 and 4"). In progress; see
  the commits after `18983ba9`.
  - `ebd4b304`: proposal 8 built at legacy (`-schedule-config`, default scenario). Fingerprints identical;
    DirectedBurnTest passes. Inventory with `schedule`, 500 control runs each at keys 1 and 2: all pass, every role
    enacted (NON_REPLICA void in 29% / 62% of runs: at keys 2 most nodes replicate something; NON_ELECTOR votes in
    12-14% of runs, as electorates shrink only in some).
  - QuorumAudit cherry-picked (`4dd4dafe`'s file). Baseline conjunction counts measured (Results, "Proposal 8").
  - `86e51703`: proposal 4 built at legacy (`-schedule-compositions`, default 0). Fingerprints identical;
    DirectedBurnTest passes. Inventory: all pass at keys 1 and 2.
  - **Not flipped, deliberately.** As built, compositions do not raise the conjunction rates (Results, "Proposal 4"),
    and the holds are mostly released by the liveness tail rather than kept (11.2 released per run, 2.4 kept). So 4
    does not yet do what it is meant to do, and it is not yet the "superior behaviour" the policy makes default.
    8 waits so that both flip together, as instructed.
  - **Next session, in order** (superseded 2026-11-25: see the next entry):
    1. Diagnose the hold releases. Suspects: replies waiting on dependencies, or `earlyOfRound` not yet set for the
       round. Count, at release, which of the cut's outside members have not sent and why (request delivered? the
       round's early part taken?). Then make holds keep. The release should be a last resort only.
    2. Reconsider reference sets as footprints. The audit measures actual voters (late parts included), and a
       footprint is the planned early part, so the excess relative to the footprint is not the excess the audit
       sees unless the hold keeps. Option: read V(X) from the rounds' `replied` sets at cut time.
    3. Re-measure with QuorumAudit (the screen in Results). Only then flip both in one commit: `-schedule-config schedule`, compositions 0.3. Print both always for the schedule
       director. `legacyScheduleArgs`: absent config means scenario, absent compositions means 0. Add both to
       `KnownDetections.LEGACY_REVIEW_ROUND`. Record the new Fingerprint.
    3. Re-run the three tests and BurnTest.
    4. QuorumAudit at keys 1 and 2 (the awk screen in Results). Then a control smoke at keys 1 and 2.
    5. Write the request: controls first, keys 1 and 2.
- **Checkpoint 12 reached: R11 written (Requests), waiting for it.** See "R-review round: as built".
- 2026-11-25: the coordinator's change of plan (the user's discussion). Proposal 4 is to be redesigned jointly with a
  new model of message interleaving (every pending message of earlier rounds delivered before, with or after a round,
  at protocol thresholds and by participant role); its catch-up at shared nodes is the same decision as 4's
  composition and hold. So 4 stays built at legacy (`-schedule-compositions 0`), and the hold steps 1-3 above are
  dropped. Its findings, as input to the joint design: Results, "Proposal 4: findings for the joint design".
  - `85e1759d`: **proposal 8 alone is the default** (`-schedule-config schedule`). New schedule Fingerprint
    `d1c3c35082c56896 actions 88b64e5705e60cbd`; Scenario unchanged (`0eb4d766afcbc06c`). `-schedule-args
    '-schedule-config scenario'` replays the old `d910738ed5a038d7 actions 2d5816322f4187ac` exactly.
  - Checks: the three tests pass (DirectedBurnTest 3 times, fresh seeds); `BurnTest -s 1` unchanged (956/0/41/2/1);
    control smoke (8 @control configs x 35s, directed, liveness, `-jobs 1`) clean at keys 1 and 2
    (`bench/A-config-ctl-smoke-k1`, `-k2`: 0/8 each, no run over budget, 313k and 277k runs).
- **Checkpoint 13 reached: R13 (proposal 8's controls, then quick) written (Requests), waiting for it.**
- R13 clean (coordinator: controls 32/32 clean at keys 1 and 2, quick 4/4 on all four). track-A `383b9e73` merged
  into `directed-burntest`. Track R's interleaving design (`track-R:plans/tracks/R-interleaving.md`) waits on the
  user; I implement it once answered.
- 2026-11-25: finding 6 / R's open question 9 (does state leak between runs in one JVM?). **No leak found. Finding 6
  was my mislabelled file. But a real reproducibility bug turned up and is fixed:** DirectedBurn's replay of a
  reproducer never applied `legacyScheduleArgs`.
  - `cceb36f7`: DirectedBurn `-genome` replays and SearchWorkbench subjects map missing options to their legacy
    values. Adds two tests (`DirectedBurnTest.testIsolatedFromEarlierRuns`, `testReproducersComplete`) and a tool,
    `IsolationCheck`. Fingerprints identical; the three tests pass (DirectedBurnTest twice).
  - Details: Results, "Run isolation and reproducer replay".
- **Checkpoint 14 reached.** No request. Waiting for the user's answers on the interleaving design.
- 2026-11-25 (continued): the coordinator merged `cceb36f7`. `0099fa9b`: `-genome` replays default to `-max-run-seconds
  30` (the coordinator's decision; Fingerprints identical).
- **The interleaving model (R's design, agreed by the user): implementing.** The design is in
  `git show track-R:plans/tracks/R-interleaving.md` (revised up to `940b77aa`). My digest, with the user's answers
  to questions 11-14 and my deviations, is under Design, "Interleaving model: implementation". The plan is R's
  section 12 (steps 0-9; step 10 is the cleanup pass, later). Each step is built at legacy with Fingerprints
  identical, then committed with notes. Then one final flip, then the request (controls first at keys 1 and 2,
  then quick and hard).
  - Step 0 (`de2b0c9e`): the director's TopologySorter, `-schedule-sources sorter`. Fingerprints identical when off.
    The three tests pass; `BurnTest -s 1` unchanged. Measured: Results, "Interleaving step 0".
  - R's QuorumAudit extensions cherry-picked cleanly (`60d6aec6`, `082215bf`).
  - Step 1 (`1959f3b9`): `Levels` and `Roles` as pure functions, plus `schedule/LevelsTest`, which DirectedHarnessTest
    also runs. R's 2.2 table matches exactly. Property test: `RecoveryTracker.inferFastPathDecision` agrees with
    `Levels.state` on random quorums of r recorded replies (rf 3-7, every electorate from r to n, all three fast
    paths), and the unknown interval is exact. `Sources` now reads its roles from `Roles` (the sorter's Fingerprint
    is unchanged). Fingerprints identical.
  - Step 2a (`c4aad8d7`): `decide0`'s prelude and tail extracted (also identical with progress-log 1 and
    compositions 0.5).
  - **Step 2 (`36b9a657`): `RoundEngine`**, under `-schedule-delivery levels`. Fingerprints identical. Tests pass.
    Control smoke clean at keys 1 and 2 (`bench/A-levels2-ctl-smoke`, `-k2`; 20s/15s per config).
    - The first smoke livelocked: 8/8 hit the step limit in a CheckStatus retry loop without clock advances. The
      fix throttles rounds repeated beyond `MAX_REPEATS` to the tail, as POSITIONS does.
    - Results: "Interleaving step 2".
  - **Step 3 (`37103924`): catch-up outside the cut.** Fingerprints identical. DirectedBurnTest passes. Control
    smoke clean at keys 1 (`bench/A-levels3-ctl-smoke`, 15s). Results: "Interleaving step 3".
    - Deviations: one weight vector per P's kind, the same for REMOTE, FULL and DRAIN (DRAIN always ALL), rather
      than R's [mode][kind][side][scope]. Replies stay immediate until step 4. No `cu.` overrides yet (step 8,
      with Extraction). LOCAL does nothing until compositions (step 5).
  - **Step 4 (see git log): reply levels.** Fingerprints identical. DirectedBurnTest passes. Control smoke clean
    at keys 1 (`bench/A-levels4-ctl-smoke`). Results: "Interleaving step 4".
  - **Step 5a (see git log): compositions,** as planned (Design, "Step 5 plan" (a)). Fingerprints identical.
    DirectedBurnTest passes. Control smoke clean at keys 1 (`bench/A-levels5-ctl-smoke`).
    - Inventory, 300 control runs at keys 1, all pass. Per run: P-first 2.4 requests and 0.46 replies; S-first
      4.2 (counted per event).
    - Tail releases fell again: waiter 5.6, unawaited 1.75, drain 5.0 per run, from 6.6/2.4/6.0 at step 4.
      BEGIN<PRE_ACCEPT compositions are drawn in about 30% of runs (SUSPECT_FAST enacted 2%, CONFIRM void 2%).
  - **Step 5b (`c51a368e`): the suspect feature** (Design, "Step 5b as built"), plus a fidelity fix to steps 2-5a:
    a node's request to itself is processed locally and is never a message, so cuts were one larger than their
    level, and Roles never counted a round's coordinator as a witness. Fingerprints identical. DirectedBurnTest and
    DirectedHarnessTest pass. Control smoke clean at keys 1 (`bench/A-levels5b-ctl-smoke`, 15s). Inventory 300 runs
    at keys 1 and 2, all pass (`bench/A-levels5b/`). Results: "Interleaving step 5b".
  - **Step 6a (`ed9632d7`): anchors for recoveries and coordinators** (Design, "Step 6 as built"), and the
    FALSE_SUSPECT dissent through Y's PreAccept. Also `Options.copy` now keeps the LEVELS and sorter options (it
    dropped them, so meta-randomised schedules fell back to POSITIONS). Fingerprints identical. Control smoke clean
    at keys 1 (`bench/A-levels6a-ctl-smoke`). Inventory 300 runs at keys 1 and 2 all pass (`bench/A-levels6/`).
  - **Step 6b (`8f39acf5`): crash points, node-fault anchors, heals, fetch anchors** (Design, "Step 6 as built").
    Fingerprints identical. Control smoke clean at keys 1 (`bench/A-levels6b-ctl-smoke`). Inventory 300 runs at
    keys 1 and 2 all pass.
  - **Step 7 (`09b496f4`): per shard** (Design, "Step 7 as built"). Fingerprints identical. Control smoke clean at
    keys 2 (`bench/A-levels7-ctl-smoke-k2`, 15s). Inventory 300 runs at keys 2 all pass (`bench/A-levels6/inv-k2-step7.txt`;
    per-shard genes drawn for 68 (round, shard) pairs per run). The three tests pass at `09b496f4`.
  - **Session ended here for context (2026-11-25, late).** Steps 0-7 are built, each at legacy (POSITIONS is the
    default, so Fingerprints are identical throughout). Nothing is flipped. No request is pending.
  - 2026-11-25 (continued, coordinator): R reviews steps 0-7, the deviations and the open questions, and will send a
    prioritised list. **Step 9's screen and the flip are on hold until then.** Step 8 goes ahead.
  - **Step 8a (`5e8ef3b0`): keys, explicit genes, operators** (Design, "Step 8 as built"). Fingerprints identical.
    LevelsTest (also run by DirectedHarnessTest) passes. Directed and guided control smokes clean at keys 1
    (`bench/A-levels8-guided-smoke`, 15s). Inventory 300 runs at keys 1 all pass.
  - **Step 8b (`f2c23c4c`): materialisation, Minimisation, Relaxation** (Design, "Step 8 as built"). Fingerprints
    identical; the three tests pass (DirectedBurnTest now 9, with `testLevelsMaterialised`); 48 more random genomes
    replay exactly; directed and guided control smokes clean at keys 1 (`bench/A-levels8b-ctl-smoke`, 10s).
  - **Step 8 is done except two items, deferred deliberately:** (i) transcription of a POSITIONS trace into LEVELS
    genes (R §11 step 3) needs an explicit cut-set gene (a level and rank cannot name an arbitrary set); it belongs
    to the cleanup pass (step 10). (ii) OrderSensitivity perturbs POSITIONS ranks; under LEVELS its analogue is
    Relaxation's `levels-order`/`levels-cuts`, so it is not ported.
  - **Waiting for R's review** (prioritised list via the coordinator) before step 9's screen and the flip.
  - Original plan for 8 (R §4.9, §12 step 8), kept for reference:
    1. Read `schedule/Mutations.java` (the operator framework) and `Extraction.java`, `Minimisation.java`,
       `Relaxation.java`, `OrderSensitivity.java` for how genes are materialised and mutated.
    2. Operators under LEVELS, each materialising a keyed draw into an explicit line first (`RoundEngine.genesOf`
       for `round <key> ...`, `anchorOf`/`Anchor.spec` for `anchor <label> <spec>`): CUT (level one step on the
       ladder, or the cut seed), MODE (mode or mode seed), ORDER (order seed), REPLY (one step), ANCHOR (kind or
       level one step, side, scope), SUSPECT (needs a new explicit per-flow line, e.g. `suspect <label> on|off|<variant>`;
       not yet in the text), FATE, WEIGHTS (Meta). LEVEL needs `cu.` overrides per (S, P, side, scope), which are
       not built: add them to `RoundGenes` (keyed draws in `catchUp`/`compose` read the override first).
    3. Extraction: from a run's trace, write explicit `round` lines (cut = the delivered-in-window set's level,
       fates) and `anchor` lines from actual starts; `cu.` from what was delivered between rounds.
    4. Check: a KnownDetections-style replay of extracted genomes (they replay the same decisions).
    Then step 9: QuorumAudit under `-schedule-delivery levels` (R §9.2, the awk screen in Results "Proposal 4"),
    Inventory, R's §9.4 pass marks; then the flip (`-schedule-delivery levels` default, legacy positions in
    `legacyScheduleArgs`, `KnownDetections` pins), the three tests, BurnTest, control smoke at keys 1 and 2, and the
    request (controls first at keys 1 and 2, then quick and hard).
  - (Superseded plan text follows.) **Step 2**, the engine skeleton under `delivery LEVELS` (R §12; resolution order §5; tail §6). Notes for
    it:
    - DirectedBurn builds `new ScheduleDirector(...)` and calls on it: `runOptions`, `redraws`, `attach(config)`,
      `sources`, `onDecide`, `localEvents`, `stats()`, `context()`.
    - Suggestion: a `RoundEngine extends ScheduleDirector` that overrides `decide`. Starts, crashes, flows, adhoc
      flows, the config genes and the stats are then shared, and the POSITIONS path stays untouched. Check that
      R's "separate engine" intent is met (POSITIONS code unchanged, its Fingerprint identical).
    - Run-level gene `delivery LEVELS|POSITIONS` in the text (absent = POSITIONS); option `-schedule-delivery`.
    - Per-slot tokens `cut=`, `ord=`, `fate=` under LEVELS only.
    - Pending set = sent, undelivered messages with fate DELIVER, with their age (the round event that first
      deferred them). The tail releases the oldest that a waiter needs; then timeouts; then unawaited; then the
      drain at the end.
- **Accidental sight (reported, as R did):** reading `RecoveryTracker.RecoveryShardTracker` for step 1, I saw a
  fault switch (`Faults.recoverCoordVoteWaitUsesRf`, RECOVER_COORD_VOTE_WAIT_USES_RF) in
  `fastPathReliesOnUnwitnessedCoordinatorVote`, and the test `RecoveryCoordVoteElectorateTest`. I used neither:
  `Levels` follows R's derivation and the non-fault `inferFastPathDecision`. I don't know whether that fault is
  held out.
  - **Coordinator (2026-11-25):** it is an UNSEEN fault (recover-coord-vote-wait-rf). Don't use it, and don't read
    `RecoveryCoordVoteElectorateTest`. When reading RecoveryTracker or similar files, filter out fault lines
    (`grep -v -i 'faults\.\|activatedIf\|h2_'`).
  - The call-stack inspection and the `RoundEngine extends ScheduleDirector` plan are accepted; R reviews the
    deviations. **Instruction: continue steps 2-9 and the flip without stopping at intermediate checkpoints**, unless
    a design question needs the user. Commit and update the notes after each step.
- 2026-11-24: R10's results (coordinator, at `0f0c735b`, `-jobs 2`, witness arm dropped). **Verdict under the rule
  fixed in advance: adopted (not worse), not an improvement.** Pooled 16 vs stack2's 15. Configs: 3 higher, 2 lower,
  4 equal. Controls clean; quick configs 4/4. See Results, "R10". The defaults were already flipped in `e02cb020`,
  on the coordinator's earlier instruction (b). If the user declines, the R10 part of that commit must be reverted:
  the defaults of start-at, invalidate-scope and fetch-gate, and their legacy mappings.
- 2026-11-24: R11's results (coordinator, at `6cc41288`). **Verdict: controls clean, so the defaults stay (policy);
  but by the rule stated in advance the bundle is not "not worse"**: the direction is lower on every measure, and
  significant on none. See Results, "R11". **Next: R12, single-option ablations (Requests).**
- **Main stack2-diagnosis finding (mechanism, control config):**
  - Direct starts put 26% of ballot-taking recoveries at replicas that nothing of the transaction had reached. The
    progress log put none there, as an entry needs a witness.
    - Progress-log starts: coordinator 22%, a PreAccept recipient 72%, a later-round recipient 6%.
    - Direct: coordinator 15%, PreAccept recipient 55%, later-round recipient 4%, unseen replica 26%.
    - `witness` restores the progress log's placement (24/71/4/0), and keeps direct starts' ballot rate (1.45 per run,
      against 1.32 with progress-log starts).
  - The entry point moved too. Under progress-log starts, every planned recovery went through MaybeRecover with
    retries until it took a ballot. Under direct starts, ballots split RECOVER 65%, PREPARE 15%, INVALIDATE 15%,
    MaybeRecover 4%.
  - Fault-site activations per run did not drop in stack2 (most configs equal or higher), so what is lost lies
    downstream of reaching the site.
- **Main A7 finding (mechanism):** with each flow's order kept, the mirror reverses only part of the pairs.
  - Cross-flow pairs of reflected positions: 38% (39% across transactions). All cross-flow position pairs: 27%.
    Enacted rounds: 12%.
  - What is reversed exactly is the interleaving *word* of each pair of unbounded flows, read backwards. Pairwise
    reversal of all parts is impossible for interleaved flows (simulated: about 1/3 for two free 5-element chains).
  - The mirror of a detecting genome detects far more often than a fresh run: 13% and 10%, i.e. 66x and 214x p, on
    stable-fast-ignore-promised and privileged-commit-fail-stable. The genome's other features carry much of a
    detection.
  - The mirrors of non-detecting genomes detect at 2.0x and 0.35x p (12 and 1 detections), which cannot be resolved.
- **Main fetch-gate finding:** `disseminated` removes the fetches that leak a decision before it has spread. At the
  defaults that is 0.053 such leaks per run -> 0; with `-schedule-progress-log 1`, 0.32 -> 0.002. It needed no gated
  tail fetch in 8,000 control runs, and no run was inconclusive. Its cost: a planned Waiting fetch is enacted in 20.6%
  of runs, against 37.0%. `decided` is worse than none: it defers fetches to the moment the decision is sent, where
  they race it, which triples the leaks before dissemination.
- **Main A3b finding:** with `-schedule-progress-log 1`, unplanned flows' parts proceed ahead of an enabled planned
  part in 90.5% of runs (110.8 per run), against 0.5% without. Each run costs about 2.4x the deliveries, 74 -> 174.
- **Main A3 finding:** the "unscheduled" category is gone (14.1 deliveries per run -> 0), but this barely changes
  interleaving. Adhoc parts proceed while a planned part could also proceed in only 0.7% of runs. Unplanned flows
  are *started* only by the liveness tail (progress log runs) or by clients' timers after the clock advances, that
  is, once the planned flows are done or blocked. Making those starts scheduled events (A3b, below) is what would
  interleave them.
- **2026-11-26: R's review (`track-R:plans/tracks/R-interleaving.md` section 14, list 14.6).** The coordinator's
  instruction: re-implement R's rules (not R's patch `bff2aecf`); four await the user (ONE as "one other" for cuts and
  reply levels; rule C, unawaited releases only when nothing else can happen; rule B, ALL 0.6 for superseded
  remainders; `suspectDeliverChance`). Do now, each measured with Inventory (tail share and dissent per run, keys 1
  and 2, against step 8 = HEAD `55950446`): the waiter definition with anchors first; renormalised inside levels; the
  early anchor fallback; key-aware coordinator anchors; the guard tests. Results: "R's review round (14.6)".
  - Rules are schedule options (`-schedule-params levelsShortWaiters=false,...`), default the new behaviour; text
    `levelsRules <4 values>` only when one differs (absent = new defaults: no LEVELS reproducers exist yet).
  - `98aabdaf` guard tests. `91ab8e28` waiter + rule D. `2052fb30` renormalised inside levels. `e0c25734` early
    anchor fallback (rule F). `c2a5b9d9` key-aware coordinator anchors. Fingerprints identical throughout; tests
    pass; control smoke under LEVELS clean at keys 1 and 2.
  - **Checkpoint 15 reached: these items are done. Waiting for the user's decisions** on R's four points (ONE as one
    other; rule C; rule B; `suspectDeliverChance`). Then rule E (reservations), step 9's screen, and the flip. No
    request is pending. Main finding: the tail share is 75.9% -> 69.8% (keys 2: 75.8% -> 69.2%), almost all from
    rule F. The waiter definition only relabels releases until rule C is decided.
  - Coordinator (2026-11-26): "when possible" is the intent for unrelated anchors. Keep 0.1 and keep counting the
    draws with no candidate (`levels anchor coordinator keys unrelated (none: any)`: 0.62 per run at keys 2).
- **2026-11-26 (continued): R's section 15 additions** (C-rr-4a's third mechanism; no user decision needed). Done in
  `e12c8790`: anchors on another transaction's recovery rounds (AC+/CM+, `anchorOtherChance` 0.1) and two recovery
  cut heads on Y's state (`recoveryYHeadWeights` 0.1/0.1). Results: "R's section 15". Fingerprints identical. Tests
  pass. Control smokes under LEVELS are clean at keys 1 and 2, after a fix the first smoke found.
  - Sighting: B's notes (`track-BC:plans/tracks/C-coverage.md`, line 71, read for the C-rr-4a command) name a fault
    switch next to C-rr-4a in a table. I did not read its site or its config.
  - **Checkpoint 16 reached.** No request. Still waiting for the user's decisions on R's four points.
- **2026-11-26 (continued): the user's decisions on R's points (i) and (ii)**, built in `3a4b51e0`. Results: "The user's
  decisions: ONE as one other, rule C".
  - (i) ONE means "one other" for cuts and reply levels; knowledge levels still count the sender. The user's
    condition is that delivery to a particular coordinator stays an explicit choice. Explicit head roles do that:
    - cut rank head roles (R 3.4/10) were not built before this. They are now: ANY, ELECTOR, NON_ELECTOR, X_COORD,
      P_COORD, WITNESS(latest P) and !WITNESS. All weights are nonzero, and each role is drawn wherever some member
      other than the sender has it;
    - catch-up top-up heads: ANY, X_COORD and Y_COORD.
  - (ii) Rule C: a message nobody waits for is released only when the positions tail has nothing to do. It has its
    own control smoke at keys 1 and 2, which is clean.
  - R's A2 (aux cuts without quorum levels) is built but off: it was not among the decisions. A3 (aux reply level
    ALL) is not built. Points (iii) (ALL 0.6 for superseded remainders) and (iv) (`suspectDeliverChance`) are still
    with the user.
  - **Checkpoint 17 reached.** No request.
- **2026-11-26 (continued): the user's decisions on (iii) and (iv)**, built in `17aefc32`. Results: "Superseded
  remainders and suspectDeliverChance".
  - (iii) Superseded remainders: NONE/DROP/ALL, with DROP depending on the kind (my values and reasons are in
    `plans/parameters.md`).
  - (iv) `suspectDeliverChance` 0.75.
  - **`plans/parameters.md` written (the user's request): the one reference for every parameter. Keep it current.**
  - **Next, in order** (the coordinator's instruction; commit after each; end at the flip's checkpoint with the
    request, or earlier for a design question):
    1. (Done: null result, see Results "Rule E".) Rule E (R 14.4): reserve X's pending PreAccepts to the electors chosen for the arranged dissent while Y is
       held. Release them, counted, if Y cannot start. Then re-measure the dissent.
    2. (Done: `DirectedBurnTest.testAnchorMutationsRun`; it fails with the section 15 bug reintroduced, twice of
       twice.) A test running LV_ANCHOR-mutated genomes in the engine, including other-transaction anchors (the gap behind
       the section 15 bug).
    **Session ended here for context (2026-11-26), at `df3b099f`: items 1-2 done, 3-4 to do.** The tools for item 3
    are `bench/A-review14/screen.sh` (tail and dissent lines from an Inventory file), `bench/A-review17/sum.awk`
    (recoveries, superseded and suspect-deliver counts), and `bench/A-review15/rr4a.sh` (C-rr-4a/4b; set `OUT=` and
    `SEED=`, run with `bash`). For the QuorumAudit screen, see Results "Proposal 4" (the awk screen) and R §9.2 and
    §9.4.
    3. Step 9's screen: QuorumAudit under levels (R §9.2), Inventory, R §9.4's pass marks, C-rr-4a/4b, and the aux
       rule (`levelsAuxNoQuorumCuts`) as an arm.
    4. The flip: `-schedule-delivery levels` the default; legacy `positions` in `legacyScheduleArgs` and the
       `KnownDetections` pins; the three tests, `BurnTest -s 1`, control smokes at keys 1 and 2; the request
       (controls first at keys 1 and 2, then quick and hard).
- **2026-11-27: step 9's screen done** (Results "Step 9's screen"; `bench/A-screen9/`). Pass marks: tail met
  (14.7%); INFERRED_FAST_PATH and per-shard mixed states reached by both models; **Q6 per CPU-hour -15 to -25%
  (not met)**; Q3, Q8 higher. Target-free: common voters seeing two PreAccepts in both orders 59% -> 16% of pairs;
  C-rr-4a 55 -> 22, C-rr-4b 34,001 -> 7,622, C-rr-3a 4,388 -> 437. Aux arm: no difference, kept off. The flip
  follows on the coordinator's instruction; A13's P@600s decides.
- **2026-11-27: the flip** (Results "The flip"): `-schedule-delivery levels` is the default, always printed;
  absent maps to `positions` in `legacyScheduleArgs`; `KnownDetections` pins positions. New schedule Fingerprint
  `e259a73de4bb7bd3 actions c0bcf70cbee8fa81` (`-schedule-delivery positions` gives the old `d1c3c35082c56896
  actions 88b64e5705e60cbd`); Scenario unchanged. Tests pass, `BurnTest -s 1` unchanged, control smokes clean at
  keys 1 and 2. `plans/parameters.md` updated.
- **2026-11-27 (continued): R §16 and the user's decisions** (witnessing replaced by MaxConflicts genes; concurrency
  by small first cuts, not new start modes; the coordinator's corrections). Nothing flipped. Commits `c92614dc`
  (options `seeXWait`, `laterCoordinatorHeads`, `pairTimestampChance`/`Weights`, overlap counters), `69b6d8bb`
  (`preAcceptCutWeights` with a NONE level), `fc07bee5` (audit/measurement, test, parameters.md). Fingerprints
  identical throughout. Yield and CONCURRENT were built once and removed before commit (the user's last decision).
  Results "Witnessing removed" and "Small first cuts"; request **R15**. Main finding: small first cuts leave both
  orders unchanged (17-19%) but raise Q6 by 35-55% and detect instability in 60s (1/1 each; levels 0/1).
- **2026-11-25 (continued): the third flip is prepared on branch `track-A-flip3` (`45aea9c6`, one commit on
  `bfac120a`)**, with its own notes entry and Results "The third flip". `-schedule-levels-defaults 3` = B2 + A2 + EO
  + W3 + dead crashes. New schedule Fingerprint `ef489b594700237f actions 3b2b97398b43149b`. Not on `track-A`.
  Checkpoint 26: the coordinator runs its controls and quick (R18).
  - R17 (`bench/A23-inst-*`, seed 53, 24 x 120s): W3+D 21/24, Q10+D 20/24, W3 22/24. The medium-path weight stays 0
    until the user decides.
  - Candidate 2 hard (`bench/A22-hard-c2`): 33/72, P@600s 0.45, against A11-hard 14/72, 0.19.
- **2026-11-25 (night, last): the fourth flip: MA25 is the default** (the coordinator, after R20: MA25's controls
  were clean at keys 1 and 2, and quick was 4/4 x4 in `bench/A28-quick`).
  - `-schedule-levels-defaults 4` = 3 + `preAcceptCutProfileWeights` 0.5/0.25/0.25 + `coordinatorAnchorProfileChance`
    0.25 (the `Schedule.Options` field defaults). `levelsDefaults(3)` turns both off. Absent still maps to 1, and
    KnownDetections stays pinned to 1.
  - Mutation arm for 3; javadoc, glossary `run-profiles`, example traces regenerated, parameters.md.
  - **New schedule Fingerprint `d9e28cb711a0ebee actions a62c7930f3f08de3`**; Scenario unchanged `0eb4d766afcbc06c`.
    `-schedule-levels-defaults 3` with R20's `-schedule-params` gives the same `d9e28cb711a0ebee`, so R20's results
    stand for it. `-schedule-levels-defaults 3` alone gives `ef489b594700237f`.
  - Checks: the three tests (DirectedBurnTest twice) and ExplainerSyncTest pass; `BurnTest -s 1` unchanged
    (956/0/41/2/1); control smokes clean (`bench/A-flip4-ctl-smoke-k1`, `-k2`: 0/8 each, all 8 not detected).
  - **Stopped here; the next direction comes from the user.**
- **2026-11-25 (night, later): `pairTimestampChance` screened** (the user's 11-24 direction: randomise whether a
  timestamp seen is higher or lower; Results "pairTimestampChance"; `bench/A-pairts/`). **It costs medium and fast
  paths, so I do not propose it for MA25.** At 0.25/0.5, control medium paths fall 208 -> 157/128 [378 -> 270/221],
  with MA25 276 -> 228/191. Fast paths fall 3.5 -> 2.1/1.8%, and so does the fast-vote share on medium-path-quorum.
  Both orders and Q6 are flat, and C-rr-3a rises 21-33% (two seeds). The gene can only add a higher timestamp
  (MaxConflicts injection), never remove one, so it cannot restore fast votes, whatever the weights. Nothing added
  to R20.
- **2026-11-25 (night, continued): the race removed** (`1e843276`, C's decision; Fingerprints `ef489b594700237f`; tests
  and ExplainerSyncTest pass; a parameters.md line records it). **R19 is back:** medium-path-quorum c3 7/16, B2h
  5/16, positions 1/16 at seed 52; pooled c3 9/24 against positions 5/24. So there is no detection deficit, and
  medium paths are an exploration question only. **What blocks the fast votes, measured** (QuorumAudit counter
  `coord medium reject:`; Results "What blocks the fast votes"; `bench/A-reject/`). Under c3 the extra rejects per
  medium-flagged decision (+0.18 at keys 1) come mostly from two sources:
  - a later TxnId whose PreAccept was sent before X's, i.e. TxnId order inverted against send order (twice
    positions' count);
  - rejects with no conflicting delivery first at the elector (+17%).

  Both point to timestamps (node clocks between events), not delivery order. That is consistent with the race's null
  result. No change proposed; a lever would be the clock's advance per round event (open question).
- **2026-11-25 (night): the per-elector PreAccept race, built and screened: NULL, fails its pass marks.** Option
  `preAcceptRaceWeights` (OFF/0.5/0.75/0.95/PER_PAIR per run, off by default; Fingerprints identical); text
  `levelsRace`, mutation arm, Minimisation step "no PreAccept race", glossary entry `race`. The tests and
  ExplainerSyncTest pass. Results "The per-elector PreAccept race"; `bench/A-race/`.
  - No profile moves the fast-vote share or medium paths on medium-path-quorum (15.8-16.7% against c3's 15.6%,
    positions 24.9%), and both orders falls 2-13pp.
  - So my diagnosis was wrong: the fast votes are not lost where two PreAccepts race at a node while both are
    pending.
  - Kept off; no request. MA25 (R20) stands alone. Next hypothesis (measure first): the votes are lost to
    timestamps the electors already hold (higher executeAts or TxnIds witnessed before T's PreAccept is sent). That
    points to how the clock advances between events under levels, not to the order.
- **2026-11-25 (late): merged `directed-burntest` again** (`6bf54678`, Track X's explainer; its trace hook and
  `Tracer.opened` kept). Added the glossary entry `run-profiles` for my options since f7e2c54f (`9cc0af84`);
  ExplainerSyncTest and the three tests pass; Fingerprints `ef489b594700237f` unchanged. **The per-elector PreAccept
  race is designed** (Design "Per-elector PreAccept race"; not built). It is one delivery hook that orders conflicting
  pending PreAccepts per node by a keyed draw with ρ = P(earlier-sent first), drawn per run from profiles
  OFF/0.5/0.75/0.95/PER_PAIR. It replaces PA<PA compositions and retires `pairTimestampChance`. Expected: medium-eligible
  splits up strongly, both orders up, Q6 roughly flat. Next: build it behind the option once the user agrees; R19 and
  R20 pending. **Rule from now on: a new option or category comes with its glossary entry in the same commit.**
- **2026-11-25 (evening): merged `directed-burntest`** (`5d62bdbe`, the coordinator's instruction: the third flip is
  in, f7e2c54f). `track-A` carries the defaults again; schedule Fingerprint `ef489b594700237f actions 3b2b97398b43149b`.
  R19 runs as queue 33 (`bench/A27-mpq-{c3,b2h,pos}`, seed 52).
- **2026-11-25 (evening): metarandomised first cuts and anchors** (the user: "if we're visiting fewer medium paths on
  one config, this is something we can metarandomise"). Two per-run keyed draws, both off by default (Fingerprints
  identical):
  - `preAcceptCutProfileWeights` PRIMARY/HALF/BASE draws the run's PreAccept first-cut profile: B2, B2h or
    `cutLevelWeights`;
  - `coordinatorAnchorProfileChance` (with `coordinatorAnchorProfileWeights`, default Q20) draws its coordinator
    anchor weights.

  Both are materialised in the text form (`levelsCuts`, `anchors`), so replays are exact; there is a mutation-test
  arm. Results "Metarandomised first cuts and anchors"; `bench/A-cutmix/`. **The cut mixture alone is small**
  (control medium paths +0-5%, Q6 -16%). **With the anchor profile in a quarter of runs (MA25), control's medium
  paths reach 95% of positions'** (276 [442] against 285 [466]; c3 208 [378]). Both orders falls 1.4pp, Q6 14%,
  C-rr-3a 6%. The control smoke is clean. **Checkpoint 27: R20 (controls, then quick, for MA25) requested.**
- **2026-11-25 (continued): medium-path-quorum's dip investigated** (the coordinator, 18:00; measurement first, on
  `track-A` with c3 as explicit parameters). Results "medium-path-quorum under c3"; `bench/A-mpq/`. **(1) The dip is
  not significant, and the levels arms are not independent evidence.** FaultBench's directed mode draws an
  open-loop genome stream per (loop seed, trial), so arms at seed 51 are paired: c2, c3, w0 and w10 detect the same
  two genomes (trial 0 run 141,215; trial 5 run 460,780; w0 ran out of budget at 453,886 runs in trial 5). So it is
  2 detections against positions' 4 at keys 1 (plus 0 against 1 at keys 2). Activation per run is equal (0.25 against 0.26).
  **(2) What levels reaches less often:** a medium-path proposal (MEDIUM taken -30% at keys 1, -39% at keys 2, in
  QuorumAudit on the config itself), because fewer medium-flagged coordinators get fast votes from a slow quorum of
  electors (15.6% against 24.9%). About half of the deficit comes from the levels model itself (L 19.6%), the
  other half from B2's small first cuts (15.8%); A2, EO, W3 and D do not change it. The good prefixes' shared
  post-activation feature that levels lacks most is the later transaction's recovery awaiting the earlier one's
  Accept (Contrast: 1.9% against 0.7% of runs). **(3) Biases of existing distributions screened** (cut heads
  ELECTOR, inside splitting levels, catch-up Q, reply levels, the QUORUM coordinator anchor): all null on the
  fast-vote share. The only lever is the PreAccept first-cut weights: B2h (halfway to `cutLevelWeights`) gives
  MEDIUM +3 to +11% and Q6 -15 to -22% at control (still 1.6-1.8x positions). That is weak, so I request a
  detection check with honest expectations (R19). Tool fix: `Contrast` keeps only the positives' features for
  generated runs (it ran out of heap at 10,000 runs). Fingerprints identical.
- **2026-11-25 (continued): the third flip prepared on branch `track-A-flip3`** (one commit on `bfac120a`; the
  coordinator's instruction after R17: W3+D 21/24, Q10+D 20/24 against W3 22/24, so dead crashes join as a fidelity
  fix; the medium-path weight stays 0 until the user decides).
  - `-schedule-levels-defaults 3` = B2 + A2 + EO + W3 + dead crashes. 2 is flip2's set; 1, the old levels.
  - New schedule Fingerprint `ef489b594700237f actions 3b2b97398b43149b`. 1, 2 and positions replay exactly.
  - Tests and BurnTest pass, and control smokes are clean at keys 1 and 2. Results "The third flip".
  - `track-A-flip2` is superseded, left as is. `track-A` itself stays at the old defaults.
  - **Checkpoint 26: waiting for the coordinator's controls and quick at the flip commit.**
- **2026-11-28 (continued): medium paths and dead crashes** (the coordinator: second candidate; queue 25 runs R16).
  `07ef9919`, both off by default (Fingerprints identical). Results "Medium paths and dead crashes"; `bench/A-medium/`.
  - **Medium paths:** the inside "electors to a slow quorum" level and a catch-up form were both null (X's votes are
    lost before its remainder is delivered), so I removed them. What works is a coordinator anchor on X's PreAccept
    delivered QUORUM, a seventh `coordinatorAnchorWeights` weight. At 0.1/0.2, MEDIUM taken goes 361 -> 447/574
    (positions 466) and both orders 49 -> 43/38%, with C-rr-3a -21/-36%: a trade-off for the user.
  - **Dead crashes** (`levelsCrashDeadAtLast`): a fidelity fix. Coordinator crashes go 3.6 -> 6.3 per run (positions
    6.5) and recovery crashes 0.43 -> 1.07 (1.08), with the QuorumAudit flat. I propose folding it into the candidate,
    pending instability. The control smoke of Q10+D is clean.
  - **Checkpoint 25: R17 (instability for W3+D and Q10+D) requested.**
- **2026-11-28 (continued): crash reply levels** (the coordinator's proposal after queue 24: instability at seed 52
  was P 8/12, A2 10/12, CS 6/12, EO 9/12, FC 4/12). `8089cddd`: option `crashReplyWeights`, off by default
  (Fingerprints identical). `levelsCrashAfterSend` is now its NONE-only alias and replays exactly. Results "Crash reply
  levels"; `bench/A-crashlv/`. **On B2+A2+EO, every weighting keeps FC's overlap and both orders (48-49%) and its
  C-rr-3a. It restores C-rr-4a (FC 25 -> 49-55; A2 42) and 4b (30,655 -> about 38,700; A2 36,855), and raises Q6
  (keys 2: 899 -> 940-1,003).** W3 (`0.1/0.1/0.1/0.4/0.1/0.2`) reproduces legacy's "crash after a quorum, next round
  dropped" count (1.97 against A2's 1.84 per run). The control smoke is clean. **Checkpoint 24: R16 (instability, W3
  and W2) requested.** The composition level for medium paths is noted, not built.
- **2026-11-28 (continued): two slippages explained** (measurement only, `1ab6fb55`; Results "Slippages: C-rr-4a/4b
  and medium paths"; `bench/A-rr4/`).
  - (1) **My guess was wrong.** No C-rr-4a/4b case comes from an X crashed at its PreAccept. The crash fix lowers
    4a, by removing "Commit dropped after an Accept quorum" (legacy slot 2). The keyed event order lowers 4b by
    22% and raises 4a.
  - (2) Medium paths are short because fewer coordinators get fast-path votes from a slow quorum of electors (11.8%
    -> 7.3% of medium-flagged decisions). The electorate and the fast-quorum shape are not the cause; what the
    coordinator hears before deciding matters less.
  - Sighting: a grep of `accord/coordinate` for `MEDIUM`/`hasMediumPathAccepted` printed one line naming a fault
    switch (`CoordinateTransaction.java:130`). I did not open its site or its config.
- **2026-11-28 (continued): the full candidate measured** (`a8ebbb1c`; Results "The full candidate"). **The second
  flip is prepared on branch `track-A-flip2` (`ad855e24`, one commit on top of `a8ebbb1c`)**, with its own notes
  entry ("The second flip"). It is not on `track-A`; it waits for the user's decision and queue 23. Checkpoint 23.
- **2026-11-28 (continued): crashes and order analysed** (the coordinator: analysis and proposals only; queue 22
  runs B2 + A2 at `c2782e40`). Counters for where a coordinator's crash lands against its PreAccept, QuorumAudit's
  overlapping pairs by common voters and which order, and a measurement option `levelsCrashAfterSend` (off). Results
  "Crashes and order"; `bench/A-crash-order/`. **(1) The crash binding is biased, not deliberate.** Under levels a
  crash at slot k fires as round k is sent and drops all of it, so slot 0 (1.6 per run) means X's PreAccept never
  goes out. Under positions the PreAccept is already on the wire and is delivered. Sending it first (the fix) brings
  disjoint pairs from 36% to 28.5% (positions 25%) and both orders from 31% to 45%, with Q6 +40%. **(2)** Among
  overlapping pairs with 3+ common voters, FIFO makes the earlier-sent PreAccept win everywhere more often than
  positions does (15-17% against 11.5%). The keyed event order (`levelsEventOrder=2`) brings that to positions'
  level, and both orders to 47-48%. What remains is pairs with 1-2 common voters, which are Q6's target. Nothing
  flipped; checkpoint 22, no request.
- **2026-11-28 (continued): anchor weights screened** (the coordinator: a bias on an existing parameter is within the
  user's preference; no default change). `QuorumAudit` now splits disjoint pairs by whether the first transaction's
  coordinator crashed at its PreAccept (measurement; `ScheduleDirector.coordinatorCrashedAt`). Results "Anchor
  weights"; `bench/A-anchors/`. **A2 (sent 0.6) brings both orders from 18% to 31%, and the disjointness not explained
  by crashes to positions' level (24%); Q6 per CPU-hour is flat, C-rr-3a/4b about double.** The rest of the gap is
  crashes at X's PreAccept (a third of A2's disjoint pairs) and the order within overlapping pairs (58-59% against
  78%). Nothing flipped; checkpoint 21, no request.
- **2026-11-28: the order-diversity gap diagnosed** (the coordinator's task of 11-24 23:25; measurement first, no
  default changes; R15 steps 1-2 running as queue 21). Commits `3c8c4347` (gap counters, option `levelsEventOrder`),
  `3437b326` (QuorumAudit overlap split, last-decider counters, option `levelsCatchUpOwn`, mutation test arm).
  Fingerprints identical; the three tests and LevelsTest pass; main code untouched (BurnTest not re-run). Results
  "The order-diversity gap"; `bench/A-gap/`. **Main finding: the gap is mostly pair overlap in time, not the order
  within overlapping pairs.** Under B2, 62% of conflicting pairs with common voters have disjoint PreAccept vote
  intervals (positions 25%), so they can only be seen in one order; among overlapping pairs both orders is 58%
  (positions 78%). Neither candidate closes it: the keyed event order (E1/E2) moves both orders by +1pp, own-transaction
  catch-up (C) by +5pp at a Q6 cost of -27%. Nothing flipped; no request. **Checkpoint 20 reached**: the user decides.
- **Checkpoint 19 reached: waiting for R15** (best arm B2 at `fc07bee5`). R14 results seen: controls clean at
  keys 1 and 2; quick 3/4 (instability 0/4).
- Checkpoint 18 (earlier): waiting for R14 (controls first, then quick, hard keys 1, hard keys 2; Requests). Not to
  be merged before R14's controls are clean. Open for the user: the screen's Q6/order-diversity loss (Open questions).

## Design

### The hold's fetch release and invalidation holders: semantics (2026-12-09 R74; written before coding)

The user's decision 2026-12-08 (4): build BC's two general proposals for not-accept-precommitted (B-rules.md "(c) with
Track A's hold and SPLIT") and judge them on the group; NOT BC's coupling of a SPLIT ballot fate with the release.
Both extend R56's hold (below); both off by default (no keyed draw is consulted, no count changes: Fingerprints
identical).
- **Release mode per hold** (option `holdReleaseWeights` MET / AFTER_FETCH, default 1/0; text `holdRelease`): drawn
  per hold of a planned recovery R, keyed by the levels seed and `hold:<R's label>:release` (no stream draw). MET is
  R56's release (R's BeginRecovery/BeginInvalidation reached the recipient r). **AFTER_FETCH:** the held request to r
  is released once **r's next fetch of the transaction is answered** after it was held: a reply delivered to r, at a
  call after the hold, in an AUX round (CheckStatus, FetchData, ...) of a Waiting or Home progress-log flow of the
  transaction run at r. R's rounds play no part: R's BeginRecovery may or may not have reached r (both the stale and
  BC's X case; nothing couples r with R's fates). Live while X is not complete; X complete -> unmet (rejoins the
  pending set). No fetch at r -> it stays held until true quiescence (R56's rule: the oldest held is released when
  nothing else can happen; the liveness tail, whose progress-log runs fetch, comes before that rule). Counted `hold
  drawn ... release AFTER_FETCH`, `hold released after fetch`.
- **Invalidation holders** (option `holdInvalidationChance`, default 0): drawn per hold, keyed `hold:<R's label>:inv`;
  if under it, the holder is **any flow of X other than R, planned or not, that has sent a BeginInvalidation** (its
  NotAccept and CommitInvalidate rounds: kinds AC and CM; a PA kind never matches), instead of X's coordinator or R's
  previous recovery. Matched at the round's event: the round's transaction is X, its flow is not R's, and the flow
  has a BEGIN_INVALIDATE round before it. Scope (rest / all) and release mode as for any hold. Counted `hold drawn
  invalidation <K> ...`, `hold held by invalidation <K>`.
- **Measured by failing-run rates** (Request R74): G6 + R56's hold (MH: holdChance 0.5, holdKindWeights 0.1/0.8/0.1),
  with the fetch release, with invalidation holders, with both, against G6, on the main keys-1 faults and the keys-2
  set (not-accept-precommitted's own rate is 0 in 14.6M so far; the group decides).

### The hold across a recovery: semantics (2026-12-04 R56; written before coding)

BC's second ingredient (B-rules.md "(c), round search"): a per-recipient **hold of an earlier flow's request across a
later flow's rounds**, so that it arrives stale (after the later ballot's promise) or late (after a fetch). General
form, per planned recovery R of X (option `holdChance`, 0 by default: nothing drawn or computed; Fingerprints
identical off):
- **Draw** (keyed by the levels seed and `hold:<R's label>`, no stream draw): with chance `holdChance` R carries a
  hold. Its **holder A**: X's coordinator flow, or, for R's index > 1, with chance 0.5 the previous recovery of X.
  Its **kind K** by `holdKindWeights` over PA (PreAccept), AC (Accept/NotAccept), CM (Commit/Stable/Read) (default
  0.2/0.6/0.2; BC's case is AC: a NotAccept). Its **scope**: the rest of each of A's K rounds (the recipients outside
  the round's cut), or, with chance `holdAllChance` (default 0.3), every recipient but A's own node (A then waits for
  its quorum until R's promises: its timeouts, G6, may fire).
- **Enacted** at the event of each of A's rounds of kind K: a request in scope to recipient r whose hold is live is
  deferred (fate DELIVER, outside any sequence) and marked held. **Live** while R has not crashed, X is not complete,
  and R's BeginRecovery/BeginInvalidation has not reached r, unless R has opened one and none of its requests to r is
  still in flight (r will never hear R: the hold ends unmet).
- **Release:** once R's round has reached r (met), the held request is delivered at the next decision, before every
  other liveness rule (counted `levels release hold met`); unmet, it rejoins the pending set as any deferred message.
  While live, no rule releases it (liveness, anchor, callback, composition, catch-up, older-first, superseded); at
  quiescence, when nothing else can happen, the oldest held one is released (counted `... hold quiescence`).
- **Counts:** `hold drawn <A> <K> <scope>`, `hold held <K>`, `hold released met/unmet/quiescence`.
- **Not built here:** X's hold until its fetch F is answered (BC's X row) and BC's NotAccept at b1 from an
  invalidation: the hold's release on another flow's reply side is the same mechanism with a different condition,
  left for after the screen. The Z values (below) reuse the hold with A = E's coordinator (PA) and the release on Z's
  PreAccept.

### The relation gene (R-coverage.md Part C): semantics (2026-12-04 R55; written before coding)

**Option and default.** Seven `Schedule.Options` floats, the weights of the non-NONE values (law-able, like any
float): `relLateBlindDecided`, `relLateBlindAccepted`, `relEarlyAboveDep` (built), and `relFocusChance` (R's tapered
tail, 0.15 in R's laws), `relContrast` (B10). All 0 by default: no gene is drawn, nothing is computed, Fingerprints
identical. Text `relations w1/w2/w3 focus contrast` (only if a weight > 0); explicit genes `relation <label> <k>
<VALUE>[/<spread>] <partner op>` (parsed, printed, override the draw; tools only). Absent = NONE (legacy).

**Unit.** One gene per (planned recovery flow R of X = R's op, key index k of X's plan keys), drawn when the engine
first needs an anchor (all genes of the run in one deterministic pass: flows in `schedule.flows` order, keys ascending),
keyed by the levels seed and `relation:<R's label>:<k>` (no stream draw: matched arms). Coordinators carry none.

**Weights per run.** NONE = 1 - sum, the non-NONE weights scaled down so NONE >= 0.2. Focus run (keyed
`relation:focus`, chance `relFocusChance`): one non-NONE value, drawn by the weights, takes 0.6, NONE 0.3, the others
share 0.1 (by weight). Contrast: for k > 0, if key k drew the same non-NONE value as an earlier key of the same R, with
chance `relContrast` it redraws with that value's weight removed (counted).

**Partner P (by order, key, kind).** Candidates: planned ops y != X whose plan keys contain X's key k and that
conflict with X (either is a write: `TxnId.witnesses` either way; reads never conflict, so blind writes add none
specially, they are writes); LATE values need y > X, EARLY values y < X (op order, which is issue order unless a
coordinator anchor or TxnIdSkew reorders TxnIds; RelationCensus checks the TxnId order achieved). A keyed unit
(`relation:<label>:<k>:partner`) picks among them in op order. No candidate: **void** (`relation void <VALUE> <why>`,
the gene NONE, never another value).

**Compilation (existing anchors plus the new points and head family).** New anchor points (`RELATION_ANCHORS`, the
gene's own vocabulary; OTHER_COORD_ANCHORS unchanged so its weights' text keeps parsing): Y/AC d QUORUM, Y/CM d ONE,
Y/CM d QUORUM_1, Y/CM d ALL (some shard, as levelMet's any-shard). New heads **H**: REACHED(T, phase) / UNREACHED(T,
phase) = the members a round of T's of that phase (PA = PreAccept; AC = an Accept at T's latest ballot; CM = a decision
round: Commit/Stable/Read/Apply; BR = a BeginRecovery/BeginInvalidation of T) has (not) been delivered to, from the
engine's round records (`Roles`), evaluated at the round's event; ranked first in the shard(s) holding key k (all
shards if unknown), before today's heads (anchor/Y/role heads still follow). A head with no member is counted empty.
- **LATE_BLIND_DECIDED(spread)** (B1; L = partner > X; spread keyed ONE 0.4 / SOME 0.3 / ALL 0.3): L's coordinator
  anchored at X/PA s NONE or X/PA d ONE (keyed coin); L's PreAccept (ballot 0) head UNREACHED(X, PA); R anchored at
  L/CM d ONE (ONE), QUORUM_1 (SOME), ALL (ALL); R's BeginRecovery head: ONE = exactly one member in REACHED(L, CM)
  (keyed among them) then UNREACHED(L, CM); SOME and ALL = REACHED(L, CM).
- **LATE_BLIND_ACCEPTED** (B3; L > X): L's coordinator and PreAccept head as above; R anchored at L/AC d QUORUM; L's
  Commit rounds (ballot 0) head UNREACHED(X, BR) (L's decision goes first outside R's Q); R's BeginRecovery head
  REACHED(L, AC) and not REACHED(L, CM). (L denied its fast quorum is left to the existing draws: if L goes fast, R's
  anchor is never met and falls back as today, counted.)
- **EARLY_ABOVE_DEP** (B4a; E = partner < X; X is the later transaction here): X's coordinator anchored at E/PA s NONE;
  E's PreAccept (ballot 0) head REACHED(X, PA) (E meets X first there: E's executeAt above t0(X), E's deps hold X); R
  anchored at E/AC d ONE or E/AC d QUORUM (keyed coin); R's BeginRecovery head REACHED(E, AC).
- **Not built (stop point, R's order):** EARLY_ABOVE_BLIND_DECIDES, EARLY_COMMITTED_BLIND (both need a third Z > L
  whose PreAccept reaches E's replicas before E's own late PreAccept: a per-recipient hold of E's request across Z's
  rounds, BC's second ingredient), BRIDGE (three transactions), PRIVILEGED_BLIND (coordinators are genome-level).
- **Sharing.** A flow has one anchor: R's anchor and a coordinator's anchor are set by the first gene (pass order)
  that names them; later genes keep only their heads (counted `relation anchor taken`). Anchors are always on an
  earlier op (L on X, X on E), so no cycles. A coordinator anchor set by a gene replaces its keyed draw; explicit
  anchor genes (text) still win.

**R56 addendum (the remaining values, as built at `6a7a48a5`).** A third transaction Z: keyed among the planned
ops that share X's key k and conflict as stated, in op order (EARLY_*: Z > X conflicting with E; BRIDGE: X < Z < L
conflicting with X and L); the partner pool keeps only partners that have one, else void (`... with a third`).
- **EARLY_ABOVE_BLIND_DECIDES** (C-rr-4b, then C-rec-8b) and **EARLY_COMMITTED_BLIND** (C-rr-3a): X's coordinator at
  E/PA s NONE, Z's at X/PA s NONE; a **relation hold**: E's PreAccept held to every recipient (but E's node) until
  Z's PreAccept has reached it (the hold's release generalised from "R's BeginRecovery" to any flow and kind); Z's
  PreAccept head UNREACHED(X, PA). So E's replicas see Z before E (E above t0(Z) > t0(X)) and, where X's PreAccept has
  not reached, lack X. DECIDES: R at E/AC d QUORUM, E's Commit head UNREACHED(X, BR), R's BR head REACHED(E, AC) and
  not decided; COMMITTED: R at E/CM d ONE, R's BR head exactly one of E's deciders.
- **BRIDGE** (B9): Z's coordinator at X/PA d ONE, L's at Z/PA d ONE; Z's PreAccept head REACHED(X, PA); L's
  [REACHED(Z, PA) and UNREACHED(X, PA), then UNREACHED(X, PA)]; R at L/CM d ONE, R's BR head REACHED(L, CM).
- **PRIVILEGED_BLIND** (B6): L's coordinator at X/PA s NONE; X's PreAccept head: every member but L's coordinator
  (known from the start), so L's coordinator's own vote lacks X; R at L/PA d ONE, R's BR head REACHED(L, PA); whether
  L's TxnId is privileged is counted at R's round (void-like on unprivileged configs; the census decides).
- Explicit genes: `relation <label> <k> <VALUE>[/<spread>] T<p> [T<z>]`.

**Record.** `RoundEngine.relationRequests()`: per gene (R's label, X's op, k, key, value, spread, partner op, void
reason or null, anchor and heads as set); counts `relation request/void/anchor/head ...` for the coverage report.
RelationCensus (R) maps requests to recoveries for requested-vs-achieved.

**As built (R55, decisions taken without the coordinator):** (1) "R's priority order" read as Part C's table order
(which is also the weights' order). (2) Order is op order at generation (TxnIds are not issued yet); the anchors keep
it (L starts after X's PreAccept is sent), TxnIdSkew may still invert it: RelationCensus should report the TxnId order
achieved. (3) Beyond R's table, R's BeginRecovery gets a head in LATE_BLIND_ACCEPTED (REACHED(L,AC) and not
REACHED(L,CM)) and EARLY_ABOVE_DEP (REACHED(E,AC)), the same family, so R's quorum holds the relation's replicas.
(4) UNREACHED(R, BR) on a flow is approximated by UNREACHED(X, BR) (any recovery of X's BeginRecovery/Invalidation).
(5) The partner's anchors are in some shard (levelMet's any-shard), not the key's shard: the partner's shards are
unknown when R's anchor resolves. (6) Heads are evaluated at the round's event: E/PA REACHED(X,PA) is empty when E's
event opens before X's PreAccept is delivered (~12% of its runs). (7) The new points are the gene's own vocabulary;
OTHER_COORD_ANCHORS unchanged (appending them there changes its weights' length; a proposal for generation 7).

### Fate structure per coordinator flow, and blind writes: semantics (2026-12-03 R52; written before coding)

**What a recipient's fate is under SEQUENCE + TOTAL (today).** A round R (key `<flow>/<kind>#<n>`, e.g.
`T0.REC1/BR#0`) draws its genes keyed by the levels seed and its key: the cut level and cut seed (u+1, u+4), the rest
fate (u+3: DELIVER / DROP / FAIL), the delivery sequence (u+15.., 0-2 intermediate segments with reach levels and slot
u's, then the rest's slot u), slow level (u+14), reply fate (u+11), timeout (u+12/13), and per-shard genes (u+10).
Per recipient n of R, its **fate** is its place in that plan: CUT (delivered at R's event: ranked by the cut seed
among R's members, heads first, top-k by the cut level per shard), SEGMENT i (delivered at segment i's slot: the next
ranked recipients until the shard's reach meets segment i's level), or REST (at the rest's slot, R's rest fate:
DELIVER, DROP = lost then, the sender times out later, FAIL = the sender is told then). So a recipient's fate is a
function of (cut level, cut seed, sequence, rest fate) and its rank; every round draws these afresh (FRESH).

**The modes (option `fateModeShares`-like fields `fateSharedShare`, `fateFinalShare`; FRESH = the remainder; 0/0, the
default: every flow FRESH, nothing changes).** Each planned flow (coordinator, recovery and their invalidations: all
rounds whose key has the flow's label) draws its mode once, keyed by the levels seed and its label (no stream draw):
- **FRESH**: as today.
- **SHARED**: every round of the flow draws its genes with the flow's key `<flow>/*` instead of its own: the same cut
  seed (so the same rank of recipients: the same replicas are first and last in every round), the same rest fate,
  the same sequence (segment levels and slot u's), cut level (FAST only where the kind allows it: other kinds pick
  from their own weights with the same uniform, so levels agree where the weights do), slow level, reply fate and
  timeout class. Per recipient this is one total fate reused by all the flow's rounds: e.g. with rest DROP, the
  lowest-ranked replicas miss the whole recovery (BC's recommendation 1, a per-flow absence); with rest DELIVER and a
  late segment, a replica hears every round of the flow late.
- **FINAL**: the flow's decision rounds (kinds COMMIT and APPLY: Commit, Stable, Read, CommitInvalidate, Apply) draw
  with `<flow>/final`, so each recipient has one fate for the flow's outcome (it learns the decision promptly, late, or
  never from this flow, in every decision round alike); the intervening rounds (PreAccept, Accept, NotAccept,
  BeginRecover/BeginInvalidate, others) draw FRESH per round.
- Explicit round lines (mutations' materialisations) keep their own genes; materialising draws with the effective key,
  so it does not change a round. Unplanned and tail rounds (keys without a planned flow's label) are FRESH.
- Shares: per run by `laws` (e.g. `fateSharedShare:0.1/0.35/0.6+fateFinalShare:0.1/0.3/0.5`, the user: substantial mass
  on the first two); if the two exceed 1 they are scaled to sum 1. Recorded in the schedule's text (`fateModes s f`).

**Blind writes (option `-blind-writes v | lo/hi | lo/mode/hi`, ScenarioOptions; absent: none).** Per genome a share b
drawn from the law, then each write transaction is blind with chance b; both from a stream of their own (seeded from
the genome's seed), so turning the option on changes nothing else in the genome (matched comparisons). A blind write
reads nothing (its `ListRead` has no keys: `read().keys()` is empty, and so does not intersect the written keys) and
returns no values; its update appends its value to each key's list **at apply** on each replica (the replica's current
list for the key, which Accord's per-key execution order makes the same at every replica), instead of the coordinator
computing the new list from read data. The list store's strict-prefix merge and the verifier see ordinary append
histories, so a replica that applies a blind write without an earlier conflicting write produces a divergent list, a
genuine failure. Reapplying the same write (same executeAt) is a no-op. Caveat to check: bootstrap/epoch-change runs
(data fetched while writes apply); measured on the epoch controls before requesting screens.

### Meta-randomisation by per-parameter laws: proposal (2026-12-02 R49; the user's (c); BUILT R51 as `Laws`, see Status R51)

**Today.** Two separate per-run draws: (i) `Meta` (at `metaChance`, 0 by default): a selection model (DEFAULTS /
COINS / SUBSET / GROUPS) switches 11 features on or off; an on feature's chance is U[0.25, 1] (FEW, CORE), 1 (RUN),
or default x 2^U[-2, 2] (CATEGORY, fates); (ii) `crashModel=RUN`'s own laws (triangular) for the two crash chances,
drawn after Meta and overriding Meta's CRASH / RECOVERY_CRASH draws (so the two do not compose today).

**Proposal: one mechanism, a law per parameter.** A `Law` value: triangular `lo/mode/hi` (inverse CDF of one keyed
uniform; mean (lo + mode + hi)/3; density tapering linearly to zero at both ends; `lo/hi` alone = flat, `v` = fixed),
written in options as e.g. `coordCrashLaw=0.3/0.6/0.9`. Every meta-randomisable parameter is a `Feature` with its law,
its off value (0, or base for CORE) and its group. **Every run** draws each feature's value from its law (what RUN
does for crashes today: the per-run draw is the default, not an opt-in); at `metaChance` a selection model further
switches features off (the swarm layer, unchanged). Draws in a fixed order at the run's start, new features appended
last (earlier draws unchanged, as CROSS_RECOVERY was added); the drawn values go into the schedule's text (the `meta`
line, as `crashRates` now), so texts replay without the laws; genomes replay at their generation's defaults.
Proposed laws (means first; to be screened one family at a time, marks fixed in advance; rates measured, not assumed):
| parameter | today | proposed law (mean) |
|---|---|---|
| coordinator crash chance | RUN tri 0/0.25/0.9 (0.38) | **0.3/0.6/0.9 (0.60)** (R49, built as coordCrashMin/Mode/Max) |
| first-recovery crash chance | RUN tri 0/0.02/0.3 (0.11) | **0/0.015/0.27 (0.095)**: ~0.14 recovery crashes per run at -ops 1-2 (R49) |
| successive recovery decay | U[0, 0.8] (0.4) | 0/0.4/0.8 (0.4) |
| recSameNodeChance | gen-6 plan U[0, 0.2] | 0/0.1/0.2 (0.1) |
| competing / second recovery chance | 0.3; Meta CORE U[0.25, 1] | 0.05/0.3/0.7 (0.35) each |
| waitingChance, localTimeoutChance, healChance | base; Meta FEW U[0.25, 1] | 0/base/min(1, 3 base) (4/3 base) |
| fate weights DROP, FAIL (DELIVER fixed, then normalised) | 0.3, 0.25; Meta CATEGORY x2^U[-2,2] | x 2^tri(-2/0/2) (log-scale, median the default) |
| MAYBE_RECOVER entry weight (gen-6 plan) | - | 0/0.15/0.3 |
| topology (rf weights, electorate chance; R48) | fixed N line | later: the N line's mixture as the mean, e.g. electorates 0.3/0.5/0.7 (a tuning note, not proposed now) |
Costs: a few uniforms per run (negligible CPU). Risk: a wider law may dilute the default's good region; each family
is screened against its fixed default by RarePanel per CPU-h and ActivationRates on the hard set, marks fixed first.
Order: in the generation-6 re-baselining as structure (the `Law` type, the crash laws moved into Meta's CRASH and
RECOVERY_CRASH features, RUN's separate draw removed); the other rows after it, one screen each.

### TOTAL as the sole fate model, the tail after the schedule, crashes and Home runs: plan (2026-12-01; for the user's agreement, nothing defaulted)

**Principle.** Every message's fate and time are part of its round's plan, drawn (keyed) when the round opens: a cut
at the event, 0-2 further cuts at slots, and the rest's fate (DELIVER / DROP / FAIL) at its own slot; a DROP's
timeout at its drawn number of events. Nothing releases a planned message early because something waits for it;
when nothing scheduled can proceed the clocks jump to the next scheduled slot (`idle=JUMP`); the liveness tail acts
only once no scheduled slot remains, and its actions are the protocol's own liveness (timeouts, Home and Waiting
progress log runs, local timeouts). R44b shows that the cost R43 measured was idle time spent in the tail, and that
with the jump TOTAL costs nothing over RULES (TJ ~ J ~ better than S4bO on tail actions and decisions).

**New-generation defaults (proposed; one re-baselining; the generation is 6, as R35's generation-6 plan was never applied):** late=SEQUENCE, seqFate=TOTAL, idle=JUMP,
seqClock=EVENTS, crashModel=RUN (coordCrashMax 0.6 or 0.8), homeRuns=TAIL (GENES retired), the S4bO set otherwise.
Texts of generation <= 6 replay at the last commit before it (as generation 5's RETIRED message).

**ROUND's and RULES's mechanisms: retired, kept, or re-expressed.**
| mechanism | now | plan |
|---|---|---|
| late=ROUND (one fate per round's late part, released in blocks) | default | **retired** (SEQUENCE's segments express its timing per round) |
| catch-up levels (later events top up earlier rounds' reach) | ROUND only (mode NONE under SEQUENCE) | **retired**; its effect is a further-cut segment of the earlier round |
| composition (P-first at a later round's cut members) | ROUND only | **re-expressed**: a segment firing at an event is placed before that event's cut (keyed `placeBeforeChance`), already the case; nothing else |
| superseded remainders (ROUND's LINGER/DROP/DELIVER in catch-up) | ROUND only | **retired** (see restSupersededDrop) |
| anchor rule D, waiter rule, callback rule (early releases) | RULES | **retired** (TOTAL); anchors stay as start conditions with their fallbacks, which under JUMP come only after the jump |
| earliest due at quiescence, after the tail | both | **replaced** by idle=JUMP (before fallbacks and the tail) |
| seqClock=TAIL (tail decisions as slot ticks) | option | **retired** (no effect once the tail runs only after the schedule; R44a EJ = TJ) |
| drain at the work's end | both | **kept** (slots past the end: the plan's late arrivals) |
| restSupersededDrop (a rest drops at its slot if its flow moved on) | S4bO 0.6 | **re-expressed as a fate value** drawn at the open, `DELIVER_UNLESS_SUPERSEDED` (a conditional fate, evaluated at the slot, keyed as now); screen against plain fates and against retiring it |
| seqOlderFirst (earlier rounds' held requests to a later round's cut delivered first) | S4bO 0.75 | **retired as a release**; if the order matters (both orders), re-express as a slot rule: a segment may be drawn *anchored* to a later event of the same transaction (below) |
| suspectDeliver (an elector's DROP/FAIL turned DELIVER when a suspect recovery is planned) | generation | **kept** (decided at generation, a fate bias) |
| reply sequences (deferred replies' one rest segment) | SEQUENCE | **kept**, and given the same shape as requests' (a cut by reply level, 0-1 further cut, the rest's fate) |
| G6 coordinator timeouts (DROP's timeout after drawn events) | some runs | **kept, in every run** (a dropped request's timeout is part of the plan; R44b: the jump fires them as scheduled) |
| lateHorizonPerFlow (10, measured at 4-15 operations) | SEQUENCE | **re-measure at -ops 1-2**; under JUMP a too-long horizon only reorders (late slots fire after the rest), it no longer idles |

**Biasing fates towards interesting ones (as placement does for recoveries).** All drawn at the round's open, keyed,
and meta-randomisable (Meta can draw each parameter per run):
1. *Per-run fate laws:* rest-fate weights from a Dirichlet around the current 0.45/0.3/0.25 (some runs lose much,
   some nothing); segment count weights; slot law u, u^2 (early) or sqrt u (late).
2. *Role-conditioned fates:* the rest's fate per recipient role, not per round: roles as placement's (X's and Y's
   coordinators, common voters of X and Y, X's fast-path electors, NEITHER), so that e.g. Y's PreAccept reaches the
   common voters late while X's Commit is dropped to them (the both-orders and minimal-knowledge situations the
   RarePanel counts). Weights per (round kind x role), with a neutral default equal to today's.
3. *Anchored slots:* a segment's slot drawn relative to another planned round's event (e.g. "just after Y's
   PreAccept event", "just before X's recovery starts") instead of uniform over the horizon, at a keyed chance; this
   is how cross-transaction orders become deliberate rather than accidental. A segment anchored to a round never
   sent falls back to its uniform slot.
4. *Recovery-aware drops:* with a planned recovery, X's Commit/Stable/Apply rests drop at a higher chance to its
   would-be quorum (recovery from minimal knowledge), as suspectDeliver does for PreAccept.
Each is an option, screened at -ops 1-2 by RarePanel rates and QuorumAudit, marks fixed in advance; the best become
defaults in one later re-baselining.

**Crashes (built: crashModel=RUN per transaction).** Default in the new generation with coordCrashMax 0.6 (0.55 crashes per
run at -ops 1-2) or 0.8 (0.68), recoveries ~0.1 per run; Meta draws coordCrashMax, recCrashMin, recCrashPerDoubling,
recoveryCrashDecay.

**Home runs.** Retire homeRuns=GENES (options homeRunChance, homeRunSpread, homeRunMax, homeProtocolShare) with the
re-baselining. Planned recoveries keep the MAYBE_RECOVER entry (HomeState.runHome's path: MaybeRecover with the node's
progress token); Meta draws its weight per run (e.g. U[0, 0.3] for a WITNESS start node, half that otherwise). The
tail's Home runs stay as the protocol's backstop; half of them finish transactions decided but not applied (R44 (2)),
which the jump and G6 timeouts in every run reduce without new recoveries.

**Order of work after agreement:** (a) G6 in every run and `DELIVER_UNLESS_SUPERSEDED` / seqOlderFirst-retired arms
(screen, -ops 1-2); (b) the generation 6 re-baselining (defaults, retirements, KnownDetections, Fingerprints); (c) the
fate biases 1-4, one screen each.

### Planned tail-like actions: design note (2026-12-01 R47; no code; for the case that queue 52 shows the jump costs detections)

**What S4bO's tail did while messages were still held** (R44b, per run at -ops 1-2, keys 1): 4.30 of 5.45 tail
decisions were taken with a segment still holding messages: progress log runs 1.16 (Home runs, some starting
recoveries: 0.44 tail recoveries per run in all), awaited-reply timeouts 0.55, crashed-coordinator timeouts 1.32, the
rest local timeouts and throttled releases. Under idle=JUMP these wait until no scheduled slot remains, and the
rates that need a recovery or timeout racing late messages fall (TJ: C-rec-8c 0.71x, RA F5 0.88x, F6 0.89x,
C-stbl-c 0.92x). The aim: the same kinds of action, but each a deliberate, keyed gene at a slot of the slot clock,
so the jump and the tail-after-the-schedule rule stay, and the races are planned rather than idle fill.

**1. Slow-reply timeouts (G6 generalised from loss to slowness).** Per round with awaited replies (coordinator and
recovery rounds, Await/WaitOnCommit, CheckStatus, fetches), a keyed gene (round key, salt `to`): with chance p_slow
(per run, Meta-drawn, e.g. triangular [0, 0.5]) the round's sender times out at slot s = its event + 1 + floor(u x
remaining horizon), if a reply it awaits is still outstanding, whatever that reply's fate (held or dropped); counted
fired / no-op (all replies in). Text: round token `to=SLOT:<u>` beside today's `to=EVENTS:<n>`; a DROP keeps its G6
timeout. This is the protocol's own behaviour (timeouts fire on slowness), and it makes "a coordinator gives up
before late replies arrive" a planned event.

**2. Crashed-coordinator timeouts at slots.** When a crash fires, each callback its flow still awaits draws (keyed by
the flow's label and the callback's kind) a slot offset over the next few slots, at which the reply times out, so
that clients and waiting replicas learn to ask elsewhere at a planned time instead of as the tail's first act. With
the jump this keeps their order relative to held segments a drawn one (before, between or after them).

**3. Starts at slots (Home-run-like recoveries while messages are in flight).** No separate stream (homeRuns=GENES
retires): planned recoveries (and Waiting fetches) get a further anchor kind, `SLOT:<u>`, a start at a drawn slot of
the slot clock rather than at a round's level, drawn at a share of the recovery anchor weights (Meta-drawn). With
MAYBE_RECOVER among the entry points this is what a Home run did (MaybeRecover with the node's progress token), and
with recSameNodeChance a later recovery may retry at the earlier one's node, as a progress log does.

**Ordering and bounds.** All three are slots of one clock: the jump advances to the earliest of segments, G6 and
slow-reply timeouts, crash timeouts and slot-anchored starts (ties keyed); each gene fires at most once; the tail
still acts only when none remains. Generation only adds genes; explicit texts carry them.

**Measurement when built (marks to be fixed then):** arms B and B + each family at -ops 1-2; tail decisions with
segments held stay 0; the planned counterparts (timeouts fired while a reply was held; crash timeouts before the
last segment; slot starts while segments held) approach S4bO's tail levels (0.55, 1.32, 1.16 per run); RarePanel
C-rec-8c, RA F5, F6, C-stbl-c back to S4bO's rates; guards as R45's; then the hard set on the coordinator's queue.

### Generation 6: the single re-baselining, plan (prepared 2026-12-01 R45; to apply after queue 51's results and the user's go)

Supersedes R35's generation-6 plan (never applied). Agreed with the user on 2026-12-01 13:35: TOTAL as the sole fate
model (Design above), crashes per transaction with the triangular law, G6 in every run, the C-rec-8c recovery first.

**0. Before the re-baselining (small screens, -ops 1-2, marks fixed in advance):**
- R45 (this session): crash law, other-coordinator recovery anchors (C-rec-8c), G6 in every run. Adopt what passes.
- `DELIVER_UNLESS_SUPERSEDED`, the re-expression of restSupersededDrop: a fate value drawn at the round's open with
  the fate weights (DELIVER / DROP / FAIL / DELIVER_UNLESS_SUPERSEDED), evaluated at the rest's slot (drop if the
  flow's latest round is a later one); arms: that, plain fates (restSupersededDrop 0), today's 0.6. seqOlderFirst 0
  in all (it is retired as a release).
- lateHorizonPerFlow re-measured at -ops 1-2 (round events per planned flow at the new defaults).

**1. Defaults (`Schedule.Options`; `GENERATION = 6`):** S4bO's set (placeCoord LOW, fateWeights 0.45/0.3/0.25,
neitherHeadChances 0.2/0.5, neitherQuorum, seqHeadRank, placeAwayFromCoords, homeCoordChance 0.25) plus late
SEQUENCE (the only model), TOTAL fates (the only rule) and idle JUMP (**adopted by the user 2026-12-01 21:35**, queue
52: TJ 41/72 vs S4bO 43/72, neutral), crashModel RUN with crashLaw TRIANGULAR **re-centred (R49, the user's 21:35
decision): coordinators 0.3/0.6/0.9 (coordCrashMin/Mode/Max; mean 0.60 per transaction), first recoveries
0/0.015/0.27 (recCrashMax/Mode; ~0.14 recovery crashes per run at -ops 1-2), the decay as now** (queue 52 showed the
earlier 0/0.25/0.9 law's fewer crashes cost detections: TJT 38, TJC 35); later moved into Meta's per-parameter laws
(Design, "Meta-randomisation by per-parameter laws"); **R50-R51: the structure (recCrashSuccessorOnly,
crossCrash) as per-run shares by `laws` (arm M, Status R51), pending failing-run rates**, gapShares' G6 share 1 with timeoutDelayWeights 0/1, anchorOtherCoordChance 0 (R45: null on
C-rec-8c), recSameNodeChance about 0.1 drawn per run uniformly over [0, 0.2] (a triangular 0/0.1/0.2 once the per-parameter laws are in; the user's decision, 2026-12-01 21:15:
low but non-zero, recoveries from a different witness generally preferred; a per-run draw kept in the schedule's
text; R47 measured 0.5 and 1), electorateExcessWeights 1/1/2 (R48), restSupersededDrop as the fate value of step 0
(or 0). Every other default unchanged.

**1c. Workload (R49; the benchmarks' N line):** `-ops 1-6 -ops-weights 1/1/2/4/2/1` replaces `-ops 1-2` in the
coordinator's benchmark commands and RarePanel's defaults, if R49's screen and the detection request pass (interim
until then: 1-4, the user's choice); CPU per run 2.83x 1-2's (1.60x 1-4's), so budgets in seconds see a third of
today's runs. Tests' scenario strings (narrow 1-2) unchanged. If both 1b and 1c go in, their CPU factors multiply
(about 3.3x 1-2 per run): the coordinator may prefer 1c alone first (1b's panel cost per CPU-h is 0.71-1.0x).

**1b. Topology (R48; the benchmarks' N line; the user 2026-12-02: a tuning note only, not adopted now; the N line keeps
`-rf 5,5,5,7 -electorates 0.7`; electorateExcessWeights 1/1/2 goes in, item 1):** the shared options `-rf 3,5,5,5,5,5,5,6,7,7,7,7,7,7,7,7,9,9,9,9
-electorates 0.5` replace `-rf 5,5,5,7 -electorates 0.7` in the coordinator's benchmark commands and RarePanel's
defaults (1.17x CPU per run; panel rows 0.71-1.0x per CPU-h; screened). Tests' scenario strings and NARROW_RFS
unchanged.

**2. Retirements (code removed; the option names, text lines and tokens rejected with `RETIRED6`: "retired in Track
A's generation-6 re-baselining; replay at directed-burntest <last generation-5 commit>"):**
- `late` (ROUND and the option): the ROUND late-part path, catch-up (`modeWeights`, `kindActivity`, `catchUp*`,
  `levelsCatchUpOwn`, the mode/catch-up text tokens), composition (`insideLevelWeights`; its P-first effect is a
  segment placed before an event's cut, `placeBeforeChance`), superseded remainders (LINGER/DROP/DELIVER in catch-up);
- `seqFate` (RULES: the anchor rule D, the waiter and callback releases of held messages; `waiter` SHORT/CALLBACK as
  far as they release sequence-held messages), the earliest-due firing at quiescence (replaced by the jump);
- `idle` (TAIL), `seqClock` (TAIL: the tail's decisions as slot ticks);
- `homeRuns` GENES and `homeRunChance`, `homeRunSpread`, `homeRunMax`, `homeProtocolShare`, `homePlaceWeights`;
- `seqOlderFirst`; `restSupersededDrop` (as a chance; see step 0); `crashModel` LEGACY (with `coordinatorCrashChance`'s
  re-draw in interleaveRecoveries) and `crashLaw` DOUBLING;
- the measurement counts of retired paths. Generation-5 texts and `-schedule-defaults 5` reproducers are rejected with
  the message (one generation, as decided 2026-11-27); bench/minimal reproducers and KnownDetections' generation-5
  entries replay at that commit.

**3. Kept:** the drain after the work; suspectDeliver; reply sequences (deferred replies; extended later to the
requests' shape); G6 timeouts (every run); anchors and their fallbacks (after the jump); the liveness tail (after the
schedule); MAYBE_RECOVER among the entry points (its weight later drawn by Meta).

**4. KnownDetections (22 schedule entries at generation 5):** a request to the coordinator: FaultBench directed
search at the generation-6 commit for every fault with a generation-5 schedule entry (2 x 300 s each, as `discard-k2`,
~4 CPU-h), then Reproducers `-nearby` and replay without the fault (control must pass with the same genome); the hits
become the generation-6 entries; faults not re-found within the budget are listed as such (a finding, not hidden).
The Scenario entries are untouched.

**5. Fingerprints and tests:** Scenario must stay `3b97ed3b913d544d`; schedule, known-schedule and features get new
baselines (recorded in the commit message and handed to the coordinator for PLAN.md); FeatureCoverage's claims
re-picked (the schedule-defaults item claims the new defaults; retired values' items removed); glossary entries of
the retired mechanisms removed or marked retired, `sequence`, `fates`, `tail`, `crashes` rewritten; ExplainerSync,
OperatorEffect, DirectedHarness, KnownDetections, DirectedBurnTest (three times), FeatureCoverage,
ParallelBenchHeldOutTest, BurnTest -s 1 (956/0/41/2/1).

**6. Held-out material:** U re-establishes the UNSEEN reproducers and fingerprint (`heldout/unseen/fingerprint.sh`)
and E the heldout2 ones (`heldout2/fingerprint.sh`) at the generation-6 commit, each in its own track (A does not
read either); the merge is gated on their two held-out lines and ParallelBenchHeldOutTest as before.

**7. Measurement after the merge (the coordinator's queue; at the generation-6 N line, i.e. with 1c's workload if
adopted, so that the new baseline's rates include it):** controls (all 8, both modes, 2 x 120 s,
`-liveness-detects true`), then quick and hard FaultBench directed (as queue 50/51) against S4bO (43/72 hard) and
queue 51's TJC, and `@unseen` / `@heldout2` as groups; RarePanel at the new defaults as the reference for the
fate-biasing options (per-run fate laws, role-conditioned fates, anchored slots, recovery-aware drops), which follow.

### Late messages per message, and recovery placement (the user's decisions 1-4, 2026-11-29)

**How late delivery works today (generation 5; for the user).** At a round's event (rounds open in the order sent; a
new one at a keyed place among the queued ones) the engine draws, keyed by the run's levels seed and the round's key, a
cut level per shard; the cut's recipients receive the request at the event. Every other recipient (the round's *late
part*) takes **one fate for the whole round**: DELIVER/DROP/FAIL 0.7/0.15/0.15 (`fateWeights`, the same in every run;
per shard only in the half of runs with per-shard genes, `perShardChance`; one exception, `suspectDeliver`, turns an
elector's DROP/FAIL into DELIVER at 0.75 when a suspect recovery is planned). DROP loses the whole late part at once
(the sender times out later: in the tail, or after a drawn number of events in G6 runs); FAIL fails it at once. So a
round loses 0 or all of its late messages, never some. A DELIVER late part joins the pending set, aged by the event, and
is released **in blocks, by rounds' levels**, not per message:
- *catch-up*: at each later event whose round is active (mode CATCH_UP, BOTH or DRAIN; activity by kind x mode weights,
  about half of events), for each earlier round P with pending requests outside the new cut, a level per shard
  (PreAccept: NONE .25, ONE .1, QUORUM-1 .1, QUORUM .15, SUSPECT_FAST .15, FAST .2, ALL .05): P's pending requests are
  delivered until P's reach meets the level. Levels are absolute targets, so over later events P's reach climbs to the
  maximum of the levels drawn so far;
- *composition*: at a later event of mode COMPOSE/BOTH/DRAIN, P's pending requests to the new cut's members are
  delivered first (P-first) until an inside level of members know P;
- *superseded remainders* (in catch-up): once P's flow has sent a later round, P's whole remainder LINGERs, DROPs or is
  DELIVERed;
- *liveness rules*: the oldest pending message an anchor needs (a held coordinator, an unstarted recovery), then one a
  waiter needs (a running flow whose latest round is short of its quorum or reply level), then (only once the tail has
  nothing to do) any, and the drain at the end.
Replies: under LEVELLED (70% of runs) a reply not needed for its round's reply level is deferred; in G1 runs (half) one
fate per round, DELIVER/DROP 0.85/0.15; deferred replies are released by reply catch-up levels, composition, waiters
and the drain. **Answer to the user's question:** today one fate per round's late part, but the *timing* of its
delivered part is not the round's own decision: later rounds' catch-up and composition levels, and the liveness rules,
release it in blocks, so its reach climbs towards the highest level drawn by later events, and narrow rounds rarely
stay narrow. Measured before (600 control runs, keys 1): late parts with mixed fates 1.5% of rounds (per-shard genes and
suspectDeliver only); coordinator PreAccept late parts, of those of fate DELIVER, none delivered / some / all: after 4
events 55/29/16%, after 8 events 28/41/31%. Recovery placements at X's original coordinator: 21% (2.3 of 10.9 per run).

**Design (1), as the user refined it (2026-11-29 09:55): a delivery sequence per round** (option `-schedule-late
sequence|round`; `round` is today's; `sequence` the default from generation 6). An earlier draft (independent fates and
geometric delays per message) was set aside before building: the user prefers a qualitative decision per round, which
keeps control over fates.
- *Slots.* Under levels a slot is a **round event opened later in the run** (an event whose round still has requests
  in flight; the count `openedEvents`). The run's length is not known in advance, so the remaining slots at event e are
  estimated as R(e) = max(H - e, queued + 1), where H, the run's expected number of events, is c x (planned flows),
  c measured at the defaults (Results "late horizon"); if the run outlives H, R falls to the queued events.
- *The sequence.* At a round's event, after its early cut, the round's late part (recipients outside the cut) gets a
  sequence of segments, each (level or fate, u):
  - 0 to 2 intermediate segments (length weights 0.4/0.4/0.2): each DELIVERs the round's pending requests until its
    reach in each shard meets a level strictly above the reach before it (the catch-up ladder by kind: ONE, QUORUM-1,
    QUORUM, SUSPECT_FAST, FAST, ALL; voids step down as catch-up's; a level met already is a counted no-op), in the
    round's keyed rank (as catch-up's top-up, so a segment is "a further cut");
  - then the **rest**: every recipient not yet reached takes the round's `fate` gene, DELIVER/DROP/FAIL (`fateWeights`
    0.7/0.15/0.15; per shard with per-shard genes; suspectDeliver as now). The fate gene keeps its meaning: the fate of
    what is left at the end.
  - Each segment's u in [0, 1) places it uniformly over the slots remaining after the previous one: segment i fires at
    event e(i-1) + 1 + floor(u x R(e(i-1))), with e(0) the round's own event. Its deliveries are placed before that
    event's cut deliveries or interleaved with them (keyed, `placeBeforeChance` 0.4, as catch-up's).
  - *DROP and FAIL timing:* a DROP or FAIL rest takes effect at its slot. Until then its requests are in flight
    (pending, undelivered); at the slot they are lost (DROP: the sender times out afterwards, after its G6 events or in
    the tail) or failed (FAIL: the sender is told then). So "drop the rest" happens at a time of its own, and a
    sender's timeout of a dropped request comes after it.
- *Keyed genes.* Drawn by a keyed hash of the levels seed and the round key (own salts), as the other round genes; an
  explicit round line carries them as `seq=<level>@<u>,...,@<u>` (the rest's fate is the `fate` token, its u the last).
  The round operator gets a sequence field: step one segment's level, redraw one u, add or remove an intermediate
  segment (its other fields unchanged), so mutations stay local.
- *Catch-up, composition, superseded remainders:* under `sequence` the drawn mode is NONE, so these block releases of
  requests do not act; the sequence decides when a round's late part arrives (a P-first order at a later round's
  members happens when P's segment fires at that round's event, placed before it). Explicit modes in texts still act.
  Replies held under LEVELLED: one rest segment (DELIVER, or DROP in G1 runs by the reply fate), its u keyed alike.
- *Liveness rules may bring a segment forward, never change it; each is counted* (`levels seq early <rule>`):
  - anchor (rule D): an anchor that needs a pending request of the round fires the round's next segment now (and the
    next, while it still needs one); a rest of DROP/FAIL that the anchor needs makes the anchor unreachable, so it
    falls back as it does today for a round never sent (counted);
  - waiter: a running flow whose latest round is short fires that round's next segment now, whatever its fate (a
    dropped rest then times out; the flow proceeds or gives up as the protocol says);
  - quiescence (rule C, after the tail's timeouts, progress log runs and clock): the segment with the earliest slot
    fires; the drain at the end of the work as now.
  The tail is unchanged. So a segment fires at its slot, or early by one of three counted rules, or (if its slot is
  past the run's end) at quiescence.
- *Meta-randomisation (3) builds on it* (proposal; Meta exists, `metaChance` 0): per run, (a) the rest-fate weights
  (Dirichlet around 0.7/0.15/0.15, so some runs lose much, some nothing), (b) the length weights (0 to 2 intermediate
  segments), (c) the intermediate levels' weights (low levels vs quorum levels), (d) the slot law: u uniform, or
  skewed early (u^2) or late (sqrt u); each drawn per run keyed by the levels seed and written in the text, with the
  other features' chances (G3/G5/G1/G6 shares, preAccept cut profiles, anchors) under the same scheme.

**Design (2): recovery placement away from X's coordinator.** A new placement role X_COORD (weight 0.05, NEITHER's),
and X's coordinator excluded from Y_COORD, BOTH, X_ONLY, Y_ONLY and from the void fallback (unless it is the only
candidate). Cut heads of recovery rounds (ballot > 0): X_COORD's weight to 0.01, and P_COORD when it is X's coordinator
likewise 0.01 (`recoveryCoordHeadWeight`); the coordinators' own rounds keep theirs. Catch-up heads act only under
`round`. Anchors do not choose nodes (none to change). Option `-schedule-place-coord` (`low` default from generation 6,
`legacy`).

**Screen (pass marks fixed before building; `bench/A-late/`, `measure.sh`: Inventory + QuorumAudit, control, 1,500
runs warm-up 300, keys 1 and 2, the re-baselining's narrow options; OperatorEffect).**
- M1 (sequences enacted): of segments drawn, >= 60% fire at their slot (not early, not at quiescence); late parts that
  end mixed (some recipients delivered, some dropped or failed) >= 5% of rounds with a late part (before 1.5%).
- M2 (narrow rounds stay narrow): coordinator PreAccepts whose cut left a slow quorum unaware in a shard, still so
  after 4 events (`levels late PA narrow after 4: kept`): >= 1.25x before, keys 1 and 2.
- M3 (placement): recoveries placed at X's coordinator <= 3% (before 21%); QuorumAudit's "X's coordinator in Q" falls.
- Guards (as the re-baselining's): runs/s >= -15%, decisions per run <= +15%, tail share <= +3 points, Q6 per run
  >= -10%, both-orders share >= -5 points, every control run passes, OperatorEffect's children differing not fewer.
- Descriptive: PA late parts none/some/all after 4 and 8 events; drops and fails per run; timeouts fired.
If M1-M3 and the guards pass: default (generation 6), then the re-baselining (R35, below). If a guard fails: report,
diagnose, no default.

### Generation 6: re-baselining plan for (1) and (2) (prepared 2026-11-29; to apply after the user's decision, R35)
1. Defaults: `Options.placeCoord = LOW` (and `late = SEQUENCE` with the chosen `fateWeights`, if decided); the old
   values stay options (`late=ROUND`, `placeCoord=LEGACY`, the old fate weights). `Schedule.GENERATION = 6`; texts
   begin `generation 6`; `-schedule-defaults 5` is rejected with the retired message (one generation, as decided on
   2026-11-27). Texts: a missing `late`/`placeCoord` line still reads ROUND/LEGACY, so explicit texts keep replaying.
2. Because the schedule's draws depend only on option values, a generation-5 genome run with the A35 arm's
   `-schedule-params` is the same run as that genome under generation-6 defaults equal to them: A35's detections
   (Reproducers -nearby, then replay without the fault) are the new KnownDetections entries directly; faults without
   one get a directed search (2 x 300 s, as `discard-k2`).
3. Fingerprints recorded (Scenario must stay 3b97ed3b913d544d), FeatureCoverage claims re-picked for the new
   defaults (the late-sequence and place-coord-low items become the defaults' claims, their legacy values items),
   the seven tests (DirectedBurnTest three times), BurnTest -s 1, glossary `fate`/`catch-up`/`composition` texts
   say which model they belong to.
4. recover-await-committed (item 4): U's reconstructed generation-5 schedules are explicit texts without `late` and
   `placeCoord` lines, so they replay as ROUND/LEGACY under generation 6 too; an entry by text if KnownDetections
   takes texts (else by genome, once a generation-6 reproducer is found).
5. U and E re-establish the held-out fingerprints (`heldout/unseen/fingerprint.sh`, `heldout2/fingerprint.sh`); the
   coordinator's measurement then equals A35's SP (or P) arm, so it need not be repeated.

### The single re-baselining: plan (prepared 2026-11-27; APPLIED 2026-11-27, see Status and R32)

Applied last, in one series of commits on `track-A` (or a branch `track-A-rebase` from it), once the user has answered
on the gap mechanisms. Everything below changes the schedule director's draws ("stream-changing"); the Scenario
director's line must stay identical throughout (3b97ed3b913d544d), and every step keeps the explicit-text path
preserving where it can (see "Texts"), so that schedule texts, including held-out ones, replay where possible.

**Contents (in commit order).**
1. **Measurement before** (no code change): Inventory and QuorumAudit at the defaults, keys 1 and 2, `-warmup 300`,
   1,500 runs each, and OperatorEffect at keys 1 and 2 (per-operator child-differs rates), saved as
   `bench/A-rebase/before-*`. These are the comparison for the stream-noise check after each step.
2. **P2, the keyed tail**: `BenignDirector.unstall` (the tail's benign actions: timeouts of awaited replies, progress
   log Home/Waiting runs, local-timeout fallbacks) picks by a keyed stratified draw (category by a keyed draw among
   those present, then the member of least hash with `tailSeed`), as `Tail.tailPick` does. Gated on a new text token
   (`tailKeyed <seed> all`): a text with the old `tailKeyed <seed>` keeps the positional `unstall`, and one without
   the line keeps the unkeyed tail (three UNSEEN texts need it, P8), so stored texts replay unchanged.
3. **P9's O2 and O8**: QUIET once (drop QUIET from `modeWeights`, `kindActivity' = kindActivity x 0.85`, mode weights
   renormalised over the four active modes; a text whose `delivery` line carries five mode weights keeps the old
   two-parameter law); the entry point once (`entryWeights`, 3 x 4 by start knowledge WITNESS/UNSEEN/NEITHER x
   RECOVER/PREPARE/INVALIDATE/MAYBE_RECOVER, the WITNESS row = today's 0.6/0.14999995/0.15/0.1; the per-flow
   `maybeRecover`/`via` draws go; `maybeRecoverChance`, `directRecoverChance`, `directInvalidateChance`,
   `entryUnseen`, `entryNeither` stay as aliases setting rows; texts keep parsing `entryDistributions` and the flow
   tokens).
4. **P1, the levels-native genome** (the largest): `Schedule.random` stops drawing slot positions and flow `start`,
   shapes and `fast`, `orderSeed`, slot fates and slot-level `shards=`, probes, late replies, scatter, slow replies
   (`slow`, `slowSeed`; G3 replaces them), adhoc flows' slot genes, `startIndex` where the placement index chooses,
   per-flow `maybeRecover`/`via` (step 3), crash and fault positions. A flow line keeps: type, op, crash round index
   and its reply level, placement and entry quantile, Invalidate's shard, explicit anchor and round overrides. The
   heal delay becomes an explicit keyed gene in round events (P6's stream-changing part, today derived from a
   positions position through `redraw`). Operators removed: MOVE, SWAP, REVERSE, ORDER_FLOW, ORDER_ALL, RECIPIENTS,
   CUT, FATE, LATE_REPLY, PROBE, SLOW, SCATTER, MAYBE_RECOVER, ADHOC_FLOW, FETCH_DRAW, START_NODE, PER_SHARD (20.5 of
   34 weight units); CRASH re-aimed (round index and level), FAULT (anchor, target, heal delay) and the LV_* kept.
   `Options` fields removed with them (`shapeWeights`, `fastQuorumChance`, `probeChance`, the probe kind weights,
   `lateReplyChance`, `scatterChance`, `scatterParts`, `slowChance`, `minSlow`, `maxSlow`, slot-level `perShardChance`
   genes; `localTimeoutChance` STAYS: local timeouts are live). Meta loses PROBES, LATE_REPLIES, SCATTER, SHAPES,
   FAST_QUORUM. `redraw`'s position logic goes (it draws from the run's stream and moves heals). Texts: slot lines and
   the removed tokens still parse and are ignored (the engine never read them), so explicit texts replay.
   Check: OperatorEffectTest with every remaining operator effective (R expects children differing from their
   parent ~21% -> ~45%); FeatureCoverage's INERT/STREAM_ONLY lists shrink to empty or near it.
5. **P7(b), short reproducers**: a generation 5 (`-schedule-defaults 5`, alias of `-schedule-levels-defaults`), the
   re-baselined generator; reproducers print the generation plus only the options that differ from its defaults
   (every option still parses). `legacyScheduleArgs` keeps mapping an absent generation to 1 (rejected since the
   cleanup pass); generations 3 and 4 are rejected after step 4 with a message naming the last commit that replays
   them (their draws are gone), as positions reproducers are.
6. **The gap mechanisms (slot, pending the user's answer)**: G3 `slowLevelWeights`, G5 `cutHeadWeights` (Y_COORD
   head), G1 `replyFateWeights`, G6 `timeoutDelayWeights` as built, each detection-neutral alone and together
   (queues 37, 38). Options: (a) all off, as now; (b) per-run shares: each on in a run with a chance s (keyed by
   `levelsSeed`, like `coordinatorAnchorProfileChance`; independent draws; s = 0.5 each as a starting point), at
   their screen values; (c) always on. (b) needs one `<gap>ShareChance` per mechanism (or one shared), the profile
   materialised in the text as the weights' presence (so texts are explicit), a FeatureCoverage item per share, and
   the DirectedBurnTest arm. Placed last so that steps 2-5 can be measured without it.
7. **Inert-gene leftovers found on the way** (from P3's lists): any `Options` field FeatureCoverage still lists as
   INERT or STREAM_ONLY after step 4 is removed or explained there.
8. **The vocabulary renames that change count strings** (the vocabulary pass found that counts feed the features, so
   they are not preserving): RoundKind DECISION -> COMMIT and BEGIN -> RECOVER (keys `CM`, `BR` kept), the modes
   QUIET/LOCAL/REMOTE/FULL/DRAIN -> NONE/COMPOSE/CATCH_UP/BOTH/DRAIN, superseded NONE/DROP/ALL -> LINGER/DROP/DELIVER,
   `Part`/`PartKind` -> step (with P1 most PartKinds go: EARLY, LATE, PROBE, LATE_REPLY, SLOW, SLOW_REPLY), adhoc ->
   unplanned flows in identifiers and count names, the role and level tokens to their canonical names
   (`Roles.RoleSet` labels and the texts: e.g. OTHER_COORDINATOR -> Y_COORD), the `levels ` count prefix if wanted,
   and reproducers printing `-schedule-defaults`. Old text tokens keep parsing (aliases), as P4-P6 already do; the
   `positions` glossary entry becomes a one-line history note once step 4 has removed what it lists.

**Gate procedure.**
- After each step: Fingerprint (Scenario line identical; record the new schedule, known-schedule and features lines
  in the commit message), the seven tests (DirectedBurnTest twice), `BurnTest -s 1` 956/0/41/2/1, and the stream-noise
  check against step 1's measurement (runs/s, decisions per run, tail share, Q6 per CPU-hour, both-orders share:
  within the screens' guards, else the step is examined before going on).
- KnownDetections re-recorded once, after step 5 (or 6): `Reproducers -file <bench A21-A28 detecting trials, the
  current SCHEDULE_DEFAULTS> -nearby` under the new defaults, as the cleanup pass did (`bench/A-repro/`), `SCHEDULE`
  pinned at generation 5; `SCHEDULE_PINNED` (recover-await-committed, generation 3) re-searched or retired with a
  note. New known-schedule line recorded.
- New baselines recorded for PLAN section 2 (schedule, known-schedule, features), with the last commit replaying
  generation-4 reproducers.
- Then, from a clean worktree of the head (requests to the coordinator): control smoke (2 x 120 s, both modes, keys 1
  and 2, `-liveness-detects true`), then the full controls, the quick configs, and the hard configs plus @unseen and
  @heldout2 as groups, same seeds as queue 37's off arm (hard 27/72, @unseen 1/24, @heldout2 30/32) for comparison.
- Then U and E re-verify the held-out material at the new commit (their gates `unseen --current` and
  `heldout2 --no-positions` change by design when their reproducers are genome lineages; explicit texts should still
  match): new held-out baselines recorded by them.

### Per-elector PreAccept race (design only, 2026-11-25; not built)
**The problem it addresses** (Results "medium-path-quorum under c3"):
- Under levels, two conflicting PreAccepts X (sent first) and Y meet common recipients in blocks: Y's cut, X's
  compositions inside it (threshold levels: NONE/ONE/Q-1/ALL), then X's and Y's remainders, each released by its own
  event, catch-up, waiter or drain. So at the common electors the order is mostly all-X-first or all-Y-first.
- Positions draws each message's time independently, so the number of electors that see X first is roughly binomial,
  with X's head start biasing it above 1/2. The intermediate splits (at least a slow quorum of electors X-first, but
  not a fast quorum) are what medium paths need.
- About half of the fast-vote deficit on medium-path-quorum (24.9% -> 19.6%) is this. No weight of the existing
  distributions reaches it.

**The rule ("race").** Whenever a PreAccept request m of round S to node e is about to be delivered, by any path, the
engine looks for every other pending PreAccept request p to e from a round P that shares a key with S. Paths: a cut,
a composition, a catch-up, a waiter, an anchor or unawaited release, the drain. Only rounds with no ballot, or each
transaction's latest PreAccept, and only fate DELIVER.
- For each such p, a keyed draw u = unit(mix(levelsSeed, key(P), key(S), e)). Let E be whichever of P and S was sent
  first.
- With probability ρ the earlier-sent one arrives first. If that means P (E = P and u < ρ, or E = S and u >= ρ),
  p is delivered just before m, as a before-action counted `levels race <earlier|later> first pulled`. Otherwise m
  goes first and p stays pending, its fate unchanged, counted `levels race ... kept`.
- The race only reorders. It never delivers a message that was not pending with fate DELIVER, and it never drops one.
  Reach (cut sizes, Q6's partial pairs) changes only by the one message pulled forward per (P, S, e).
- The same key decides the pair at e whichever of the two is released first, so the outcome is consistent and
  replayable. It is a pure function of the run's levels seed and the round keys, as cuts are.

**What it replaces or simplifies** (fewer parameters):
- `compose` for PRE_ACCEPT < PRE_ACCEPT pairs. With the race on, the inside levels NONE/ONE/Q-1/ALL for this kind
  pair are not drawn (the race decides per elector). The suspect-aware levels stay where a suspect recovery is
  planned (SUSPECT_FAST, EXCLUDE, CONFIRM, ABOVE, the arranged dissent and rule E), because they target recovery
  inference, not the order.
- That removes the PA<PA use of `insideLevelWeights`, whose splitting levels enact rarely (step 9's screen), and the
  medium-path inside level that was built and dropped. `pairTimestampChance` (0 by default) becomes redundant for
  PreAccept order and could be retired.
- `catchUpPreAccept` keeps deciding reach; the race decides order where both are pending.
- `levelsEventOrder` still orders events; with the race, its role for PreAccept order is minor (a candidate for
  dropping to one value later, not at once).

**As a per-run draw** (the user's metarandomisation):
- `preAcceptRaceWeights` over profiles OFF / ρ=0.5 / ρ=0.75 / ρ=0.95 / PER_PAIR. PER_PAIR draws ρ uniformly for each
  pair, keyed by the pair.
- The run's draw is keyed on `levelsSeed` and materialised in the text form (`levelsRace <ρ|pair|->`), as the cut
  profiles are. Null weights = OFF = today's behaviour, so Fingerprints are identical and old reproducers replay.
- Runs with ρ near 1 keep today's "earlier-first" blocks (high-ρ runs resemble FIFO); ρ=0.5 gives the most both-order
  pairs; 0.75 resembles positions' head start.

**Expected effects** (rf 5 with 4-5 electors, slow quorum 3; Binomial(n, ρ) on the electors both reach while
pending):
- **Medium paths:** at ρ=0.75 and n=4, P(exactly 3 X-first) = 0.42, against near 0 for block splits. So medium-eligible
  vote splits rise strongly, towards positions' 24.9%. Fast paths fall a little, because 4-of-4 X-first is 0.32
  rather than block-all.
- **Both orders:** for a pair with n common voters, P(both orders) = 1 - ρ^n - (1-ρ)^n: 0.88 at ρ=0.5, 0.68 at 0.75
  (n=4). Pairs that overlap in time would rise well above today's 48-49%. It may exceed positions' 56%, which a
  mixture with high-ρ runs moderates.
- **Q6** (both partial, one common voter): roughly flat. The race neither enlarges cuts nor delivers non-pending
  messages, and pulling one message forward can slightly reduce partial overlap. Expect -0 to -10%.
- **C-rr-3a/4a/4b:** unclear. More mixed PreAccept states at recovery time should help 4b.
- **Disjoint pairs** (no time overlap) are untouched: the race needs both pending. So the anchor profile remains the
  lever for overlap.

**Cheap screen** (about 30 CPU-minutes, one core):
- QuorumAudit, medium-path-quorum 10,000 runs and control 1,500 runs, keys 1 and 2: profiles OFF (c3), ρ 0.5, 0.75,
  0.95, PER_PAIR, and the mixture 0.4/0.2/0.2/0.1/0.1. Positions is the reference.
  - Measures: the fast-vote share at least a slow quorum, MEDIUM taken, fast/medium/slow paths, both orders, disjoint
    pairs, Q3/Q6/Q8.
  - New counters: pulled/kept per reason, and races void (the other not pending).
- C-rr over seeds 26-31 (keys 2, 30s each).
- Inventory, 600 runs: tail share, recoveries, liveness.
- Then a control smoke.
- Pass marks: on medium-path-quorum, the fast-vote share at least 22% [30%]; both orders not below c3; Q6 at least
  0.9x c3; C-rr-3a/4b not below c3.

**Where it sits in RoundEngine:**
- One hook in the delivery path, before an InFlight request is enacted (`deliver`), as `Tracer.opened` sits in
  `open`. It finds racing pending requests to the same node via a per-node index of pending PreAccepts, maintained
  with `pendingSet`.
- `compose` skips PA<PA when the race is on.
- A text-form line, the parse, `Options.levelsDefaults` unaffected (off), a glossary entry (`levels race`), a
  mutation arm, and a Minimisation step that turns the race off.

### Interleaving model: implementation (R-interleaving.md; digest and deviations)
- **User's answers (2026-11-25):**
  - 11: rf 3 as written.
  - 12: node status stays HEALTHY; degraded nodes are a later feature.
  - 13: on a context mismatch the sorter falls back to the default order, counted. The API changes only if the
    fallback rate is high, and I say so first (it is main code).
  - 14: Y's coordinator is chosen by a role (a node that has seen X), so that its clock is likely ahead.
- **Plan (R §12):**
  - 0: the sorter.
  - 1: `Levels`/`Roles` as pure functions, with tests (the §2.2 table; a property test against
    `RecoveryTracker.inferFastPathDecision`).
  - 2: the engine skeleton under `delivery LEVELS`. A separate `RoundEngine`; POSITIONS (`ScheduleDirector`) is left
    untouched. Round-event queue, pending set with ages, windows, cuts by level and rank, fates, order seeds,
    replies IMMEDIATE, every mode QUIET, the §6 tail, the drain. Anchor: start once X's PreAccept is sent.
  - 3: catch-up outside the cut.
  - 4: reply levels.
  - 5: compositions and the suspect feature.
  - 6: anchors.
  - 7: per shard.
  - 8: mutations, Extraction and the other tools.
  - 9: the screen (§9.4), then the flip.
- **Step 2 plan (written before building; the structure of `ScheduleDirector.decide0`, l.~1987-2336, read):**
  - The prelude, in order: run budget; redraws; `onDecide`; `pendingStarts` bookkeeping; `crashEndsCoordination`;
    yielded local timeouts; crash enforcement (drop a crashed flow's replies and later requests); isolation
    enforcement; `considerSlow`.
  - The core: the parts by position (`PendingOrder`), with `take`, blend, pull-forward, starts and faults.
  - The tail: unscheduled; composition holds; client notify and give-up; ADVANCE; isWorkComplete; crashed and lost
    timeouts; `benign.unstall` (progress log runs, under the fetch gate); throttled releases; local timeouts.
  - Build: (a) a behaviour-preserving refactor that extracts `prelude(...)` and `tail(...)` as protected methods
    (Fingerprints identical). (b) `Schedule.delivery` POSITIONS|LEVELS, text `delivery LEVELS`, option
    `-schedule-delivery positions|levels` (legacy positions); DirectedBurn then builds `RoundEngine` under LEVELS.
    (c) `RoundEngine.decide` = prelude, then the levels core, then the tail.
  - The levels core, per call:
    1. register each newly sent request round as a round event, queued in the order sent;
    2. an open window delivers its next decided message;
    3. replies IMMEDIATE: deliver any reply, by keyed order;
    4. open the next round event: cut per shard from the slot's level gene (`cut=<level|RANDOM:f>:<seed>:<head>`),
       fates for the rest (DELIVER joins the pending set with age = the event index; DROP and FAIL are taken in the
       window), mode QUIET, order by `ord=<seed>`;
    5. starts: a planned recovery starts once its transaction's PreAccept has been sent (`directStart`);
    6. the section 6 tail: release the oldest pending message that a waiter needs (its round's flow has not
       finished), then the existing tail's timeouts and progress log runs, then unawaited releases (oldest first),
       then the end (and the drain).
  - Genes: `LevelGenes` per slot, drawn from their own stream only under LEVELS.
- **Step 5 plan (written before building).**
  - (a) Compositions, under LOCAL, FULL and DRAIN (DRAIN is ALL). In `RoundEngine.open`, after the cut: take the
    pending requests of earlier rounds P whose destination is in S's cut, grouped by P. Per shard, draw an inside
    level (`insideLevelWeights` NONE .3, ONE .2, SUSPECT_FAST .15, EXCLUDE .05, CONFIRM .05, QUORUM_1 .1, ALL .15,
    in `Levels.Inside` order; the draw keyed `mix(modeSeed, key(P), shard, scope in)`; a VOID level falls back one
    step, counted). target = `Levels.inside(level, kind(S), kind(P), params, |C_S ∩ shard|)`, and have = the cut
    members already witnessing P (electors only for the fast-path levels). Deliver P-first (in the before-group)
    the ranked pending P-messages to cut members until have ≥ target. The rest stay pending: S-first holds by
    construction, because the window delivers S's requests before any later release. Count "S-first set".
    Pending replies of P whose coordinator is in the cut: P-first all for ALL, all but one for QUORUM_1, one for
    ONE, none otherwise (a deviation: no reply-specific inside levels).
  - (b) The suspect feature (R §4.5). With `suspectChance` 0.35 per REC flow (keyed by label), its first round
    (BEGIN), per shard, draws a variant (FALSE_SUSPECT .4, SUSPECT .15, ABOVE .1, EXCLUDE .15, CONFIRM .2; voids
    renormalised away and counted), with k = suspectFast / suspectFast / above / exclude / confirm(r).
    - Cut: the rank [NON_ELECTOR; ELECTOR & VOTED(X), up to k; ELECTOR & !VOTED(X)], filled to r, with X's
      coordinator excluded if privileged.
    - Composition for X's PreAccept: P-first top-up to k voters; none at the other members.
    - Reply level QUORUM for S.
    - Start (until step 6's anchors): wait until X's PreAccept has reached SUSPECT_FAST + priv electors, or until
      quiescence (counted "suspect start fallback").
    - FALSE_SUSPECT: also rank `!ORDER(Y<X)` first among the voters. Arrange the dissent through Y's PreAccept
      composition against X's PreAccept: S-first (NONE) at the electors outside X's reach, forced when a
      FALSE_SUSPECT recovery of X is planned and Y conflicts. Y's coordinator is chosen by a role, a node that has
      seen X (answer 14; this needs the config genes, so do it in step 6 with Y's anchor).
    - Count per variant: drawn, enacted exactly (the protocol's decision, from Recover's branch events, as in
      QuorumAudit), partial, void, dissent held.
- **Step 8 as built (8a `5e8ef3b0`).**
  - **Keys (a deviation from step 2 resolved):** a scheduled flow's rounds about its own transaction are keyed as
    R's 4.3, `<flow label>/<PA|AC|CM|AP|BR|aux kind>#<occurrence>` (e.g. `T0.COORD/AC#0`, `T2.REC1/BR#0`), with
    occurrence counted over the flow's rounds of that abbreviation in the order sent. Other rounds (adhoc flows,
    rounds about another transaction) keep `Round.key`. All keyed draws use these keys, so LEVELS runs differ from
    steps 2-7's for the same seed (POSITIONS untouched). Mutations know flow labels and slots, so they can name
    rounds without a run.
  - The keyed round-gene draw is `Schedule.drawnRoundGenes(key, kind)`; the anchor draw is `RoundEngine.anchor(schedule,
    flowGenes)` (fetch anchors too). A mutation first materialises the keyed draw as an explicit line (identical
    to the draw, tested), then changes one field.
  - `cu.` overrides: `RoundGenes.cu`, keyed `<key of P>|<out|in|rep>|<shard>`, text `cu.<key of P>=<scope>:<shard>:<level>`
    on the `round` line; read before the keyed draw in catch-up (Reach), composition (Inside) and reply catch-up
    (Reply). A round's mode still decides whether that side is drawn at all (LV_LEVEL sets QUIET to FULL).
  - `suspect <label> on|off|<variant>` lines: on/off override the keyed chance; a variant applies to every shard
    where it is not void.
  - Operators (zero weight unless the options' delivery is LEVELS; anchors/suspect only if enabled): LV_ROUND 3
    (one field of a slot round: cut one step on ONE/QUORUM-1/QUORUM/FAST(PA only)/ALL, or the RANDOM fraction, cut
    seed, fate, order seed, mode or mode seed, reply one step), LV_ANCHOR 1 (level one step, kind one step, side,
    or any/all), LV_SUSPECT 0.5, LV_LEVEL 1 (a random (S, P, scope, shard) override, set rather than stepped).
    Only occurrence #0 of slot rounds is targeted.
- **Step 8 as built, 8b (`f2c23c4c`).**
  - `RoundEngine.materialised()`: the run's schedule (as it began; the director may redraw genes mid-run) plus an
    explicit `round` line for every round opened (with `shards=` where its keyed draw was per shard), an `anchor`
    line for every anchored flow and fault (`F<i>`), and `suspect on|off` for every recovery. Its replay takes the
    same decisions (`DirectedBurn.assertLevelsMaterialised`, in DirectedBurnTest). This is the LEVELS extraction
    of a director run; Minimisation then strips what detection does not need.
  - Minimisation: groups (every round / anchor / suspect line back to its draw; no `cu.` overrides), then singly
    (each line, each `cu.` entry). Residue counts explicit rounds, overrides, anchors, suspect lines.
  - Relaxation (`RELAXATIONS`): `levels-cuts`, `-order`, `-modes` (drops `cu.`), `-replies` redraw that field of
    every explicit round from a fresh seed; `levels-anchors`, `levels-suspect` redraw those; `levels-all` is a new
    seed with no explicit lines.
  - **Fix found by the replay test:** an ALL cut of a round without shard genes returned the in-flight recipients
    only, without the sender (which sends to itself locally). Every other cut has the sender since 5b. It mattered
    for compositions of replies to that coordinator.
- **Step 7 as built (`09b496f4`).**
  - `perShard <chance>` line (from `Options.perShardChance`, 0.5 at the bench defaults; absent 0): per round,
    keyed (`u + 10`), its shards after the first draw their own cut level (and fraction), fate and reply level
    (keyed by shard index). Explicit: `shards=<cut>[:f]/<fate>/<reply>,...` as the last token of a `round` line.
  - Fates outside the cut by the recipient's first shard (in the transaction's shard order). The suspect round's
    reply level stays QUORUM in every shard.
  - Anchors may name one shard (`s<i>` scope; explicit only, the keyed draws stay any/all 0.5).
  - Already per shard before 7: catch-up and composition levels, the reply catch-up, the suspect variant.
- **Step 6 as built (6a `ed9632d7`).**
  - Anchor = (op X, kind PA/AC/CM/AP or END, side sent/delivered/replies, level, any/all shards); keyed by the
    flow's label from `levelsSeed`, or explicit (`anchor <label> T<x>/<KIND>:<s|d|r|e>:<LEVEL>:<any|all>`). Text
    line `anchors <rec weights> <coord weights> <all chance>` turns them on (Options.anchors, default true under
    LEVELS); absent, the steps 2-5 starts apply, so older texts replay.
  - A round kind's level counts the union of X's rounds of that kind at any ballot (a recovery's Accept counts for
    X/AC). Kind fallback: the named kind not sent and a later one sent -> the latest kind sent. VOID levels fall
    down the ladder (to ONE at worst).
  - Recoveries: R's 11 anchors (section 10). A suspect recovery whose anchor is on X's PreAccept uses the suspect
    level (clean SUSPECT_FAST electors) instead; a later anchor stands.
  - Coordinators: op 0 starts at once. Op y > 0 draws X uniformly among ops < y (keyed; keys unknown before issue)
    and one of R's 6 coordinator anchors. Its client submission is held until the anchor is reached **and**, if
    Y's coordinator replicates X, until it has seen one of X's rounds (answer 14: its HLC then exceeds X's t0).
    To make that likely, X's PreAccept cut ranks the not-yet-started coordinators anchored on X first (within the
    cut's level count; electors only for FAST). Deviation: the role is enacted from X's side (its cut), since the
    coordinator is a config gene fixed before the run.
  - FALSE_SUSPECT dissent: at Y's PreAccept event, if Y is anchored on X, conflicts with X and has a higher TxnId,
    and a suspect recovery of X yet to begin draws FALSE_SUSPECT in some shard: Y's cut ranks first the electors X's
    PreAccept is pending to (and has not reached), and X's rounds get no composition at Y's event, so Y reaches
    them first. The recovery's cut then counts them as rejects (they are not clean voters).
  - Quiescence fallback (before the positions tail): held coordinators first, then waiting recoveries; counted.
  - Counted: anchors drawn by kind; reached, kind fallback, quiescence fallback; reached through a release (the
    previous decision released a pending message); coordinators that waited to see X.
  - 6b, crash points: a flow crashes as it sends the round of its slot `crashAfter` (or a later slot, if that one
    is skipped), at that round's send, so the round and all later messages are dropped by the prelude's
    enforcement; earlier rounds' messages stay in flight. Equivalent to the positions model's "crash before slot
    crashAfter's early part". `slotOf` binds rounds to slots as in the positions model.
  - 6b, node faults: each schedule fault isolates once a keyed anchor on its transaction's rounds is reached
    (R's recovery anchor vector; the fault's own op for COORDINATOR/RECOVERER/RECIPIENT targets, else a keyed op;
    explicit `anchor F<i> <spec>`) and its node resolves. RECIPIENT resolves from the round's cut (`late` = not in
    the cut). Within the failure budget, else rejected (counted). Not forced at quiescence.
  - 6b, heals (a fault's, or a crashed node's under `crashNode`): 1 + its fraction x 16 round events after the
    fault (the fraction is the heal part's position), or at quiescence. Deviation: R anchors heals on rounds; an
    event count is simpler and keeps the fraction gene meaningful.
  - 6b, deliveries to an isolated node fail (requests) or drop (replies, recorded lost), as the positions model's
    `deliver`. This was missing: under LEVELS isolated nodes received messages (no isolation was enacted before
    6b, so it never mattered).
  - 6b, fetches: a planned Waiting fetch draws a phase (keyed; `fetchChances` as weights) and anchors on its round:
    UNDECIDED X/PA delivered QUORUM, COMMIT_IN_FLIGHT X/CM ONE, STABLE_IN_FLIGHT X/CM QUORUM-1, DISSEMINATED X/CM
    ALL in every shard. Once reached it starts through a Waiting progress-log run of X at its node (`isAt`), as
    the positions model's start part. Deviation: the fetch gate still governs the tail's unplanned fetches.
- **Step 5b as built (`c51a368e`).** As planned in (b), with these choices:
  - The feature applies to a REC flow's first BEGIN round of its own transaction (entries that start with a
    CheckStatus get it at their later BEGIN). Only under DIRECT starts.
  - **Voters are "clean":** an elector that X's PreAccept reached with no later conflicting transaction's PreAccept
    first (QuorumAudit's hidden-dissent rule: higher TxnId, kinds witnessing). An elector reached by Y first is a
    reject, so it fills a reject place.
  - Cut fill per shard to r: the sender (local, always in Q) first, then non-electors, then clean voters up to k,
    then the other electors (convertible ones, i.e. with X's PreAccept pending, first only if a top-up is needed),
    then voters beyond k if rejects run short (counted "too few rejects").
  - Start: at the top of each decision (so possibly within X's PreAccept window), once X's PreAccept has reached
    suspectFast clean electors per shard (X's coordinator not counted if privileged; ONE where void). Otherwise at
    quiescence, just before the positions tail ("start fallback").
  - The dissent is only measured, not arranged: "dissent held" if electors outside the cut that Y reached first
    number at least e + 1 - (rejects in the cut), at the round's event. Arranging it is step 6.
  - Counted per variant: drawn, void (raw draw absent), enacted or partial (too few voters / too few rejects /
    short), and the state predicted by deliveries (Levels.state). The protocol's actual branch is for the screen
    (QuorumAudit, step 9).
  - Text: two optional tokens at the end of `delivery LEVELS` (suspectChance, suspectWeights); absent means chance
    0, so step 2-5a texts replay.
  - **Fidelity fix (affects steps 2-5a under LEVELS only):** `DirectedNetwork` requires `to != self`, so a
    coordinator's request to itself is never in flight and `Round.sent` never has it. Before: cuts counted only
    in-flight recipients, so a cut of level L reached L others plus the coordinator; reply levels missed the local
    reply; `Roles.witness(p, coordinator)` was always false. Now the sender is in every cut and counts where it is a
    replica; its own reply counts in reply levels; `Roles.witness`/`witnessedAt` take the coordinator from the
    round's send (`sentAt`), as QuorumAudit's F. Consequence: a cut of ONE at a replica coordinator is the
    coordinator alone (nothing delivered in the window), so more is deferred (below). Sources (sorter) reads Roles
    too, so its role draws for the coordinator change; it is off by default.
- **Step 2 as built (`36b9a657`), deviations:**
  - Genes are keyed by the round's key (`Round.key`, e.g. `T0:PRE_ACCEPT`), not bound to slots. A round without
    explicit genes draws them from `mix(levelsSeed ^ hash(key))`; explicit genes are `round <key> ...` lines (for
    Extraction and mutations).
  - Order of the liveness rules: waiter releases, then unawaited releases, then the positions tail (timeouts,
    progress log, clock, throttled). R has timeouts before unawaited releases, but the positions tail advances the
    clock before its timeouts. "Drain" counts releases after the work is complete.
  - The sender's own request is always in the cut. Recipients outside the transaction's shards go with the cut.
    A cut level that is VOID for the kind (QUORUM for aux rounds) falls back to ONE, counted.
  - Crash and node-fault genes are inert under LEVELS until step 6 (anchors on round keys).
- **Step 0 as built (`de2b0c9e`).** `Sources` (schedule package) is installed through `Cluster.Directed.sorter(id)`
  (default `SizeOfIntersectionSorter.SUPPLIER`) and `DirectedCluster.sorters`, a holder set by DirectedBurn for the
  schedule director. It is attached when the schedule's `sources` is SORTER. Deviations from R §4.6:
  - **Kind** (FETCH, READ, AWAIT) comes from the stack (`StackWalker`: ExecuteTxn and ExecuteEphemeralRead are
    READ; SynchronousRecoverAwait is AWAIT; FetchData, FetchRoute, MaybeRecover, PrepareRecovery, CheckShards and
    the client's `ListRequest$CheckOnResult` are FETCH). `compare` gets no transaction and no coordination, and no
    API change was wanted.
  - **Context:** the director's last decision (node, and transaction label; a reply or a reply timeout by its
    request's round in `Parts`), bound at the sorter's first sort. A clock advance clears it.
  - **Without a context** (timed work after an advance, local timeouts), the first sort is the default. The sorter
    then binds to the transaction of the first request it sends, so that its retries follow a rank (counted as
    "bound at send"). Recovery awaits always bind at send, since they ask about another transaction than the
    event's.
  - **Genes:** no slot token. The head is drawn once per coordination, by a keyed draw over
    `sourcesSeed ^ salt("src:T<op>.<KIND>")` and (label, kind, node, occurrence). Operator SOURCE_DRAW redraws a
    salt, under seeded mutations. Reason: a sorted coordination is not bound to a slot before it sends.
  - **Rank:** the head role first (preferred), then coverage, then `mix(seed ^ id)`. Roles are read from `Parts`'
    actual deliveries (a coordinator's request to itself counts once sent). They are drawn among those some node of
    the coordination's topologies has; absent ones are counted void-absent.
  - **Roles:** DECIDED (Commit/Stable/Apply/Read delivered), VOTED_UNDECIDED, ACCEPTED_OLDER (an Accept of an older
    ballot only, undecided), UNVOTED; reads X_COORD, STABLE, UNSTABLE; awaits AWAITED_DECIDED and _UNDECIDED. Each
    kind has an ANY.
  - Text: `sources SORTER <seed> <fetch>,.. <read>,.. <await>,..`. Weights are `Schedule.Options`
    fetch/read/awaitSourceWeights (R §10).

### Proposals 8 and 4 (the user's decisions, 2026-11-24): design
- **Order:** 8 first, then 4. Each is built at its legacy value with Fingerprints identical, and committed. One
  final commit flips both defaults and records the new baseline. Proposal 1 is not built; 5 is held.
- **8: configuration genes of the schedule director.** Option `-schedule-config scenario|schedule` (legacy scenario).
  - `Schedule.txnConfig` (one per transaction, drawn last): coordinator role `REPLICA | NON_REPLICA | Y_COORDINATOR`
    by `coordinatorRoleWeights` (0.6/0.2/0.2), plus an index. Votes (with `voteChance`, the scenario's `-votes`):
    count by `voteCountWeights` (one, two, many: 0.45/0.35/0.2, as today's thresholds), each vote's role by
    `voteRoleWeights` (OWN_COORDINATOR, OTHER_COORDINATOR, ELECTOR, NON_ELECTOR, ANY; uniform, as `resolveByRole`),
    and kinds by the drawn reject/far chances, from a seed. Text: `txn <op> coord=<ROLE>:<i> [votes=<u>:<seed>:<reject>:<far>]`.
  - `Schedule.electorates` (`electorateGenes` 8, shard i takes gene i mod 8, drawn last): with `electorateChance` on,
    the size's excess over the minimum by `electorateExcessWeights` (1/1/1, capped at n - 1), members from a seed.
    Text: `electorate <i> <excess>:<seed>`.
  - Resolution: Scenario gets a nullable `ConfigOverride` hook, set only by DirectedBurn for the schedule director
    under `schedule`. Null keeps Scenario's own behaviour byte for byte (its Fingerprint must stay `0eb4d766afcbc06c`).
    The topology's replica sets come from the unshrunk TopologyFactory.
  - Y is the latest earlier transaction that shares a key, else none (Y_COORDINATOR is then void and falls back to
    REPLICA, counted).
  - Operators COORDINATOR, VOTES and ELECTORATE redraw one gene. Genome's configuration mutations of the coordinator
    and votes are inert under `schedule` (noted, not removed: Scenario's genome is frozen).
- **4: compositions (R's 3.1).** Option `-schedule-compositions P` (per-slot chance; legacy 0). Slot token
  `comp=<ref>:<excess>:<pivot>:<index>[:hold]`.
  - Reference sets V(X), A(X), D(X), P(X) and V(Y), read from `Parts` when the round is cut, per shard.
    `excess` is 0, 1 or MAX. `pivot` is one of ANY, OWN_COORDINATOR, OTHER_COORDINATOR, ELECTOR, NON_ELECTOR, SELF.
  - The resolver (ref, excess, pivot, index, round) returns an ordered recipient list. It is a function, so that
    proposal 5 (fetch sources) can call it for an aux round.
  - **Which Y:** a keyed index (`index`) among the conflicting transactions whose reference set is non-empty at the
    cut; void (counted) if there are none.
  - **One pivot suffices:** yes. The rare conjunctions (Q3, Q6) need one distinguished node in an intersection;
    two distinguished nodes arise from two slots' compositions.
  - **Weights:** by slot (see the code when built): REC FIRST V(X) 0.6, V(Y) 0.2, A(X) 0.1, D(X) 0.1; REC ACCEPT
    A(X) 0.5, V(X) 0.3, D(X) 0.2; COORD FIRST V(Y) 0.7, none 0.3; COMMIT/APPLY D(X). Excess 0.5/0.3/0.2. Pivot
    ANY 0.3, the four roles 0.15 each, SELF 0.1. Hold 0.5. Default per-slot chance after the flip: 0.3.
  - **Hold (the user's correction):** the reference round's late parts to cut members outside the reference set wait
    until each cut member has *sent* its reply to this round, not until it is delivered. Built as a generic priority
    constraint on a Part (`Part.after`: a condition evaluated in the pending order, like `deferred`), so that a later
    interleaving layer (with proposal 1) respects it. Unkeepable holds are void and counted, and the liveness tail
    releases them (counted), so that a hold cannot stall a run.
  - Operator COMPOSITION redraws one slot's composition or one of its fields.
- **Hook points for 4** (ScheduleDirector, as of `ebd4b304`):
  - `orderOf` (l.1301) builds a round's recipient order. The composition replaces it when present, as relations do.
  - `relate` (l.1095) and `pivotOf` (l.1136) show how a footprint and a pivot are applied; generalise them.
  - `earlyOf` (l.847) cuts per shard from the order, so per-shard compositions fit there: excess is applied by
    placing ref members first or last per shard.
  - The pending loop in `decide0` (the `head.deferred = true` sites, l.2026/2060/2104) is where a held part
    is skipped. Give `Part` a nullable `after` condition ("every cut member of round R has sent its reply"), which
    `Parts`' Round records can test via `replied` (sent), not `replyDelivered`.
  - The liveness tail must release holds (counted), before its other actions.
- **Measurement:** QuorumAudit (cherry-picked from track-R `4dd4dafe`) for the conjunction rates Q3, Q6 and Q8, at keys
  1 and 2. Then a control smoke, and a request (controls first, keys 1 and 2).

### R-review round: as built (2026-11-24)
- **Step 1 (`edc1ba94`):** the generator's hard-coded chances are `Schedule.Options` fields at their old values
  (`probeFirstChance`, `recoveryProbeKindWeights`/`coordinatorProbeKindWeights`, `stanceAvoidChance`,
  `faultLateChance`, `faultRecoveryWeights`, `faultCountWeights` (null: uniform), `selectorAvoidChance`,
  `selectorFlowChance`, `relationOwnChance`/`relationOtherChance`, `relationReverseChance`,
  `relationPartnerFirstChance`, `relationModeSpread`, `scatterParts`, `metaGroupChance`/`metaShapeChance`).
  - One generic CLI option instead of one per field: `-schedule-params name=value,...` (arrays `/`-separated;
    any public primitive or float[] field of Options, by reflection). It covers the Options fields that had no CLI
    option too (`coordinatorCrashChance`, `shapeWeights`, `healChance`, ...). Printed when given.
  - Pitfalls found: `random.pick(a, b)` draws differently from `random.nextInt(2)` in this RandomSource (the
    Fingerprint changed until the two-way pick was kept). Coins stay `nextBoolean` at 1/2 (`Schedule.coin`); uniform
    weights stay the old uniform picks (`Schedule.index`).
  - Mutation internals: named static constants in `Mutations` (search, not the generator's distribution); its
    equal-odds choices stay coins. Director bounds (`MAX_REPEATS`, `MAX_PROGRESS_LOG_RUNS`, `MAX_START_ATTEMPTS`) were
    already named; left as constants (liveness bounds, not distributions). Vote internals (Scenario/Genome) not
    touched (R's 8, on hold).
- **Step 2 (`a2fc6523`):** `Schedule.salts` (text `salts k=v,...`), xored into the seeded draws: `adhoc:T<op>.<KIND>`
  (an op's adhoc flows of a kind: genes and aux positions), `fetch:T<op>@<PHASE>` (every node's phase draw),
  `plog:T<op>`. Operators ADHOC_FLOW, FETCH_DRAW, PROGRESS_LOG_DRAW redraw one salt; weight 0 unless
  `-schedule-seeded-mutations true` and the feature is on.
  - Decision: keyed by (op, kind) or (op, phase), not by full label or node, since mutations see no run, so they
    cannot know which labels or nodes will occur; and salts *redraw* within the distribution rather than flip a
    decision (a flip of a 0.05 draw leaves the generator's distribution).
- **Step 3 (`6563c628`):** `tailActionChance` (0.5, coin; text when not 0.5). `-schedule-tail-keyed`: the tail picks
  (unscheduled, throttled releases, local timeouts) by least `mix(tailSeed ^ key)`, key = round label/kind/occurrence,
  endpoints, message type (a timeout's describe()). Inventory (500 control runs): all pass; keyed picks in 33% of
  runs, all throttled releases (adhoc leaves no unscheduled messages).
- **Step 4 (`04526b5f`):** `-schedule-start-gene`: `FlowGenes.startIndex` (`startIx=`), START_NODE operator; also
  recoveries added by RECOVERY or resize get the drawn-last recovery genes (they had none: an added recovery under
  role had no placement, under shard no shard). Inventory (400 runs): pass; relation shares unchanged.
- **Step 5 (`73a375ba`):** `-schedule-crash-node P`: `FlowGenes.crashNode` (+ `crashHeal` u, a fraction of the
  interval after the crash; token `crashNode[=u]`), drawn last per crashing flow; at the crash the director isolates
  the node as a node fault does (same failure budget, else "crash node rejected"), and the heal is a NODE_HEAL part
  of a synthetic, already-taken fault. CRASH_NODE operator. Liveness: at 0.5 and keys 1 and 2, 800 control runs pass;
  clients lost 10% of runs (3% without), as unhealed nodes take replicas away.
- **Step 6 (`a4a7fa0f`):** `-schedule-slow-key round`: slow iff `mix(slowSeed ^ hash(flow label/ballot/kind#occurrence@recipient))`
  < density. Density per run unchanged (65.3 vs 65.7 slow planned per run). No role weights.
- **Step 7 (`2a9254af`):** `-schedule-adhoc-options run`: the harness sets `ScheduleDirector.runOptions =
  schedule.options(scenario options)`; adhoc flows draw with them plus `Schedule.drawSlotFeatures` (probes, late
  replies, scatter; not selectors/relations). 4.4 features per adhoc Home flow, as 4 x (0.3 + 0.3 + 0.5) predicts.
- **Step 8 (`b6fcf1c1`):** `-schedule-electorate-cuts`: a COORD's fast PreAccept MINIMAL/ONE_SHY cut, in a shard with
  non-electors, takes electors first (drawn order; probe still first), then non-electors; the coordinator counts
  only if an elector. Not applied to recovery cuts (see Decisions). The bench's control config draws no electorates
  unless `-electorates` is given; at the bench's 0.7 it acts in 17-22% of runs (2.9-3.5 cuts per such run).
- **Step 9 (`43fbc646`):** `-schedule-per-shard P`: `SlotGenes.shardShapes/shardFractions/shardFates`
  (`Options.shardGenes` 3, for shards after the first, modulo; token `shards=<shape>:<fraction>:<fate>,...`). A late
  recipient's fate is its first shard's. CUT/FATE mutate the slot's own or one shard's gene; PER_SHARD toggles. At
  keys 1 a no-op; at keys 2, 11.3 per-shard cuts per run.
- **The flip (`e02cb020`):** defaults `role`, `shard`, `phase`, seeded mutations, keyed tail, start gene, crash node
  0.1, electorate cuts, per-shard 0.5, adhoc options run, slow key round. Always printed for the schedule director;
  `legacyScheduleArgs` maps absence to legacy (options now matched with a trailing space: `-schedule-slow` is a prefix
  of `-schedule-slow-key`, `-schedule-adhoc` of `-schedule-adhoc-options`). `KnownDetections.LEGACY_REVIEW_ROUND`
  pins the two schedule detections and the fetch-gate tail reproducer. `Schedule.Options`' class defaults stay
  legacy (as before: `ScenarioOptions` sets the effective ones; the adhoc DEFAULT options are the class defaults).
- **Text-carried vs args-carried:** a feature whose draw is recorded in the schedule text (a seed or a token) replays
  from old texts as legacy by itself; genomes regenerated from seeds and lineages (mutations) need the args, so
  every new option still gets a legacy mapping in `legacyScheduleArgs` at the flip.

### R-review round: plan (2026-11-24; nothing built yet)
- **Order:** from cheapest and Fingerprint-neutral to behaviour-changing. Commit after each step.
- **Conventions for each step:**
  - Add the new field to `Schedule.Options`, with its CLI option in `ScenarioOptions`.
  - A legacy value means the draw code is unchanged. Drawing happens at the end of `Schedule.random` and only when
    enabled.
  - The schedule text line or flow token is written only when it is not legacy.
  - Add a `DirectedBurn` reproducibility line. Add an Inventory stat counting its enactment.
  - Add the option to the parameter list (Design, "Probability parameters").

1. **(10) Named constants, Fingerprint-neutral.** Each constant becomes an Options field at today's value, with the
   draw code otherwise unchanged.
   - From the hard-coded list in "Probability parameters": Schedule.java l.338, 1255, 1551, 1571/1573, 1644/1646,
     1653/1660; Meta l.201/248; the Mutations internals.
   - Plus R's list: `probeKindWeights`, `faultLateChance`, `faultRecoveryWeights`, `faultCountWeights`,
     `relationDrawChance`, `relationOwnChance`/`relationOtherChance`, `relationPartnerFirstChance`,
     `relationModeSpread`, `selectorFlowChance`, `selectorAvoidChance`, `scatterParts` 6, `maxRepeats` 8,
     `maxProgressLogRuns` 4, the vote internals, the mutation internals.
   - Pitfall: a 0.5 coin coded as `nextBoolean()` must stay `nextBoolean()` at 0.5, and `decide(p)` otherwise, as
     `fastQuorumChance` does (l.1138). Otherwise the stream changes.
   - Also CLI options for the Options fields that have none: `coordinatorCrashChance`, `secondRecoveryChance`,
     `competingRecoveryChance`, `firstRecoveryCrashChance`, `waitingChance`, `shapeWeights`, `lateFateWeights`,
     `targetWeights`, `healChance`, `maxFaults`, `fastQuorumChance`, `stanceOtherChance`, `minSlow`/`maxSlow`,
     `relationModeWeights`, `pivotWeights`.
   - Vote internals live in Scenario/Genome, outside this package. Name them only if that is local. Otherwise note
     it as part of R's 8, which is not to start.
   - Check: Fingerprints identical.
2. **(10b) Mutation operators for the seeded draws:**
   - ADHOC_FLOW: redraw one adhoc flow's genes, keyed by its label. This needs a per-label override map in the
     schedule text, e.g. `adhocOverride <label> <salt>`.
   - FETCH_FLIP: flip one (txn, node, phase) fetch draw. Text: `fetchFlip <label>@<node>@<phase>`, applied in
     `isFetchGated`.
   - PROGRESS_LOG_DRAW: likewise, a salt per key's run.
   - Each weighs 0 unless its seed is set. Existing operator weights are unchanged, so with the feature off the
     pick is unchanged. Keep the zero-weight operators at the end of the enum (see `Schedule.pick`'s last-element
     fallback).
3. **(12) Tail choices as parameters:**
   - `tailReleaseChance` 0.5 (ScheduleDirector l.2122; keep `nextBoolean()` at 0.5).
   - `-schedule-tail-keyed true|false` (legacy false): unscheduled-message and local-timeout picks in the tail by a
     hash of the message key instead of `random.pick`. That changes the Fingerprint when on.
   - Conflict with R's 1: none (the tail is outside `take()`). But if 1 is adopted, the same key function should
     serve both.
4. **(6) The start node's own gene:** `-schedule-start-gene true|false` (legacy false).
   - Each REC flow gets `FlowGenes.startIndex` (flow token `startIx=`), drawn last.
   - `startNodeOf` then uses `mix(startIndex)` instead of `slots[0].orderSeed` for ANY and the start roles. So
     RECIPIENTS no longer moves the start node.
   - A mutation operator START_NODE redraws it. Under `role`, `placeIndex` already plays this part, so the gene
     applies to `replica`, `witness` and the start roles.
5. **(7) Crash takes the node down:** `crashNodeChance` (`-schedule-crash-node`, default 0).
   - Each crash gets `crashNode` (flow token `crashNode`), drawn last. At the crash, the director also isolates the
     node, with a heal drawn as for faults (`healChance`) and recorded in the text.
   - Default meaning unchanged: the coordination ends and the replica keeps answering.
   - Check at keys 2 that an isolated coordinator replica does not starve the tail: the heal comes, or the tail runs
     as for isolation faults.
6. **(9) Slow replies by round and recipient:** `-schedule-slow-key message|round` (legacy message).
   - Under `round`: a reply is slow iff `mix(slowSeed, flow label, round key, recipient)` < the density. The round
     key is `Parts`' (flow, ballot, kind, occurrence).
   - No role weig