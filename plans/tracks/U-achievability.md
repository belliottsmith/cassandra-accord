# Track U: achievability of the target (shareable notes)

Owner: Track U agent (branch `track-U`). UNSEEN specifics are sealed in `directedburn/heldout/unseen/` (outside every
repository); here, per UNSEEN fault, only: reachable in scope (yes/no/unknown), how shown, approximate per-run
probability under the default generator.

## Status
- Sessions 1-3 (2026-11-20 to 2026-11-23). Tool `Achievability` + `schedule.Families` built (measurement only;
  Fingerprints identical).
- Task 1 (TUNED): complete (R1-R4: replays, adapted routes, families at 200 and 2,000 samples, structure +
  calibration against completed `stack1-slowscatter` + `stack2`).
- Task 2 (UNSEEN, sealed in `directedburn/heldout/unseen/`): complete (all 6 faults analysed: 3 reachable in scope
  with reproducers under today's mechanics; 3 unreachable as harm in scope; R5).
- Sessions 4-5 (2026-11-26): merged `directed-burntest` `d8544e22` (`3af7f979`); updated `Achievability` + `Families`
  for `LEVELS` and `FetchGate.PHASE`; re-verified all legacy sealed reproducers at `3af7f979`; established and sealed
  new reproducers under the current defaults (`-schedule-delivery levels -schedule-levels-defaults 4`, options printed
  explicitly) for all 3 reachable UNSEEN faults; added the sealed held-out fingerprint gate
  `directedburn/heldout/unseen/fingerprint.sh` (`FINGERPRINT heldout-unseen matched=8/8 (current=4/4 legacy=4/4)
  combined=930e19eb1cd8643e current=f53cf6b2fea46480`).
- Session 6 (2026-11-27): merged `track-A` `5245d2da` (generation 5 re-baselining); re-established all sealed UNSEEN
  reproducers under generation 5 (`-director schedule -schedule-defaults 5`: 3 explicit schedule texts rewritten in the
  generation-5 vocabulary, each detecting 30/30 director seeds with 0/30 control failures, plus 1 Scenario reproducer
  replaying unchanged), keeping the pre-rebaseline (generation 4) and legacy (positions) material sealed and labelled;
  updated `directedburn/heldout/unseen/fingerprint.sh` (`FINGERPRINT heldout-unseen matched=4/4 (current=4/4)
  combined=f53cf6b2fea46480 current=f53cf6b2fea46480` at `5245d2da`, auto-selecting `pre-rebaseline` / `legacy` at older
  commits).
- Session 7 (2026-11-28): merged `track-A` `40389ae5` (`6a530f95`); built `RecoverAwaitDiagnosis` and completed the
  step-by-step harm-route, generation-5 funnel (20,000 runs), pre-rebaseline schedule reconstruction, statistical
  comparison (`3/24` vs `0/20`), and general recommendations for `recover-await-committed` (R6).
- Session 8 (2026-12-05): merged `directed-burntest` `7c3c38af` (`f18ad29e`, generation 6 re-baselining); re-established
  all sealed UNSEEN reproducers under generation 6 (`-director schedule -schedule-defaults 6`: 3 explicit schedule texts
  rewritten in generation 6 with `late=SEQUENCE`, `seqClock=TAIL`, `seqFate=TOTAL`, `idle=JUMP`, `placeCoord=LOW`,
  `fateModes`, `relations`, and `laws`, each detecting 30/30 director seeds with 0/30 control failures, plus 1 Scenario
  reproducer replaying unchanged), keeping the generation-5 (`gen5`), pre-rebaseline (`pre-rebaseline`, generation 4),
  and legacy (`legacy`, positions) material sealed and labelled; updated `directedburn/heldout/unseen/fingerprint.sh` to
  verify `-schedule-defaults 6` on current schedule lines and hash the recorded options (`FINGERPRINT heldout-unseen
  matched=4/4 (current=4/4) combined=559629dd5073fdd8 current=559629dd5073fdd8` at `7c3c38af`, `matched=7/7
  (current=4/4 legacy=3/3) combined=95a9c0b9e213caea current=559629dd5073fdd8` with `--with-gen5`, and auto-selecting
  `gen5` / `pre-rebaseline` / `legacy` at older commits). (Note: while grepping UNSEEN fault enum constants in main code,
  a shared line in `CommandsForKey.java:1683` showed the enum name `H2_22`; no `H2_*` site or config was read.)

## Decisions
- **"Stale" minimal schedules were not stale.** Re-extraction (`ScheduleExtract -minimise true`, `bench/U-minimal`)
  of medium-path-quorum gives a byte-identical schedule body; all three re-extracted schedules detect 5/10 over
  director seeds (the minimisation threshold), and the old files detect at the same rate under `Achievability`
  (old medium-path-quorum 13/20, new 13/20). The "no longer detects" in F's overview most likely came from one replay
  per schedule (the genome's own director seed); minimal schedules detect only ~50% of director seeds by construction.
- **Minimal schedules run under the stage-2 mechanics,** not today's: a parsed schedule without `bind`/`starts`/
  `crashEndsCoordination`/`fetchGate`/`adhoc` lines binds genes by kind, starts recoveries from the progress log, has no
  fetch gate, etc., whatever the command line says. So replaying them measures stage-2 achievability. `Achievability`
  converts them (`Families.withMechanics`): ORDER binding (slots with parts compacted to the front, crash index
  remapped), DIRECT starts, crash ends coordination, fetch gate `disseminated`, adhoc seed; each alone and all together.
- **Adapting a route to today's mechanics** (`-adapt N`): search the start nodes of recoveries the progress log placed
  (no explicit `node=`), jointly, for each entry point (`via` PREPARE/RECOVER, or MaybeRecover); keep the best over N
  director seeds. Written to `bench/U-today/<fault>.today.schedule` (self-describing: mechanics lines included).
- Gene families "as today's generator would" (`Achievability` FAMILY line), each relative to the adapted route's own
  baseline under today's mechanics: `order` (Relaxation.order: sorted uniform chains, other parts uniform after the
  first), `recipients` (uniform per-slot order; selectors and stances are off by default), `start-nodes` (the
  director's choice, node=-1), `fault-targets` (`Schedule.fault` redrawn, position and heal kept), `via` (MaybeRecover
  0.1, then RECOVER 0.6 / INVALIDATE 0.15 / PREPARE of all recoveries), and `all` together. Structural genes (which
  flows exist, crashes, cut sizes, fates, a fault's existence) are estimated separately (below).

## Results

### R1. Replays of the minimal schedules (30 director seeds each; `bench/U-today/replay.out`)
Detections without control failures, of 30. `stage2` = the mechanics the schedule was extracted with; one column per
today's mechanic alone; `today` = all (recoveries via PREPARE, as Scenario's were); then all with via RECOVER.

| fault | stage2 | +order | +direct | +crash_ends | +gate | +adhoc | today | today, via RECOVER |
|---|---|---|---|---|---|---|---|---|
| committed-no-wait | 16 | 16 | **0** | 16 | 16 | 16 | 0 | 0 |
| discard-preaccept-deps | 11 | 11 | **2** | 11 | 11 | 11 | 2 | 2 (MaybeRecover: 11) |
| fast-quorum-medium-path | 15 | 15 | **0** | 15 | 15 | 15 | 0 | 0 |
| instability | 15 | 13 | 23 | 15 | 15 | 15 | 24 | 24 |
| medium-path-quorum | 16 | 16 | **0** | 16 | 16 | 16 | 0 | 0 |
| not-accept-precommitted | 13 | 13 | **0** | 13 | **0** | 13 | 0 | 0 |
| privileged-commit-fail-stable | 18 | 18 | 20 | 18 | 18 | 18 | 20 | 20 |
| privileged-coord-wp | 20 | 20 | 20 | 20 | 20 | 20 | 20 | 20 |
| privileged-skip-earlier-wait | 23 | 23 | 24 | 23 | 23 | 23 | 24 | 24 |
| propose-no-mark-unstable | 17 | 16 | **0** | 17 | 17 | 17 | 0 | 0 |
| recover-accept-skip-wait | 18 | 18 | 25 | 18 | 18 | 18 | 25 | 25 |
| recover-await-committed | 16 | 16 | **0** | 16 | 16 | 16 | 0 | 0 |
| rejected-no-medium-path | 30 | 30 | 30 | 30 | 30 | 30 | 30 | - |
| stable-fast-ignore-promised | 18 | 18 | 18 | 18 | 18 | 18 | 18 | 18 |

- Every minimal schedule still detects under its own (stage-2) mechanics: 14/14 TUNED (plus the UNSEEN one, sealed).
- ORDER binding, crash-ends-coordination and adhoc genes are neutral on every route. **DIRECT starts break 7 of 14
  routes** as written, and the fetch gate breaks not-accept-precommitted's.

### R2. Routes adapted to today's mechanics (`bench/U-today/adapt*.out`, 8 seeds per candidate)
- The DIRECT breakage is mostly **which node a recovery starts at**: the progress log had placed it, and the
  director's own choice (a uniformly random replica) differs. With an explicit start node the route detects 8/8 again
  for committed-no-wait, fast-quorum-medium-path, medium-path-quorum, propose-no-mark-unstable and
  recover-await-committed. The fraction of start-node combinations that work: 1/5, 1/7, 12/25, 1/5, 1/5.
- discard-preaccept-deps: no start-node combination works (best 2/8 of 125) with Node.recover or Recover.recover; its
  route needs its recoveries **started through MaybeRecover** (7/20 with MaybeRecover on all three; stage2 11/30).
- not-accept-precommitted: **its route needs a Waiting fetch before dissemination,** which the fetch gate forbids
  (0/30 under the gate whatever the entry point; 5/8 without the gate, with via RECOVER; `bench/U-today/nogate`).
  Under today's defaults this route is closed; the fault may still be reachable by another route (the liveness tail
  runs gated fetches when nothing else can proceed).
- privileged-coord-wp, privileged-skip-earlier-wait, recover-accept-skip-wait: unchanged (6/8, 4/8, 7/8).

### R3. Gene families on the adapted routes, today's mechanics (`bench/U-today/families*.out`, `units-swap.out`, `units-withheld.out`, `quick/units.out`)
FAMILY: each family redrawn as today's generator would, 200 samples, fraction detecting relative to the route's
baseline ("0" = none of 200, i.e. below ~1/150 of baseline). UNITS: the family decomposed into units redrawn alone
(each slot's recipients; each recovery's start node, as a uniformly drawn replica with the flow's explicit orders
kept relative to it, `start-swapped`; each part's position), 100 (quick: 60) samples per unit; the product assumes
the units independent, which **over-estimates order** (e.g. committed-no-wait: product 0.095, joint 0/200).

| fault | baseline | order | recipients (joint; unit product) | start node (swapped product) | fault targets | via | all |
|---|---|---|---|---|---|---|---|
| committed-no-wait | 200/200 | 0 | 0; 7.5e-4 | 0.14 | 1 | 0.64 | 0 |
| discard-preaccept-deps (MaybeRecover) | 72/200 | 0 | 0.13; 0.14 | 0.45 | 1 | 0.28 | 0 |
| fast-quorum-medium-path | 200/200 | 0 | 0; 9e-7 | 0.12 | 1 | 0.68 | 0 |
| medium-path-quorum | 200/200 | 0.09 | 0.15; 0.20 | 0.51 | 0.52 | 0.92 | 0.005 |
| privileged-coord-wp | 117/200 | 0.009 | 0.11; 0.10 | 0.70 | 1 | 0.91 | 0.017 |
| privileged-skip-earlier-wait | 139/200 | 0 | 0.04; 0.05 | 0.66 | 0.18 | 0.86 | 0 |
| propose-no-mark-unstable | 200/200 | 0 | 0; 2.6e-4 | 0.36 | 0.13 | 0.70 | 0 |
| recover-accept-skip-wait | 145/200 | 0.034 | 0; 3.9e-4 | 0.74 | 1 | 0.72 | 0 |
| recover-await-committed | 200/200 | 0 | 0; 1.3e-3 | 0.14 | 1 | 0.64 | 0 |
| not-accept-precommitted (no gate) | 63/200 | 0 | 0; 8e-6 | 0.87 | 1 | 0.57 | 0 |
| quick: instability | 144/200 | 0.07 | 0.05; 0.035 | 1 | 1 | 0.79 | 0 |
| quick: privileged-commit-fail-stable | 200/200 | 0.015 | 0.41; 0.38 | 0.67 | 1 | 0.94 | 0.015 |
| quick: rejected-no-medium-path | 200/200 | 0.44 | 0.28; 0.23 | 1 | 1 | 1 | 0.25 |
| quick: stable-fast-ignore-promised | 200/200 | 0.075 | 1; 1 | 0.67 | 1 | 1 | 0.015 |

- **Order and recipients bind** on every hard route: joint order below 1/150 on 7 of 10, recipients below 1/150 on
  5 (unit products 1e-3 to 1e-6: 5-11 binding units each). Start nodes cost 0.1-0.7 once relative to the explicit
  orders (the raw `start-nodes` 0 is an artefact: explicit orders name node ids, so moving the start breaks them).
  Fault targets bind only where a node fault is in the route (privileged-skip-earlier-wait 0.18,
  propose-no-mark-unstable 0.13, medium-path-quorum 0.5). The entry point (`via`) costs 0.6-0.9, except
  discard-preaccept-deps (MaybeRecover needed: 0.28).
- Withheld replies (requests delivered, replies never) matter on 1-2 slots per route (`units-withheld.out`: delivering
  them keeps < 0.5), and not on 52 other slots: a reply must stay away from a recovery's or a coordinator's round.

**Joint factors at 2,000 samples** (`bench/U-today/joint1.out`, `joint2.out`; relative to the baseline; "<" = none
detected, i.e. below ~1/(baseline count)):

| fault | order | recipients | all |
|---|---|---|---|
| committed-no-wait | 2.5e-3 | 5e-4 | < 5e-4 |
| discard-preaccept-deps | 2.7e-2 | 0.11 | 1.6e-3 |
| fast-quorum-medium-path | 1e-3 | < 5e-4 | < 5e-4 |
| medium-path-quorum | 0.11 | 0.16 | 3.5e-3 |
| privileged-coord-wp | 2.6e-2 | 0.10 | 4e-3 |
| privileged-skip-earlier-wait | 1.5e-3 | 8.4e-2 | < 7e-4 |
| propose-no-mark-unstable | < 5e-4 | 5e-4 | < 5e-4 |
| recover-accept-skip-wait | 5.3e-2 | 7.6e-4 | < 7.6e-4 |
| recover-await-committed | < 5e-4 | < 5e-4 | < 5e-4 |

By route: **order binds hardest** for propose-no-mark-unstable, recover-await-committed, fast-quorum-medium-path,
privileged-skip-earlier-wait and committed-no-wait (1e-3 or less); **recipients bind hardest** for
recover-accept-skip-wait, fast-quorum-medium-path, recover-await-committed, propose-no-mark-unstable and
committed-no-wait (5e-4 or less); medium-path-quorum, privileged-coord-wp and discard-preaccept-deps are the mildest
(all together 2-4e-3).

### R4. Structural genes, and a calibration that fails (`bench/U-today/structure.py`)
`structure.py` multiplies the generator's probabilities for the route's structure (rules in its docstring:
transaction skeleton, crash index, cut sizes, late fates and scatter, needed withheld replies as slow replies,
replies apart as late replies, faults), giving a pessimistic..optimistic range. It does **not** include the genome's
protocol configuration (electorates, injected votes, gates, transaction count).

| fault | structure | x joint families (all, or product bound) | route estimate | observed per run (stack1 + stack2, 16 x 600s) |
|---|---|---|---|---|
| committed-no-wait | 1.6e-12 .. 9.4e-10 | < 5e-4 | < 5e-13 | 1.0e-7 (1/9.6M) |
| discard-preaccept-deps | 1.0e-11 .. 2.6e-9 | 1.6e-3 | 2e-14 .. 4e-12 | 1.3e-5 (16/1.2M) |
| fast-quorum-medium-path | 1.2e-11 .. 8.3e-9 | < 5e-4 | < 4e-12 | < 9.7e-8 (0/10.3M) |
| medium-path-quorum | 2.4e-8 .. 8.4e-7 | 3.5e-3 | 8e-11 .. 3e-9 | 4.4e-7 (4/9.1M) |
| privileged-coord-wp | 4.4e-5 .. 5.1e-4 | 4.0e-3 | 2e-7 .. 2e-6 | 2.0e-7 (2/9.8M) |
| privileged-skip-earlier-wait | 1.7e-10 .. 9.0e-9 | < 7e-4 | < 6e-12 | 8.6e-7 (7/8.1M) |
| propose-no-mark-unstable | 2.7e-12 .. 1.9e-10 | < 5e-4 | < 1e-13 | < 9.9e-8 (0/10.1M) |
| recover-accept-skip-wait | 2.3e-11 .. 1.6e-9 | < 7.6e-4 | < 1e-12 | 1.0e-6 (8/7.8M) |
| recover-await-committed | 2.2e-12 .. 9.4e-10 | < 5e-4 | < 5e-13 | < 1.0e-7 (0/10.0M) |
| quick: instability | 2.8e-9 .. 6.6e-6 | ~4e-3 (product) | 1e-11 .. 3e-8 | 3.1e-5 (A6-quick) |
| quick: privileged-commit-fail-stable | 9.1e-5 .. 2.4e-3 | 1.5e-2 | 1e-6 .. 4e-5 | 3.9e-4 |
| quick: rejected-no-medium-path | 2.7e-2 .. 1.6e-1 | 0.25 | 7e-3 .. 4e-2 | 3.2e-4 |
| quick: stable-fast-ignore-promised | 7.4e-4 .. 2.2e-2 | 1.5e-2 | 1e-5 .. 3e-4 | 2.7e-3 |

**Negative result: a single minimal route's probability does not estimate the generator's rate.** On the quick faults,
where the observed rate is precise, the route estimate is off by 10x to 10^6x (low on three, high on
rejected-no-medium-path, where the missing configuration factor shows). On the hard faults it is 10^2-10^7 below the
observed rate for every fault the generator does detect. So the generator reaches these faults by many routes other
than Scenario's, and "the factor by which the generator falls short" cannot be read off one route's product. What the
route analysis does show is *which families bind* on a known route (above), and that every TUNED fault has at least
one route that today's mechanics can enact (except not-accept-precommitted under the fetch gate).

### R5. UNSEEN achievability summary (aggregates only; specifics and names sealed in `directedburn/heldout/unseen/`)

Sealed held-out fingerprint gate at `7c3c38af` (`f18ad29e`, generation 6; `directedburn/heldout/unseen/fingerprint.sh`; auto-selects `gen5` / `pre-rebaseline` / `legacy` at older commits, or via `--with-gen5` / `--gen5` / `--pre-rebaseline` / `--legacy`):
- Default / `--current` (3 generation-6 schedule reproducers at `-schedule-defaults 6` + 1 Scenario reproducer):
  `FINGERPRINT heldout-unseen matched=4/4 (current=4/4) combined=559629dd5073fdd8 current=559629dd5073fdd8`
- With `--with-gen5` (4 current + 3 generation-5 schedule reproducers at `-schedule-defaults 5`):
  `FINGERPRINT heldout-unseen matched=7/7 (current=4/4 legacy=3/3) combined=95a9c0b9e213caea current=559629dd5073fdd8`
- With `--gen5` (or at generation-5 commits `5245d2da..c7937221`):
  `FINGERPRINT heldout-unseen matched=4/4 (current=4/4) combined=f53cf6b2fea46480 current=f53cf6b2fea46480`

| UNSEEN subset (of 6) | reachable under current defaults (`-schedule-defaults 6`) | how shown | observed per-run rate (default generator) |
|---|---|---|---|
| Reachable fault #1 (1/6) | **yes** | sealed schedule reproducer under `-schedule-defaults 6` (30/30 director seeds; control 0/30; 2,000-sample `levels-all` 1/2,000) + Scenario reproducer + default-generator detections across levels/sequence benchmarks (`gen5`, `pre-rebaseline`, and `legacy` also sealed) | ~`5e-7` to `1.5e-6`/run under levels/sequence (e.g. 2/4 trials in `A34`, 9/16 in `F53-P`, 6/16 in `F53-S4bO`, act ~`6e-4` to `8e-4`/run; 0/8.2k runs in 20s gen-6 check) |
| Reachable faults #2–#3 (2/6) | **yes** | sealed schedule reproducers under `-schedule-defaults 6` (each 30/30 director seeds; control 0/30; `gen5`, `pre-rebaseline`, and `legacy` also sealed) | < `1.1e-7`/run per fault under levels/sequence (0 detections in ~35M runs per fault across `A31..F53` + 20s gen-6 check; act ~`8e-6`/run and ~`1.7e-2` to `2.7e-2`/run) |
| Unreachable faults #4–#6 (3/6) | **no** (1 proved, 2 argued) | 1 proved unreachable as harm in scope by quorum intersection; 2 argued harmless in scope (+ liveness-oracle checks; proofs/arguments in sealed notes, unchanged under generation 6) | 0 detections in ~35M levels/sequence runs per fault across `A31..F53` + 20s gen-6 check (act ~`5e-2` to `1.6e-1`/run) |

### R6. Why `recover-await-committed` (TUNED) is so rare under the default generator (`RecoverAwaitDiagnosis`)

#### 1. The harm route step by step
Let $T_E$ and $T_L$ be two conflicting transactions on key $K$ (at least one a write) with $\text{txnId}(T_E) < \text{txnId}(T_L)$, on a shard $R$ of $r \in \{5, 7\}$ replicas, slow/recovery quorum size $q_s = \lfloor r/2 \rfloor + 1 \in \{3, 4\}$, fast-path electorate $E \subseteq R$ of size $e \in [q_s, r]$, and `Unoptimised` fast quorum size $q_f = \lfloor (r + e - q_s + 2)/2 \rfloor$ (`FaultBench::safe`).
In `Recover.recover()` (`Recover.java:545`), when recovering $T_L$'s fast path (`fastPath` $\in \{\text{Accept}, \text{Unknown}\}$), $T_L$ awaits any earlier transaction $T_E \in \text{simpleWait}$ (which was seen in `BeginRecovery(T_L)` at `Status.AcceptedSlow` or `Status.Committed` with $\text{executeAt}(T_E) > \text{txnId}(T_L)$ and $T_L \in \text{deps}(T_E)$). Without the fault, `awaitSimple` waits for `Until.HasStableDeps`; with `RECOVER_AWAIT_COMMITTED_DEPS`, it waits only for `Until.HasCommittedDeps`.
Because Accord prefers phase over ballot except when `SaveStatus == Committed` (where a later recovery at ballot $b_1 > b_0$ that only saw `AcceptedSlow(b_0)` can re-propose and overwrite `Committed(b_0)`'s `DepsCommitted` before `StableSlowPath` is reached; `Commands.java:417-425`), awaiting `HasCommittedDeps` instead of `HasStableDeps` causes a linearizability / replica-agreement violation if and only if all 7 steps below occur:

1. **Conflicting pair $T_E < T_L$ with narrow initial `PreAccept(T_L)` witness set $W_L$:**
   - $T_L$ does not fast-commit in `COORD(T_L)` (nor reach `Accept(T_L)` at any replica of $Q_{\text{rec}}(T_L)$, which would divert `Recover(T_L)` into `RECOVER_FOUND_ACCEPTED` and skip `simpleWait`).
   - Before $T_E$'s competing recovery `Accept(b_1, T_E)` in Step 5, $T_L$ is witnessed only by a narrow subset $W_L \subset R$ of size $1 \le |W_L| \le r - q_s$ ($\le 2$ for $r=5$, $\le 3$ for $r=7$), containing at least $q_s + q_f - r$ fast-voting electors so that `BeginRecovery(T_L)` does not infer `Reject` (`fastPathRejects` $\le e - q_f$; note $q_s + q_f - r \le r - q_s \iff q_f \le 2(r - q_s)$, which holds for all $(r, e)$, including $r=5, e=5, q_f=4$ where $1 \not> 5 - 4$).
2. **First proposer $P_0$ of $T_E$ (at ballot $b_0$) is bumped to $\text{executeAt}(T_E) > \text{txnId}(T_L)$ and witnesses $T_L$ during `Accept(b_0, T_E)`:**
   - Note that `PreAccept(T_E)` / `BeginRecovery(b_0, T_E)` only computes deps $< \text{txnId}(T_E)$, so `Accept(b_0, T_E)`'s input `partialDeps` **never** contains $T_L > \text{txnId}(T_E)$; replicas in `AcceptedSlow(b_0)` therefore do **not** have $T_L$ stored in `command.partialDeps()`.
   - $P_0$'s `Accept(b_0, T_E, executeAt > T_L)` gathers a slow quorum $Q_{\text{acc}}(b_0, T_E)$ that intersects $W_L$ ($Q_{\text{acc}}(b_0, T_E) \cap W_L \ne \emptyset$). Replicas in $Q_{\text{acc}}(b_0, T_E) \cap W_L$ compute deps $< \text{executeAt}(T_E)$ (`NormalAcceptDepsCalculator`) and return $T_L$ in `AcceptReply.deps`. Because $T_L > \text{txnId}(T_E)$, `Propose.trackStable` (`markUnstableBefore(txnId)`) keeps $T_L$ as a **stable** dep in $P_0$'s `committedDeps`.
3. **$P_0$'s `CommitSlowPath(b_0, T_E, deps \ni T_L)` reaches a partial replica set $C_0$ ($1 \le |C_0| \le r - q_s$) and does NOT stabilise (`COMMIT#2`):**
   - $P_0$ sends `Commit(b_0, T_E, CommitSlowPath)` (`COMMIT#1`), which is applied at a non-empty subset $C_0 \subset R$ (including $P_0$ itself if $P_0 \in R$) of size $1 \le |C_0| \le r - q_s$, placing $r_c \in C_0$ in `SaveStatus.Committed` (`KnownDeps.DepsCommitted`) with `partialDeps().isStableDep(T_L) == true`.
   - $P_0$ does not deliver `StableSlowPath` (`COMMIT#2`) before a competing recovery supersedes $b_0$.
4. **Competing recovery $P_1 = \text{REC}(T_E, b_1)$ ($b_1 > b_0$) recovers $T_E$ from $R \setminus C_0$ and sends `Accept(b_1, T_E)`:**
   - $P_1$ gathers a `BeginRecovery(b_1, T_E)` quorum $Q_{\text{rec}}(b_1, T_E) \subseteq R \setminus C_0$ of size $q_s$ disjoint from $C_0$ (and once replicas in $Q_{\text{rec}}(b_1, T_E)$ promise $b_1 > b_0$, they reject any late `Commit(b_0, T_E)`).
   - Seeing `AcceptedSlow(b_0)` (`RECOVER_FOUND_ACCEPTED`) whose stored `partialDeps` has only deps $< \text{txnId}(T_E)$, `merge.mergeProposal()` omits $T_L$, and $P_1$ sends `Accept(b_1, T_E, executeAt)` without $T_L$.
5. **$P_1$'s `Accept(b_1, T_E)` is processed by a slow quorum $Q_{\text{acc}}(b_1, T_E) \subseteq R \setminus (W_L \cup C_0)$ BEFORE $T_L$'s recovery reaches them:**
   - Any replica in $C_0$ is already `Committed` and replies `AcceptOutcome.Redundant`, which `Propose.onSuccessInternal` counts as a failure ($Q_{\text{acc}}(b_1, T_E) \cap C_0 = \emptyset$).
   - Any replica that has witnessed $T_L$ (via `PreAccept(T_L)`, `BeginRecovery(T_L)`, or `Accept(T_L)`) before processing `Accept(b_1, T_E)` returns $T_L$ in `AcceptReply.deps` ($Q_{\text{acc}}(b_1, T_E) \cap W_L = \emptyset$).
   - **Quorum-union bound:** Since $|Q_{\text{acc}}(b_1, T_E)| \ge q_s$ and $Q_{\text{acc}}(b_1, T_E) \subseteq R \setminus (W_L \cup C_0)$, we must have:
     $$|W_L \cup C_0| \le r - q_s \quad (\text{on } r = 5, q_s = 3\text{: } |W_L \cup C_0| \le 2, \text{ so } |W_L| = 2 \implies C_0 \subseteq W_L!).$$
   - **Pigeonhole interleaving theorem:** Because $|Q_{\text{acc}}(b_1, T_E)| = q_s > r/2$ and $|Q_{\text{rec}}(T_L)| = q_s > r/2$, their intersection is non-empty ($Q_{\text{acc}}(b_1, T_E) \cap Q_{\text{rec}}(T_L) \ne \emptyset$). Since `BeginRecovery(T_L)` immediately marks $T_L$ `PreAccepted` on every replica it visits, **every $r^* \in Q_{\text{acc}}(b_1, T_E) \cap Q_{\text{rec}}(T_L)$ must process `Accept(b_1, T_E)` BEFORE processing `BeginRecovery(T_L)`**!
6. **`REC(T_L)` completes `BeginRecovery(T_L)` and evaluates `RecoverAwait(T_E, HasCommittedDeps)` on $r_c \in C_0$ BEFORE $P_1$'s `Commit(b_1, T_E)` overwrites $r_c$:**
   - Even though `Accept(b_1, T_E)` was already processed on $r^* \in Q_{\text{acc}}(b_1, T_E) \cap Q_{\text{rec}}(T_L)$ before `BeginRecovery(T_L)`, $P_1$ must **not** deliver `Commit(b_1, T_E, deps \not\ni T_L)` to $r_c \in C_0$ until **after** `REC(T_L)`'s `RecoverAwait` reads $r_c$ (in both known levels detections, this window is held open by deferring at least one `AcceptReply` of `Accept(b_1, T_E)` under `replies = LEVELLED`).
   - At $r_c \in C_0$, `until == HasCommittedDeps && knownDeps == DepsCommitted` activates `RECOVER_AWAIT_COMMITTED_DEPS`, sees `isStableDep(T_L) == true` (`RECOVER_AWAIT_REPLY_WITNESSED`), and replies `RecoverAwaitOk.Accept` (`RECOVER_AWAITED_ACCEPT`). (Without the fault, `HasStableDeps` waits until $b_1$ stabilises $T_E$ without $T_L$, then replies `Reject` and invalidates $T_L$.)
7. **Both $T_L$ and $T_E$ commit and apply without witnessing each other:**
   - `REC(T_L)` proposes and commits $T_L$ at $\text{executeAt}(T_L) = \text{txnId}(T_L) < \text{executeAt}(T_E)$ with $T_E \notin \text{deps}(T_L)$; $P_1$ receives its deferred `AcceptReply`s from $Q_{\text{acc}}(b_1, T_E)$ and commits $T_E$ at $\text{executeAt}(T_E) > \text{txnId}(T_L)$ with $T_L \notin \text{deps}(T_E)$, overwriting $C_0$'s `DepsCommitted`. Oracles detect `invariant` (`CommandsForKey` linearizability violation on apply) or `agreement` (`ReplicaAgreement` missing dependency).

#### 2. Per-step funnel under generation 5 (`RecoverAwaitDiagnosis -funnel 20000`, `-seed 81`)

| Step | Condition | Count (of 20,000) | Step factor | Cumulative rate |
|---|---|---:|---:|---:|
| **F0** | 2 conflicting ops ($T_E < T_L$) | `10,028 / 20,000` | `0.5014` | `5.01e-1` |
| **F1** | $T_E$ bumped onto slow path ($> T_L$) / sends `Accept(b_0, T_E)` | `6,972 / 10,028` | `0.6953` | `3.49e-1` |
| **F2** | `RECOVER_AWAIT_SIMPLE`: `REC(T_L)` awaits $T_E \in \text{simpleWait}$ | `327 / 6,972` | **`0.0469` (1/21.3)** | `1.64e-2` |
| **F3** | `RECOVER_AWAIT_COMMITTED_DEPS` activated ($r_c$ at `DepsCommitted`) | `216 / 327` | `0.6606` | `1.08e-2` |
| **F4** | `RecoverAwait` witnessed $T_L$ & accepted (`RECOVER_AWAITED_ACCEPT`) | `206 / 216` | `0.9537` | `1.03e-2` |
| **F5** | $P_0$'s `Commit(b_0, T_E)` not stabilised (no `COMMIT#2` at $b_0$) | `123 / 206` | `0.5971` | `6.15e-3` |
| **F6** | $P_0$'s `Commit(b_0, T_E)` narrow ($1 \le |C_0| \le r - q_s$) | `82 / 123` | `0.6667` | `4.10e-3` |
| **F7** | Later `REC(T_E, b_1 > b_0)` misses $C_0$ and sends `Accept(b_1, T_E)` | `16 / 82` | **`0.1951` (1/5.1)** | `8.00e-4` |
| **F8** | `Accept(b_1, T_E)` gets $\ge q_s$ replies unwitnessed by $T_L$ ($\subseteq R \setminus (W_L \cup C_0)$) | `0 / 16` | **`< 0.06` (~1.5e-3 est.)** | **`~2.4e-7 .. 1.2e-6` est.** |
| **F9** | Detected (`invariant` / `agreement`) | `0 / 20,000` | — | (obs. gen 3/4: `1.2e-7 .. 2.4e-7`) |

**Sub-diagnostics and marginal vs conditional comparisons (`RecoverAwaitDiagnosis -funnel 20000`):**
- **Where and why it narrows — three binding bottlenecks:**
  1. **Bottleneck 1 (`F1 -> F2`, `0.0469`, `21.3x` narrowing):**
     - `COORD(T_L)` must stop at `PRE_ACCEPT` without sending `ACCEPT(T_L)` (`5,203 / 10,028 = 51.9%` of `F0`; a planned crash of `COORD(T_L)` right after `PRE_ACCEPT` has probability `0.5 * 0.25 = 0.125`), and `BeginRecovery(T_L)` must not infer `Reject` (`fastPathRejects` $\le e - q_f$).
     - Simultaneously, when `BeginRecovery(T_L)` visits $Q_{\text{rec}}(T_L)$, $T_E$ must already be `AcceptedSlow` or `Committed` (with $\text{executeAt}(T_E) > \text{txnId}(T_L)$ and $T_L \in \text{deps}$) at some replica in $Q_{\text{rec}}(T_L)$, **and not yet `Stable` or `Applied` at any replica in $Q_{\text{rec}}(T_L)$** (if even one replica in $Q_{\text{rec}}(T_L)$ has $T_E$ at `Stable`/`Applied`, it adds $T_E$ to `simpleNoWait`, cancelling `simpleWait`).
  2. **Bottleneck 2 (`F6 -> F7`, `16 / 82 = 0.1951`, `5.1x` narrowing):**
     - Among the `82` runs in `F6` (where `Commit(b_0, T_E)` is unstabilised and narrow, $1 \le |C_0| \le r - q_s$), `67 / 82` (`81.7%`) do start a later `BeginRecovery(b_1 > b_0, T_E)`.
     - However, **`58 / 67` (`86.6%`) of those later recoveries include at least one replica of $C_0$ in their recovery quorum (`RECOVER_FOUND_COMMITTED`)**, preserving $T_L \in \text{committedDeps}$ and never sending `Accept(b_1, T_E)`!
     - Why? Because $P_0 = \text{coord}(T_E)$ is always in $C_0$ when $P_0 \in R$, and both `placeWeights` (`X_COORD` 0.25, `BOTH` 0.20) and `cutHeadWeights` (`X_COORD` / `P_COORD` / `WITNESS`) actively steer `REC(T_E, b_1)` to start at or query $P_0 \in C_0$ first, while any wide `BeginRecovery` cut (`ALL`, `QUORUM`) that hears from $C_0$ sees `Status.Committed`.
  3. **Bottleneck 3 (`F6/F7 -> F8`, $|W_L \cup C_0| \le r - q_s$ + mid-flight interleaving, `~1,000x` narrowing):**
     - In **all `16 / 16` (`100%`)** of the `F7` runs, by the time `Accept(b_1, T_E)` was sent, `PreAccept(T_L)` had **already** been delivered to $> r - q_s$ replicas (`16 / 16`), leaving fewer than $q_s$ replicas in $R \setminus W_L$.
     - Even before `F7`, among `F4` (`RecoverAwait` witnessed & accepted), `PreAccept(T_L)` was $\le r - q_s$ at `awaitCall` in only **`5 / 206` (`2.43%`)** of `F4` runs (vs **`1,079 / 10,028 = 10.76%`** marginally across `F0`: a **`4.4x` negative correlation**!), and the union bound $|W_L(\text{PreAccept}) \cup C_0| \le r - q_s$ held in only **`1 / 82` (`1.22%`)** of `F6` runs (`0 / 16` of `F7` runs).
     - Why is $|W_L \cup C_0| \le r - q_s$ so rare and negatively correlated with `F4`?
       (i) Under `RoundEngine` (levels), even when `preAcceptCutWeights` draws `ONE` (`0.5` in profile 0), the remainder of `T_L.COORD:PRE_ACCEPT` is released by waiter-release, catch-up, or composition before `Accept(b_1, T_E)` unless `T_L.COORD:PRE_ACCEPT` also draws `fate = DROP`/`FAIL` (`0.30`) or crashes before release.
       (ii) When $|W_L|$ is small ($\le r - q_s$), `BeginRecovery(T_L)` usually encounters $> e - q_f$ elector rejections (`RECOVER_REJECT_INFERRED`) unless $Q_{\text{rec}}(T_L)$ contains almost all of $W_L$ (for $|W_L| = 1$ at $r=5, e \in \{4,5\}$, `BeginRecovery(T_L)` **always** rejects).
       (iii) On $r = 5$ with $|W_L| = 2$, $|W_L \cup C_0| \le 2$ forces $C_0 \subseteq W_L$: the replica(s) where `Commit(b_0, T_E)` landed must be a subset of the 2 replicas that received `PreAccept(T_L)`.
       (iv) Finally, `Accept(b_1, T_E)` must be sent and delivered to $Q_{\text{acc}}(b_1, T_E) = R \setminus (W_L \cup C_0)$ **before** `BeginRecovery(T_L)` (`14 / 16` of `F7` sent `Accept(b_1)` before `RecoverAwait`), **and** its `AcceptReply`s (or `Commit(b_1, T_E)`) must be deferred past `RecoverAwait` (`8 / 16 = 50%` of `F7`).
     - Multiplying the conditional factors from `F6` ($4.1 \times 10^{-3} \times \frac{1}{82} [|W_L \cup C_0| \le r - q_s] \times \frac{16}{82} [F_7] \times \frac{8}{16} [\text{deferred past Await}] \times (0.05\text{..}0.25) [\text{quorum selection \& delivery order}]$) gives an estimated generation-5 detection rate of **`~2.4e-7 to 1.2e-6` per run**, matching the observed pre-rebaseline rate (`1.2e-7 to 2.4e-7`/run).

#### 3. What the generation-4 (`1543139182084792422`) and generation-3 (`-7591234820111947251`) detections had
`RecoverAwaitDiagnosis` reconstructs the exact pre-rebaseline `Schedule` from `directorSeed` (undoing P1's removal of unread positions-era RNG draws in `Schedule.draw` and O2's mode-weight shift) and replays both genomes on the current generation-5 engine:
- **Genome `1543139182084792422` (generation 4: `A31-hard-off` trial 1, `A31-hard-on` trial 1, `A32-hard-on` trial 1):**
  - Shard $R = \{2, 3, 4, 5, 6\}$ ($r = 5, q_s = 3, e = 4, q_f = 4$). `T0` = $T_L$ (`[1,100,0(KR),3]`, `coord = 3`), `T1` = $T_E$ (`[1,90,2(KW),6]`, `coord = 6`, `txnId` inverted).
  - `T0.COORD:PRE_ACCEPT` draws cut `ONE` (to replica `6`) and `fate = DROP` on `{2, 4, 5}` (calls 3-6), so $W_L = \{3, 6\}$ ($|W_L| = 2 = r - q_s$).
  - `T1.COORD` ($T_E$, $b_0 = 0$) witnesses $T_L$ at node `6`, sends `ACCEPT` to `{2, 3, 4, 5}` (calls 14-18), then sends `COMMIT` at call 19 and **immediately crashes after slot 1 (`flow T1.COORD crash=1`)**, dropping all 4 network `COMMIT` messages (calls 25-28) while keeping `Committed(b_0, deps=[T_L])` locally on node `6`! Thus $C_0 = \{6\} \subset W_L = \{3, 6\}$ and $|W_L \cup C_0| = 2 = r - q_s$.
  - `T1.REC1` (`place=X_ONLY`, starts at node `4` $\notin C_0$, ballot $b_1 = [1,101,0,4]$) runs `BEGIN_RECOVER` on `{3, 4, 5}` $\subseteq R \setminus C_0$ (calls 29-34), sees `AcceptedSlow(b_0)`, and at calls 34-38 delivers `T1.REC1:ACCEPT` ($b_1$) to `{2, 4, 5}` = $R \setminus W_L$ **before** `T0.REC1` starts at call 41! Node `6` $\in C_0$ replies `Redundant` (`failed=[6]`), node `5` replies `ok` at call 39, and node `2`'s `AcceptReply` (`deps=[]`) is **deferred (`replies LEVELLED`) until call 132**.
  - At calls 41-58, `T0.REC1` (`place=BOTH`, starts at node `3`) runs `BEGIN_RECOVER` on `{2, 3, 6}` (containing both fast voters `{3, 6}` $= W_L$!), sends `RECOVER_AWAIT` to node `6` $\in C_0$ at call 57, activates `RECOVER_AWAIT_COMMITTED_DEPS=58` (`WITNESSED`), and commits $T_L$ with `deps=[]`; at call 132, node `2`'s deferred `AcceptReply` arrives at `T1.REC1`, which commits $T_E$ at $b_1$ with `deps=[]`.
  - **Replay on generation 5 (`RecoverAwaitDiagnosis`):** With P1's `Schedule.draw` RNG stream restored, varying `tailSeed` (P2 keyed tail) detects in **`65 / 200` (`32.5%`)** of tail seeds (and **`66 / 200`** with generation-5 gap weights on; O2 changes nothing: `65 / 200` with or without O2), with `control` passing (`passed`).
- **Genome `-7591234820111947251` (generation 3: `A22-hard-c2` trial 0, `A26-hard-c3` trial 0):**
  - Shard $R = \{1, 2, 3, 4, 5\}$ ($r = 5, q_s = 3, e = 3, q_f = 3$). `T0` = $T_E$ (`[1,100,130(KW),5]`, `coord = 5`), `T1` = $T_L$ (`[1,200,128(KR),5]`, `coord = 5`).
  - `T1.COORD:PRE_ACCEPT` draws cut `ONE` (delivered only to replica `3` at call 3; remainder held until call 54), so $W_L = \{3, 5\}$ ($|W_L| = 2$).
  - `T0.COORD` ($T_E$, $b_0 = 0$) sends `COMMIT` at call 12 (applying `Committed(b_0, deps=[T_L])` locally at node `5`, while network `COMMIT` messages are deferred until call 33). Before call 33, `T0.REC1` (`place=Y_ONLY`, starts at node `4` $\notin C_0$, ballot $b_1 = [1,201,0,4]$) delivers `BEGIN_RECOVER` to `{1, 3, 4}` $\subseteq R \setminus \{5\}$ (calls 16-19; promising $b_1$ so `{1, 3, 4}` later reject `T0.COORD:COMMIT`!), so $C_0 = \{5\} \subset W_L = \{3, 5\}$ and $|W_L \cup C_0| = 2$.
  - At calls 19-26, `T0.REC1` delivers `ACCEPT` ($b_1$) to `{1, 2, 4}` $= R \setminus W_L$ **before** `T1.REC1` delivers `BEGIN_RECOVER(T_L)` at calls 28-29; node `1`'s `AcceptReply` (`deps=[]`) is **deferred (`replies LEVELLED`) until call 81**.
  - At calls 28-32, `T1.REC1` (starts at node `5` $\in C_0$) runs `BEGIN_RECOVER(T_L)` on `{1, 3, 5}` (where non-elector `1` $\notin E$ does not count as a fast-path reject!), evaluates `RecoverAwait` locally on node `5` at call 32 (`RECOVER_AWAIT_COMMITTED_DEPS=32`), and commits $T_L$ with `deps=[]`; at call 81, `T0.REC1` receives node `1`'s deferred `AcceptReply` and commits $T_E$ at $b_1$ with `deps=[]`.
  - **Replay on generation 5 (`RecoverAwaitDiagnosis`):** Reconstructed past P1, this schedule **detects directly (`agreement`, 102 decisions) with its original `tailSeed`**, and detects (`invariant` / `agreement`) in **`131 / 200` (`65.5%`)** of `tailSeed` draws (both with and without generation-5 gap weights; `136 / 200` with O2 materialised), with `control` passing (`passed`).

#### 4. Is generation 4 (`3/24`) vs generation 5 (`0/20`) statistically significant?
- **No — and the `3/24` in generation 4 was actually 1 unique genome replicated across 3 paired `-seed 81` arms:**
  - In queues 37–38, `A31-hard-off` (8 trials), `A31-hard-on` (8 trials), and `A32-hard-on` (8 trials) all ran with `-seed 81` (trials 0..7). In `directed` mode, trial $t$ draws the exact same sequence of genome seeds from `DefaultRandom(mixSeed(81 + t))`. All 3 detections occurred on **`trial=1` at `runs=499,358` on the exact same unmutated genome `1543139182084792422`** (because before the re-baselining, gap option arrays were cloned after `levelsSeed` without advancing `Schedule.draw`'s RNG stream, and `1543139182084792422` was unaffected by the gap weights).
  - Including the independent generation-4 search at `-seed 71` (`A29-search-k1-directed` 0/8, `4.27M` runs; plus `A29-search-k1-guided` 0/8, `2.68M` runs), generation 4 had **1 detection in 16 independent 600s directed trials** (`1 / 8.47M` runs, $\hat p = 1.18 \times 10^{-7}$/run).
  - Generation 5 (`A34-hard` 0/8 at `-seed 81` + `F42-repro` 0/12 at `-seed 97`) has **0 detections in 20 independent 600s directed trials** (`0 / 11.07M` runs, 95% upper bound $< 2.7 \times 10^{-7}$/run). `A34-hard` trial 1 at `-seed 81` did not detect at `runs=499,358` only because **P1** (removing inert positions-era RNG draws from `Schedule.draw`) shifted which `Schedule` is drawn for `directorSeed = 7111134743590702787`.
  - **Hypothesis tests:**
    - Accounting for the paired `-seed 81` trials: `1 / 16` (independent gen-4 directed trials) vs `0 / 20` (gen-5 directed trials) gives **Fisher's exact two-sided $p = 0.444$** (Poisson rate test `1 / 8.47M` vs `0 / 11.07M`: **$p = 0.433$**; `1 / 8` at seed 81 vs `0 / 20`: **$p = 0.286$**).
    - Even if one naively treated the 3 paired `-seed 81` hits as 3 independent trials (`3 / 24` vs `0 / 20`), **Fisher's exact two-sided $p = 0.239$** ($> 0.05$).
    - At $\lambda = 1.2 \times 10^{-7}$/run, the probability of observing 0 detections in `11.07M` runs is $e^{-1.33} = \mathbf{26.5\%}$. There is no evidence of a regression between generation 4 and generation 5.

#### 5. General recommendations for Track A (and Track B/C)
1. **Immediate `KnownDetections` entry under generation 5 (zero production/generator impact):**
   Either reconstructed schedule above (`-7591234820111947251` with its original `tailSeed` or `tailSeed 6238072747940578789`, or `1543139182084792422` with `tailSeed 3774817245553408877`, printed by `RecoverAwaitDiagnosis` in generation-5 schedule text format) replays deterministically under `-director schedule -schedule-defaults 5` (`invariant` / `agreement`, `control` `passed`) and can be pinned or used in `KnownDetections` for `recover-await-committed`.
2. **Diversify recovery placement and `BeginRecovery` cut heads away from `X_COORD` (`F6 -> F7`, Principle 1):**
   Whenever a proposer $P_0$ crashes or stalls after committing locally (`1 <= |C_0| <= r - q_s`), testing recovery from the uncommitted majority $R \setminus C_0$ requires `REC(X, b_1)` to **avoid** $C_0$ (which always contains `X_COORD` when $P_0 \in R$) in both its start node and its `BeginRecovery` quorum. Today `placeWeights` (`X_COORD` 0.25 + `BOTH` 0.20) and `cutHeadWeights` (`X_COORD`, `P_COORD`, `WITNESS`) steer `86.6%` (`58 / 67`) of competing recoveries in `F6` into $C_0$ (`RECOVER_FOUND_COMMITTED`). A general metarandomised recovery profile or cut-head / placement role that avoids `X_COORD` / committed witnesses (`NOT_COMMITTED` or `NON_COORD` quorum) will exercise recovery from less-informed quorums across all recovery faults.
3. **Couple coordinator post-`PRE_ACCEPT` crash (`crashAfter = 1`) with dropping/holding the `PRE_ACCEPT` remainder (`F4 -> F8`, Principle 2):**
   In `RoundEngine`, even when `preAcceptCutWeights` selects `ONE` (`0.5` in profile 0), the remaining `PRE_ACCEPT` messages are usually delivered by waiter-release, catch-up, or composition unless `fate = DROP` (`0.15`), causing `PreAccept(T_L)` to exceed $r - q_s$ replicas in `97.6%` of `F4` runs (`16 / 16` of `F7` runs). When a coordinator crashes mid-phase (`crashAfter = 1`), dropping its undelivered first-round remainder (or a higher per-run `fate = DROP` share on crashed coordinators' in-flight rounds) directly models a coordinator crashing before sending its remaining packets.
4. **Protocol conformance rule on `RecoverAwait` / `Recover.awaitSimple` (Track B/C, Principle 5):**
   `RECOVER_AWAIT_COMMITTED_DEPS` activates in **`1.08%` of all runs (`~1.1e-2`/run)** — **~50,000x more often** than the 7-step end-to-end harm funnel (`~2e-7`/run). A conformance rule in Track B's oracle checking that a recovery awaiting an earlier transaction $T_E \in \text{simpleWait}$ (with $\text{executeAt}(T_E) > \text{txnId}(T_L)$) does not accept a `RecoverAwait` reply from a replica where $T_E$'s dependencies are only `DepsCommitted` (`SaveStatus.Committed`, not yet `SaveStatus.Stable` / `HasStableDeps`) would detect `recover-await-committed` in ~100 runs (< 0.1 CPU-s), just as `RD3_WAITS` sped up `recover-accept-skip-wait` by ~3,000x.

## Requests
(none yet)

## Open questions
- Should not-accept-precommitted be counted as out of reach under `-schedule-fetch-gate disseminated` (a deliberate
  restriction, A5), or does another route exist? (A long targeted run without the gate would tell whether the gate
  alone closes it.)
