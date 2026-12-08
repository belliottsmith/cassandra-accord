# Track F: measurement (coordinator)

## 2026-11-18: stacked run of slow replies and scattered late parts

`bench/stack1-slowscatter` (`bench/run-stack1b.sh`, `../wt-feat` at `3a074d2b`): hard configs and `@unseen`, 8 x 600s,
directed, `-schedule-cross-recoveries 1 -schedule-slow 1 -schedule-scatter 0.5`. Compared with `bench/base-xrec`
(`ParallelBench -summarise bench/stack1-slowscatter -compare bench/base-xrec`):

| config | base | slow + scatter | ratio | p |
|---|---|---|---|---|
| discard-preaccept-deps | 8/8, 76.0/h | 8/8, 72.4/h | 0.95 | 1.0 |
| medium-path-quorum | 0/8 | 3/8, 2.7/h | inf | 0.094 |
| committed-no-wait | 0/8 | 1/8, 0.8/h | inf | 0.47 |
| privileged-coord-wp | 2/8 | 2/8 | 0.97 | 1.0 |
| privileged-skip-earlier-wait | 4/8 | 4/8 | 0.91 | 1.0 |
| recover-accept-skip-wait | 4/8 | 5/8 | 1.25 | 0.75 |
| fast-quorum-medium-path, recover-await-committed, propose-no-mark-unstable | 0/8 | 0/8 | - | - |
| `TUNED` mean P@600s | 0.25 | 0.31 | | |
| `UNSEEN` | 0/6 | 0/6 | | |

Decision: adopted (commit `8e2a2167`). The stack is positive: two faults are newly detected, and none is below 0.91x.
This is consistent with the evidence at mechanism level (1.1-1.3x). No single comparison is significant.

Adopting them in `DirectedBurnTest` showed a text-form bug: a relation's `index` is its priority among the
relations constraining one round, in every mode, but the text form wrote it only for MINIMAL relations. Schedules with
relations of other modes therefore did not run the same once parsed or copied. This was found with relations plus
slow replies or scatter, which make such conflicts more frequent. Fixed in the same commit. Relations are off by
default, so no benchmark was affected.

New baselines: Fingerprint schedule `combined c1b7f81ac28e7e05 actions 25381d1710aca87e` (Scenario unchanged);
`BurnTest -s 1` unchanged.

To complete the new baseline ("base2"), from `../wt-bench` at `8e2a2167` (`bench/run-base2-quick.sh`):
- `bench/base2-quick`: instability, stable-fast-ignore-promised, privileged-commit-fail-stable,
  rejected-no-medium-path, 4 x 120s directed;
- `bench/base2-controls`: `@control`, directed and guided, 2 x 120s, `-liveness-detects true`.

Results (`8e2a2167`):
- `bench/base2-quick`: stable-fast-ignore-promised, privileged-commit-fail-stable, rejected-no-medium-path 4/4 (MTTD
  0.7-2.2s); instability 3/4 (MTTD 68s; 2/4 in `xrec-quick1`). Mean P@120s 0.96.
- `bench/base2-controls`: 0/8 directed and 0/8 guided, with no inconclusive runs. The controls are clean.

## 2026-11-19: queue 1 (`bench/run-queue1.sh`)
- D step 0 (`bench/D-step0`): NO-GO (see PLAN.md Track D).
- A1 (`23df5cba`) and A2 (`b18c7507`): controls clean in both modes (`A1-controls`, `A2-controls`; no inconclusive
  runs); quick configs `A1-quick` as base2, `A2-quick` 4/4 on all four (instability 4/4, MTTD 49s). Merged.
- B increment 1 (`28eedf1c`): false positives none over 2 x 600s x 8 controls, both directors (`BC-fp-schedule`,
  `BC-fp-scenario`; ~10^7 runs). Per rule (`BC-measure-quick`, `BC-measure-long` against `stack1-slowscatter`):
  recover-accept-skip-wait is detected by RD3 at once, 17,245/h against 5.5/h; every other detection (by the other
  oracles) is unchanged; `TUNED` mean P@600s 0.31 -> 0.36; `UNSEEN` 0/6. Merged.

## 2026-11-19: queue 2 (truncated) and queue 3
- A3 (`aca187f4`): `A3-controls` clean (16 arms, no inconclusive runs), `A3-quick` 4/4, 4/4, 4/4, instability 3/4. Merged.
- B increment 2 (`1f29195c`), `BC-fp2-schedule` (loop seed 7): **2 conformance detections on a control**, NP2_FAST_COMMIT
  on privileged-multi-key-fixed (`-keys 2`; genomes -1366362639437177254, 118872047530586655). Reproduces at
  `1f29195c`; sent to Track B for diagnosis (oracle bug or implementation deviation). Request 4 (increment 2's
  measurement) cancelled, superseded by increment 3.
- Queue 3 (`bench/run-queue3.sh`): A R4 (A3b on, `e0aea6a1`), then D R2 (localised search, `bench/D-local`).

- Queue 3 stalled for 4h: its wait loop polled a PID that had become a zombie, because its parent (queue 2) was killed
  and nothing reaps it (PLAN.md 4's pitfall). It was restarted at 16:50. Queues now chain by log lines, never by PID.
- `BC-fp2-scenario` (increment 2): also 2 NP2 detections on privileged-multi-key-fixed, the same pattern; Track B
  diagnosed them as an oracle bug (fast-path deps carried in `StableThenRead`), fixed in `1813a65c`.
- Queue 4 (`bench/run-queue4.sh`, after queue 3): B requests 5 (`BC-fp3-*`), 6 (`BC-cases`), and increment 3's
  measurement (`BC-measure3-*`).

- **Paused 16:55** for the user's maintenance: queue 3 stopped during A R4 (`A3b-controls` partial), queue 4 not
  started; agents A and BC stopped with no uncommitted work. `directedburn/RESUME.md` lists the steps.

- **Resumed 17:42** after the VM restart (fresh container: only `cage-accord` survived; `setup.sh` restored the
  rest). Same JDK (applejdk 11.0.33) and 5 cores, so rates stay comparable. Queues 3 and 4 restarted.

- **A R4** (A3b on in every run, `e0aea6a1`): `A3b-controls` clean (16 arms, no inconclusive runs). `A3b-quick`:
  all four detected, but slower per CPU-second than with A3b off (`A2-quick`/`A3-quick`). MTTD:
  stable-fast-ignore-promised 0.7-1.2s -> 1.8s, privileged-commit-fail-stable 1.5-4.3s -> 14s, rejected-no-medium-path
  2.2-4.8s -> 8.9s; instability unchanged (56s). Throughput 300-410 runs/s against ~800 (before A's speed-ups).
  **Decision: A3b is not adopted at 1. It stays off by default.** Re-evaluate at a lower chance (e.g. 0.25) by
  `Contrast` on the hard configs once B's oracle and the stack run are in, since its races may matter there and not
  for the quick faults.
- Track A's head (`7abc86a8`: MaybeRecover share 0.1, slow-mark fix, `decide()` speed-ups +8% at the defaults) at
  the defaults: `bench/Ahead-controls`, `Ahead-quick` (running, `bench/run-A-head.sh`), before merging.
- **Track B blocked (18:19):** its session was refused by the API's safety classifier, as Track E's was. It had
  uncommitted oracle edits in `worktrees/wt-BC`. It was working on the safety of the extra rejects (a small TLC
  check), and on control runs. Not resumed, pending the user's decision. Queue 4's runs of its committed increment 3
  (`1813a65c`) need no agent and proceed.

- **Track B restarted 19:43** in a fresh session (the user's suggestion: the classifier may be more prone to false
  positives as context grows), with a plain handover brief (`directedburn/agents/briefs/BC-restart.md`). The old
  session is kept in `agents/sessions/BC/`.

- **D R2** (`bench/D-local`): two of its four JVMs died silently (0-byte output), probably killed for memory (four
  3g heaps on 11g, beside other runs). **Corrected (22:40):** not memory. Those JVMs exited at once: `A2-quick`'s
  reproducers carry options track-D's parser does not know, and the bench logback config hid the exception. The re-run
  `run-D-local2.sh` failed the same way; it is now re-run in queue 6 without `A2-quick`. The verdicts that did arrive are NO, but uninformative: discard-preaccept-deps
  fresh 3/900s, siblings 0; medium-path-quorum, privileged-coord-wp, recover-accept-skip-wait fresh 0/300s. The
  powered configs (instability, stable-fast-ignore-promised, privileged-commit-fail-stable, rejected-no-medium-path,
  privileged-skip-earlier-wait) are re-run by `run-D-local2.sh` at 2g, two JVMs. **Lesson: budget heap x JVMs
  against 11g.**
- **Track A's head** `7abc86a8` at the defaults: `Ahead-controls` clean, `Ahead-quick` 4/4 on all four (MTTD 0.9-3.0s;
  instability 49s). Merged (`bc261273`).
- **B request 5** (`BC-fp3-schedule`, increments 2+3 at `1813a65c`, loop seed 9): **conformance detections on
  controls** (medium-path-quorum-fixed, track-stable-fixed, privileged-epochs-fixed; the same genome
  6591470078599909990 at run 207,090 in each). Rule RD2_FAST_PATH: "recovery ... invalidated though no reply rejects,
  the fast path condition holds (l.94-100), and nothing it awaited may supersede it (l.120)". Either the increment-3
  RD2 change (privileged boundary clause) is wrong, or this is an implementation deviation. Sent to Track B.
  Increment 3's measurement is deferred until it is resolved.
- Queue 5: `BC-fp3-scenario` and D's re-run in parallel, then `BC-cases`. Queue 6: **`bench/stack2`**, the stack run of
  the new defaults (`bc261273`), 8 x 600s hard configs and `@unseen`, against `stack1-slowscatter`.

- **Provenance correction:** `A2-controls` and `A2-quick` ran at `bfb13b29` (A2 plus the crash fix), not at `b18c7507`.
  Queue 1 took track-A's head when it reached that step, after A had committed further. Queues now name fixed
  commits.
- `BC-fp3-scenario`: one more conformance detection, NP3_ACCEPT_QUORUM on privileged-multi-key-fixed (genome
  9178927169477078431). Sent to Track B. B's RD2 detections were an oracle bug (a ballot-less CommitInvalidate
  credited to the sender's undecided recovery), fixed in `90167f7c`. B increment 4 (`9b42cc97`): rules RR7 and RP1,
  and C-qi cases. It found one divergence argued safe, deps elision of durably committed transactions (B-rules.md).
- Queue 6 rewritten: D's re-run, B request 7 (`BC-fp4-*`, at `90167f7c`), then `stack2`.

- **The VM was suspended for about 8.5h overnight** (the clock jumped from ~23:45 to 08:20 while uptime advanced
  normally). Nothing ran in the gap. Budgets are CPU time, so results are unaffected, but wall-clock timestamps in
  the logs jump.
- B's NP3 detection (`BC-fp3-scenario`) was a fourth oracle bug: a decision learned by fetching was not exempted.
  Fixed in `1de88bae`. Request 7 moved to `9c099c98` (`BC-fp4-*`); request 9 (`BC-cases2`, case counts per mode)
  added to queue 6, before `stack2`. `BC-cases` (request 6) cannot give case counts, by B's own specification error;
  it is kept as a guided run with case features.

- **D R2 complete** (`bench/D-local`, after the parsing fix): localised search is **NO-GO** on every config. On the
  powered ones, siblings were far less efficient than fresh runs (eta 0-0.04 against the GO threshold of 2; e.g.
  stable-fast-ignore-promised fresh 199/120s). D is writing it up and takes the good-prefix yardstick next (fresh
  session).
- **A5+A6 as defaults** on track-A (`7214e09b`, notes `13ab8a5b`): fetch gate `disseminated` (`50e36132`, schedule
  Fingerprint `5f6eb83c804dd6da`), then direct starts with shares Recover 0.6, Invalidate 0.15, Node.recover 0.15,
  MaybeRecover 0.1 (`7214e09b`, Fingerprint `88bc254b2c7a0f58`). Inventory per run: rounds 19.7 -> 16.9, decisions
  108.9 -> 102.1, leaks before dissemination 0.053 -> 0. Queue 7: R6 (controls, quick), then `stack2` at `13ab8a5b`
  if the controls are clean.
- The machine idled 09:56-11:07, between A's checkpoint and my reading it.

- **A R6** (`13ab8a5b`, A5+A6 defaults): quick 4/4 on all four, at or better than baseline (MTTD instability 29s,
  stable-fast 0.6s, pcfs 3.3s, rejected 4.0s). Controls: 0 detections but **2 inconclusive runs**, the first ever.
  Both replica-execution-fixed directed, over the 2s CPU limit per run with >25k decisions and ~1,800 messages in
  flight: a retry storm or livelock. The gate in queue 7 held `stack2` (idle 11:26-12:40). Sent to A for diagnosis.
- **D:** R2 written up. The ancestry check (`Ancestry`, `bench/D-ancestry-validation`) finds **wide basins**: 40-80% of
  siblings still detect 4-16 calls before activation, with 3-7 distinct routes per parent. A good prefix is decided
  early, so local alternatives near activation cannot create one. `Yardstick` built. R4 (yardstick conditions)
  running; R3 (the ancestry run) waits for per-alternative feature recording, for the learned-distribution idea.

- **R6's inconclusive runs: a director artefact** (A, `fd5698da`). In the liveness tail, the fetch gate starved the only
  fetch that could resolve an undecided transaction, while another transaction's Waiting entries were re-run about
  1,085 times. Now the tail only holds fetches whose decision is in flight. Test `testFetchGateTailDoesNotStarve`;
  schedule Fingerprint `a6980a651f7854fd`.
- **R4 done** (`bench/D-yardstick`): conditions derived for 7 TUNED configs (medium-path-quorum TOO-FEW-GOOD).
- **D's counterfactual table** (`f07bff23`): its small check gives leave-one-fault-out sign agreement 0.75 for
  "destroy". Detection depends most on delivered PreAccept requests while quorums are open, early in the run.
- **Queue 8** (`bench/run-queue8.sh`; branch `bench-merge1` = `07c983be`, directed-burntest + A `fd5698da` + B
  `9c099c98`, tests pass): R7 controls and D R3 in parallel. Then D is resumed automatically. If R7 is clean, B
  request 7 (false positives) runs, then B gets a fresh session automatically, then `stack2`. Follow-ups are now
  chained, so the machine does not idle between my checks.

- **Queue 8, step 1:** R7's controls are clean (0 detections, 0 inconclusive), so A's A5/A6 plus the starvation fix
  pass. **D R3: POTENTIAL** on all 5 powered configs: early pivots keep detecting in 40-79% of single changes, with
  5-23 distinct harmful states per parent; eta 2.3-6.3 counting the cost of finding parents. Importance table (67k
  siblings, 8 faults): leave-one-fault-out sign agreement 0.71 overall, 0.91 among the strong effects. What matters
  inside basins: which client submission is delivered, and PreAccept deliveries while the quorum is open. D's
  draft `LearnedMix` was null in a small check (low power); R5, a powered screen, is running (`bench/D-learned`,
  `run-D-learned.sh`, beside B's request 7).

- **B request 7 at `bench-merge1`:** `BC-fp4-schedule` is clean (16/16 trials, no conformance detections, on the new
  director defaults). `BC-fp4-scenario`: no conformance detections, but **one `invariant` failure on control-epochs**.
  It is not the oracle (it reproduces with `-conformance false`) and it is pre-existing (it reproduces at `0ee41a6d`): an
  Accord invariant violation during bootstrap after a topology change. **A finding**:
  `bench/findings/2026-11-20-control-epochs-setDone.md`. B has a fresh session reading request 7. Queue 8 moved on
  to `stack2` (started 16:19, ~5h).

- **VM restarted again at 17:16.** The provisioned `~/.gradle` lacked the rat plugin, so `setup.sh` now checks for it, and
  stops stale daemons. `stack2` resumed from 20/120 trials (queue 9). `directed-burntest` merged `bench-merge1`
  (`f59e2251`; tests, Fingerprint and BurnTest verified).
- **D R5 negative** (`bench/D-learned`): the learned mixed policy beats neither plain nor uniform (best about 1.2x),
  and lowers activation on hard faults (0.52-0.76x). D recommends closing Track D's generator-side prototypes (step
  0, R2, R5 all failed for the same reason: what matters inside a basin does not say how to enter one). It keeps
  `Yardstick` and `Ancestry` as tools, and proposes one optional diagnostic: redraw detecting runs' schedules from
  the main phase while keeping their up-front draws, to see whether harm is set by the up-front configuration or by
  the first scheduled calls. **For the user to decide.**

## 2026-11-20: achievability overview (the user's question)

TUNED (16). Columns: today's rate (schedule director at the defaults; stack1-slowscatter, base2-quick and later quick
runs); ever detected by the schedule director (any mode, any bench); Scenario `KnownDetections` reproducer; whether
`bench/minimal/<fault>.minimal.schedule` (the stage-2 extraction) still detects on `f59e2251`, with the legacy
options or the current ones (the same result either way).

| fault | today (schedule) | ever (schedule) | Scenario reproducer | minimal replays |
|---|---|---|---|---|
| stable-fast-ignore-promised | 4/4 @120s (~1s) | yes | yes | detects |
| privileged-commit-fail-stable | 4/4 @120s (~3s) | yes | yes | detects |
| rejected-no-medium-path | 4/4 @120s (~4s) | yes | yes | detects |
| instability | 3-4/4 @120s (~30-70s) | yes | yes | detects |
| discard-preaccept-deps | 8/8 @600s (~50s) | yes | yes | detects |
| recover-accept-skip-wait | 5/8 @600s (with B's oracle 4/4, 0.2s) | yes | yes | detects |
| privileged-skip-earlier-wait | 4/8 @600s | yes | yes | **no longer detects** |
| medium-path-quorum | 3/8 @600s | yes | yes | **no longer detects** |
| privileged-coord-wp | 2/8 @600s | yes | yes | detects |
| committed-no-wait | 1/8 @600s | yes (5 ever) | yes | detects |
| fast-quorum-medium-path | 0/8 | rare (2 ever) | yes | detects |
| recover-await-committed | 0/8 | rare (2 ever) | yes | detects |
| propose-no-mark-unstable | 0/8 | never | yes (Scenario only) | detects (enactable by the schedule director) |
| not-accept-precommitted (`-keys 2`) | not run | never | yes (Scenario only) | **no longer detects** |
| privileged-multi-key (intra-node) | not run | 3 conformance detections in `BC-cases` (to verify) | no | none |
| replica-execution (intra-node) | not run | never | Scenario only (3) | none |

UNSEEN (6): only recover-coord-vote-wait-rf was ever detected (Scenario guided, 3 times; a `KnownDetections` entry, and
its minimal schedule still detects). The other 5 were never detected by any generator, and no reproducer was ever
constructed for them (deliberately, to keep the group held out). The old notes say only ~3-4 are live in scope.

- **18:25, handover.** D's redraw check reads JOINT (harm is joint between configuration and schedule; R6 running,
  `bench/run-D-redraw.sh`). A is on A7 (antithetic). New Track U (achievability) launched: wt-U, branch track-U, sealed
  notes in `directedburn/heldout/unseen/`. UNSEEN policy: hold genomes, never train. The next coordinator starts from
  `directedburn/agents/briefs/coordinator.md`.

- **19:05, new coordinator session.** Events since the handover:
  - **D R6 done** (`bench/D-redraw/redraw.out`, at track-D `44c9480b`): **JOINT on all 8 configs** (P(S) and P(C) < 0.1
    everywhere; e.g. rejected-no-medium-path P(S) 0.055, P(D) 0.177, P(C) 0; discard-preaccept-deps 0 / 0.015 / 0.013).
    Redrawing only the director's choices keeps the most (P(D) 0.004-0.18, far above fresh). 4 bench reproducers per
    config were skipped on some configs (`Invalid option -schedule-crash-ends-coordination`, a parser gap on track-D).
    D resumed to write it up and close the generator-side work.
  - **A ended**: A7 built (`49d23e5f`, notes `5af4a306`), option off leaves the Fingerprints identical; controls smoke
    clean with it on. The mirror reverses 38% of reflected cross-flow position pairs, 12% of enacted rounds. A
    detection's mirror detects 66-214x p; mirrors of other genomes 2.0x and 0.35x p (unresolved). **R8 queued as
    queue 10** (`bench/run-queue10.sh`, worktree `bench-A8` at `5af4a306`, starts when queue 9 logs `done`): quick then
    hard, antithetic 0 and 1, 4 x 600s, `-jobs 4` (A asked 3); then A is resumed automatically.
  - **BC-cases' privileged-multi-key detections checked:** all 3 are rule **NP3_ACCEPT_QUORUM** ("committed without an
    AcceptOK quorum" of one shard), at `-keys 2`; `-fixed` was clean in that run. But BC-cases ran at `bench-BC3`,
    before B's NP3 fix (`1de88bae`: decisions learned by fetching were not exempted), the same rule's earlier false
    positive on privileged-multi-key-fixed. The first reproducer does not reproduce at `07c983be`, but the defaults
    changed since (fetch gate, direct starts), so that is not conclusive. `BC-cases2` (queue 9, at `07c983be`, which
    has the fix) will say whether NP3 still fires on privileged-multi-key; B to confirm attribution.

- **19:07, D closed** (`d95637f6`): R6 JOINT on all 8 under its rule; the skipped reproducers do not change the
  reading (worst case 0.10 < 0.2). Partial exception: rejected-no-medium-path, configuration alone keeps 5.5%
  (~140x fresh), its bottleneck being activation. Recommendations folded into PLAN section 2.

- **19:20, U's session refused by the safety classifier** (`agents/logs/U.log`: "Cyber safeguards flagged this
  message"), at 28% context, during Task 2 (UNSEEN, sealed), while reading an UNSEEN fault's site
  (`heldout/unseen/NOTES.md`) and recovery code. Not resumed: reported to the user (as for E). Task 1 (TUNED) is
  done and committed (track-U `34c68f0c`, `plans/tracks/U-achievability.md`):
  - **Correction to the overview above:** the minimal schedules are not stale. All 14 TUNED minimal schedules
    still detect under their own (stage-2) mechanics; minimal schedules detect only ~50% of director seeds by
    construction, and the "no longer detects" came from one replay each.
  - **Under today's mechanics, DIRECT starts (A6) break 7 of 14 routes as written**, mostly through the recovery's
    start node (the progress log placed it; the director draws a uniform replica): with an explicit start node 5 of
    them detect 8/8 again (1/5-12/25 of start-node combinations work). discard-preaccept-deps' route needs
    MaybeRecover. **The fetch gate (A5) closes not-accept-precommitted's only known route** (0/30 gated, 5/8 without).
  - Order and recipients bind on every hard route (joint factors 1e-3 or less on most); a single route's
    probability under-estimates the generator's observed rate by 10^2-10^7, so the generator finds these faults by
    many other routes (negative result for "route probability = achievability").

- **19:50, E and U restarted on `google gemini-4-argon`** (the user's decision: the Anthropic classifier refusals are
  false positives on mutation-testing work; the user is separately asking about verification). The agent scripts now
  take a per-track model (`agents/briefs/<track>.model`, read by `agents/model.sh`; default anthropic claude-opus-5-5);
  `resume.sh` refuses to continue a session under a different model. E has a worktree again (`wt-E`, branch track-E at
  `f4510b8b`); it had no notes (`heldout2/` was empty), so its first task is to reconstruct them from its WIP diff,
  merge `directed-burntest` (authorised once), verify the off-state and check activation. U continues Task 2 small
  (one or two sealed UNSEEN verdicts). Both: final messages in opaque/aggregate terms only.

- **20:10, E's first checkpoint** (gemini, 10% context): notes reconstructed (12 switches, `h2-01`..`h2-12`, sealed in
  `heldout2/NOTES.md`); `directed-burntest` merged into track-E (`35307d5c`); with switches off, Fingerprints identical
  (Scenario `0eb4d766afcbc06c`, schedule `a6980a651f7854fd`), the three tests pass (XMLs 19:55, verified),
  BurnTest unchanged. All 12 activate; 7 detect within 60s directed. **Request E1** (clocked 4 x 60s on `@heldout2`;
  schedule 4 x 600s on 6; Scenario 4 x 120s on 5; conformance 4 x 120s on 6; ~6 CPU-h) queued as **queue 11**
  (`bench/run-queue11.sh`, clean worktree `bench-E1` at `35307d5c`, sealed outputs `heldout2/bench/`), after queue 9;
  queue 10 (A's R8) now waits for queue 11's `done`. E resumed for batch 2 meanwhile, leaning to subtler faults.

- **20:59 (11-20), E's batch 2** (`50692d80`, gemini): `h2-13`..`h2-24`; off-state verified (Fingerprints identical,
  tests, BurnTest). 24/24 activate; 15/24 detected within 60s directed; 9 pending. Request E2 (~6.5 CPU-h).
- **The VM stopped around 11-21 00:10** (BC-measure4-long at 25/36) and restarted 11-23 13:13; queues 9-11 and all
  agents died. U's gemini session had ended at 21:02 on "Google stream ended without a finish reason" (x3), without
  updating its notes. Restart: `setup.sh`, every worktree rebuilt with `--rerun-tasks`, Fingerprints unchanged
  (Scenario `0eb4d766afcbc06c`, schedule `a6980a651f7854fd`), watchdog restarted.
- **Agent billing now goes to the Floodgate project** (skill `floodgate-subagent`, the user's request): the launch
  scripts source `agents/floodgate.sh` (the skill's `check`; refuses unless billed to the project; marks agents depth
  1; session-affinity extension). Tested: `check --live` reports project L1; one-shot `subagent.sh run` on haiku and
  gemini-4-argon, the launch path (preflight + `pi -p`) on gemini, and the refusal path with no token (exit 3).
- **Queue 12** (`bench/run-queue12.sh`, replaces 9-11): BC-measure4-long resumed, BC-cases2, then B fresh; E1+E2 at
  `50692d80` (clean `bench-E`, sealed outputs), then E fresh; A's R8 at `5af4a306`, then A.
- **stack2 read** (`bench/stack2` against `stack1-slowscatter`, 8 x 600s each): **TUNED mean P@600s 0.31 -> 0.21**;
  every resolvable config lower, none higher (discard-preaccept-deps 0.54x at 8/8 both; recover-accept-skip-wait
  0.50x and privileged-skip-earlier-wait 0.68x, coupled; medium-path-quorum 0.31x; privileged-coord-wp 2/8 -> 0/8;
  committed-no-wait 1/8 -> 0/8). None individually significant (p 0.23-0.72), but 5 of 5 independent directions
  down (sign test p ~0.03 one-sided). UNSEEN 0/6 both. With U's R1/R2 (direct starts break 7 of 14 routes via the
  recovery's start node; MaybeRecover needed by discard-preaccept-deps' route; the fetch gate closes
  not-accept-precommitted's) this reads as **the stack costing detection, probably through A6/A2's uniform start
  node**. Fails the adoption rule in hindsight. A (fresh) asked to diagnose cheaply and request an ablation or a
  corrected default; **for the user: keep, revert parts, or correct**.

- **13:36, A's diagnosis** (`50ba265d`, `bff6b7a1`): direct starts put 26% of ballot-taking recoveries at replicas
  nothing of the transaction reached (0% under progress-log starts); fault-site activation per run unchanged, so the
  loss is after activation. New option `-schedule-start-at replica|witness` (default replica, Fingerprints
  identical); `witness` restores the old placement (24/71/4/0%). The entry point changed too (65% straight to
  Recover). **R9**: arm 1 witness, arm 2 progress-log starts, arm 4 witness controls + quick, each against stack2;
  rule fixed in advance (adopt witness if not worse: pooled >= stack2, controls clean, quick 4/4 within 2x).
  Arm 3 (fetch gate off, diagnostic) **held for the user**. **Queue 13** supersedes queue 12 (its bash killed in step
  1; that ParallelBench continued): BC long, BC-cases2 + B, E1+E2 + E, R9 (bench-A9 at `bff6b7a1`), R8, then A.

- **13:50, the user's direction: recovery placement as a role gene, before any further experiments.** Roles of a
  recovery of X, relative to X's and a conflicting Y's quorums (witness = a replica some round of X's consensus
  reached): Y's coordinator; the intersection (witness of both); witness of X only; witness of Y only; and "neither",
  **Invalidate only**, a small share (a transitive witness that fails to fetch), so placement never adds witnesses
  of X. Old behaviour stays selectable (`-schedule-start-at replica|witness|role`, default unchanged until measured;
  reproducers without it mean `replica`). After adoption: regenerate the known reproducers by nearby-genome search,
  then retire the compatibility default. **Queue 13 stopped** (its bash killed during step 1; BC-measure4-long had
  finished, 36/36). Held: BC-cases2, E1+E2, R9, R8. A resumed with the design brief; B fresh to read request 8
  (data complete, no new runs). U continues its small sealed checks.

- **14:05, the user:** E1/E2 run meanwhile (**queue 14**, `bench/run-queue14.sh`, `bench-E` at `50692d80`, -jobs 3,
  then E fresh). On fetches: an early fetch (before dissemination) should be possible on some runs, but in general
  probably lowers detection by spreading knowledge; **the priority is that all needed features are fully and
  consistently implemented; frequencies come later.** Arm 3 as an on/off ablation dropped. A one-shot helper
  (floodgate `subagent.sh run`, task `bench/F-nap/task.md`, report `bench/F-nap/report.md`, scratch worktree
  `scratch-nap` at track-U `34c68f0c`) investigates why not-accept-precommitted's route needs a pre-dissemination
  fetch (PreCommitted via the fetch before a recovery's Accept? or the fetch triggering the recovery?), to inform A.

- **14:48, B's request 8 read** (track-BC `866c08c0`): the oracle's only detection effect is RD3 on
  recover-accept-skip-wait (4/4, MTTD 0.1s, quick and long); every other trial identical across arms (matched seeds).
  TUNED P@120s 0.33 -> 0.37; long P@600s 0.25 -> 0.31 against stack2's trials 0-3; overhead about -2%. UNSEEN 0 -> 0.
  **Gap:** the oracle misses privileged-skip-earlier-wait on a shared genome; BeginRecovery replies must report every
  earlier undecided conflict when a privileged coordinator is involved (R l.41): next increment (an RR4 extension).
  **BC-cases' NP3 and RD2 detections confirmed as the two fixed oracle bugs** (all 6 replays pass at head; each fails
  on its original transaction with the exemption made fatal; `bench/BC-cases-replay/`). So privileged-multi-key has
  still never been detected by the schedule director.
- **Correction:** request 9 (`BC-cases2`) did run, 13:53-14:34 at `07c983be`, before the hold (queue 13 had passed step
  1; its FaultBench children finished after the bash was killed). B resumed to read it, then implement the RR4
  extension and a fatal-observation rule id (implementation only during the hold).
- **14:47, U stopped by the watchdog at 48%** (85 minutes on gemini: context grows fast) and restarted fresh; its notes
  were committed (`38e6ad1e`, aggregates only: progress on 5 of 6 UNSEEN faults).

- **14:52, A's placement checkpoint** (`380ef991` code, `c557a179` notes): `-schedule-start-at role`, a per-recovery
  gene `place=<role>:<index>` (OTHER_COORDINATOR, BOTH, X_ONLY, Y_ONLY; NEITHER for Invalidate starts only, share 0.1),
  uniform over roles non-empty given the plan, resolved at the start position from ProtocolModel (witness = received a
  consensus round of X, or coordinated one); void roles fall back to a reachable witness of X (counted); new mutation
  PLACEMENT. Default `replica`: Fingerprints identical; tests pass (DirectedBurnTest x3); BurnTest unchanged; control
  smoke with `role` clean; Inventory: all roles enacted, NEITHER only via Invalidate; ballot-taking recoveries at
  non-witnesses 14% (replica 26%, witness 0%). **Flags for the user:** (1) Y_ONLY, and OTHER_COORDINATOR when Y's
  coordinator has not seen X, start Recover at non-witnesses, whose own BeginRecovery then adds a witness; strict
  reading would make them void except under Invalidate. (2) Invalidate at NEITHER may fall back to PrepareRecovery
  there (protocol behaviour, left alone). **R10** written (role controls + quick 1.6 CPU-h; role 9 hard x 8 x 600s
  11 CPU-h; witness arm 11 CPU-h, interpretive only), rule fixed in advance. `Regenerate` sketched (~10 CPU-min).
  Not queued: waiting for the user on flag 1.

- **15:20, the helper's not-accept-precommitted report** (`bench/F-nap/report.md`, NOTES.md, traces; opus, 77 turns,
  ~$3.95): the route needs **two** fetches. (1) A Waiting fetch at level NONE (no decision sent) finds nothing and
  **invalidates** X on a non-home key at a ballot below the recovery's; its NotAccept stays in flight. (2) A
  DECIDED-level fetch makes a replica PreCommitted (only Propagate precommits) without the recovery's ballot. The
  stale NotAccept then hits the PreCommitted replica, where the fault mishandles it. Blocking either kills the route
  (0/8, 0/30). (2) is reachable after dissemination if the replica's Commit/Stable/Apply are dropped
  (`v4-drop-to-7.schedule`, 7/30 with DECIDED-level fetches gated). (1) is not: only a fetch that finds nothing
  produces a low-ballot NotAccept on a non-home shard; direct Invalidate targets the home shard; no variant detects
  under the full gate. **Implication:** a NONE-level fetch leaks no decision, yet the `disseminated` gate blocks it,
  removing the protocol's "fetch finds nothing, so invalidate" path. Proposed: gate only fetches while a decision is
  in flight (DECIDED level); and direct Invalidate should be able to target a non-home shard. For the user, with A's
  flag 1.

- **15:40, the user's decisions** (A resumed with them; still feature work, R10 not queued):
  - Placement: a NEITHER node (took part in nothing) can in reality neither invalidate nor recover, so the role is
    rare, with Recover not prohibited; Y_ONLY (and Y's coordinator without X) permit both, leaning to Invalidate.
  - **Every probability function parameterised** (named, documented, one place) so that profiles can be trained later.
  - Direct Invalidate's target shard becomes a keyed gene ("we control this").
  - The binary fetch gate becomes a **per-phase fetch chance**: very low before Stable until experiments show benefit.
  - **After this feature round: a review round** for consistent participant selection and probability distributions,
    and an audit of quorum selection, especially multiple interacting quorums.
- **U complete** (`2b7c34c0`): UNSEEN, aggregates only. Reachable in scope with sealed reproducers under today's
  mechanics: recover-coord-vote-wait-rf (12/30 seeds), recover-await-unstable-dep (30/30), reaccept-keeps-max-conflicts
  (30/30); all three 0 in ~10M default-generator runs (95% upper ~3e-7 per run). Not reachable as harm in scope:
  recover-skips-unstable-dep (proved), ready-to-execute-skips-newest and propagate-defines-at-zero (argued, with
  liveness checks). **So UNSEEN has 3 live faults.** U has no further tasks; it stays ended.
- **B increment 5** (`0131b32e`, notes `cae3e4fb`): RR8_OPTIMISED_WAIT (R l.41, where a privileged coordinator is
  involved); fatal observations get their own rule id; controls 1 x 30s clean, tests pass, Fingerprints identical.
  In-sample only: privileged-skip-earlier-wait 2/2 within 0.5s. Request 9 read (`C-coverage.md`): rarest reached
  cases C-rec-8b (wait ending in invalidation) and C-rec-8c; **C-rr-4a never reached** in 2.7 CPU-h (B to check if
  real). Request 10 (~16 CPU-h: false positives 2 x 600s both directors; measurement as request 8) after A's rework.

- **15:40, B on C-rr-4a:** real, not a counter change. It needs a multi-shard slow-path transaction whose decision
  reaches part of one shard only, a recovery that re-proposes it from mixed replies, and a later conflicting
  transaction recovered with a replica holding it. **Impossible under `-keys 1`, the benchmark's standard scope**, so a
  scope limit, not sampling (one key also removes the other multi-shard partial-decision cases). For the review round:
  keep `-keys >= 2` workloads in the mix (and in the controls: all recent controls use one key); per-shard delivery
  of Commit/Apply; recovery quorums that straddle a decision.

- **15:54, A's feature round done** (`485b7784` features, `c4456336` NPE fix for a start-node stat from `50ba265d`,
  track-A only; notes `e01bcc6b`, `0f0c735b`). Under `role`: entry point conditional on the start node's knowledge
  (witness of X: Recover 0.6 / Invalidate 0.15 / PrepareRecovery 0.15 / MaybeRecover 0.1; Y-only or Y's coordinator,
  and neither: Invalidate 0.6 / PrepareRecovery 0.2 / Recover 0.15 / MaybeRecover 0.05; NEITHER role weight 0.05 vs 1);
  `-schedule-invalidate-scope shard` (keyed, uniform); `-schedule-fetch-gate phase` with chances 0.05 (no decision),
  0.05 (Commit in flight), 0.3 (Stable in flight), 1 (disseminated), one keyed draw per (txn, node, phase), declined
  fetches wait for a later phase, the tail still runs them. All off by default: Fingerprints identical; tests
  (DirectedBurnTest x4), BurnTest unchanged; Inventory on target. A's notes list every probability parameter and
  the remaining hard-coded constants.
- **Queue 15** (`bench/run-queue15.sh`, `bench-A10` at `0f0c735b`, -jobs 2 beside queue 14): R10 controls and quick,
  then the hard run only if the controls are clean; the witness arm dropped; then A. Defaults are not flipped
  without the user.
- **Track R (review round) launched** (`briefs/R.md`; `wt-R`, branch track-R from `0f0c735b`; claude): an inventory of
  every participant choice and probability in the director (consistency, parameters, mutation and text-form
  coverage), and an audit of quorum selection with multiple interacting quorums (what the director can express,
  reaches by chance, or never), with ranked general proposals. Read-only for the schedule package; A implements.

- **16:25, Track R's review** (track-R `4dd4dafe` QuorumAudit tool, `b2bd084e` review; `bench/R-quorums/`):
  - **Quorum membership is partly unkeyed:** with identical genes and only the director seed changed, 24.5% of
    recovery quorums and 12% of coordinators' PreAccept quorums differ (`take()` draws uniformly from the director's
    stream; it also picks which replies complete a round, a planned fetch's start node, the default Invalidate shard).
    A principle-4 gap.
  - Pairwise minimum overlaps are common by chance at n = 5-7 (e.g. recovery meeting the fast voters minimally 12.5%
    of runs; recovery quorum straddling a decision 12%). Rare: two transactions' voters meeting in one node (~1%;
    never a non-elector in 4,000 runs); a decision reaching a slow quorum in one shard but not another (0.35% at
    `-keys 2`, impossible at `-keys 1`); fetch sources are not chosen.
  - The existing relations vocabulary has no measurable effect (late parts deliver before the other round's replies).
  - 26 participant choices inventoried, 17 inconsistencies (default start node derived from the BeginRecovery order
    seed; cuts ignore the fast-path electorate; multi-shard rounds share one shape and fate; slow replies keyed by
    message id; configuration from Scenario's genome, votes biased to low ids; a crash leaves the node answering;
    unplanned flows ignore options; three seeds without mutations).
  - Ranked proposals: key message order within a part; electorate-aware cuts; per-shard cuts and fates; a
    vocabulary for interacting quorums (overlap 0/1/max against reference sets, role of a common node, a hold bit;
    <= 36 compositions per round, subsuming relations, selectors, probes and placement); fetch sources by it; the
    default start node's own gene; crash-takes-node as a named chance; all constants as parameters.
  - Open questions for the user: `-keys 2` in the benchmark mix; the intended meaning of a crash; whether the
    schedule genome should become self-contained (configuration out of Scenario's genome).

- **16:45, the user agrees with R's ranked proposals and with multi-key workloads in the benchmark;** proposals 1
  (keyed within-part order), 4 (knowledge-relative compositions) and 8 (schedule genome self-contained) are being
  considered by the user (explanations given). A resumed on 2, 3, 6, 7, 9, 10, 11, 12 (each behind a legacy option;
  checks at `-keys 1` and `-keys 2`); 1, 4, 5, 8 held. **The launch scripts now refuse to start a second session for a
  track that is still running** (queue 15 resumes A automatically; if A is busy then, it logs a failure and I
  resume A by hand).

- **16:55, the user's policy on defaults:** change the default to what we judge superior, and note that reproducers
  need the alternative (legacy) parameter choice; regenerating reproducers without them is scheduled as time
  permits. Recorded in PLAN section 4 and the common brief. Consequences: A's current work (behind legacy options)
  flips to new defaults at its checkpoint; R10's feature set (role placement, Invalidate shard gene, phase fetch
  chances) becomes the default once its controls are clean, with the hard-config result informing rather than
  gating. A is running, so it gets this at its checkpoint.

- **16:38, R10 controls clean** (`bench/A10-set-controls`: 32/32 trials, both modes, liveness, no over-budget runs);
  quick 4/4 on all four (`A10-set-quick`: MTTD instability 12s, stable-fast 1.2s, privileged-commit-fail-stable 4.7s,
  rejected-no-medium-path 3.0s). By the defaults policy the set becomes the default; A flips it at its checkpoint
  (it owns the package and is mid-session). The hard run (`A10-set`) continues for information.

- **18:05, E complete** (`d5804eff`): `@heldout2` = 16 faults (6 clocked-trivial and 2 equivalent/unreachable moved to
  OTHER); all detections attributed. At `50692d80`: clocked 4 x 60s 5/16 (P@60s 0.19); schedule director 13/16
  (P@120s 0.74, P@600s 0.80; 3 missed at 600s); + conformance 14/16 (P@120s 0.81); **Scenario 4 x 120s 8/8 on the
  8 hardest, directed and guided, including the 3 the schedule director missed** (two at 1/4). **Merged into
  `directed-burntest` (`b3b0b81e`):** Fingerprints identical (Scenario `0eb4d766afcbc06c`, schedule
  `a6980a651f7854fd`), the three tests pass (XMLs 18:06), BurnTest 956/0/41/2/1. Common brief: `@heldout2` is run as a
  group only; its switch sites and config definitions are not to be read. E ended; no further tasks.

- **20:00, A's last session (17:23) ended with a plan only** (`3bf54ef9`; it thought it was near the watchdog limit at
  25%). A fresh A session carries out steps 1-9 (named constants; mutations for seeded draws; keyed tail; start-node
  gene; node-down crash chance; slow replies by round; adhoc flows with run options; electorate-aware cuts;
  per-shard cuts), each verified at legacy first, then **one final commit flipping all defaults** (including R10's
  set) with a new Fingerprint baseline. Then R11 (new defaults vs R10's set and stack2; controls first, keys 1 and 2).

- **20:53, A's review round built** (track-A `a2fc6523`..`43fbc646`, each at legacy with Fingerprints identical; the
  **defaults flip `e02cb020`**: R10's set plus keyed tail, start-node gene, node-down crashes 0.1, slow replies by
  round, adhoc flows with run options, electorate-aware fast cuts, per-shard cuts 0.5; seeded-draw mutations).
  **New schedule Fingerprint `d910738ed5a038d7` actions `2d5816322f4187ac`**; Scenario unchanged. The legacy values
  reproduce `a6980a651f7854fd` exactly; KnownDetections' two schedule entries and the fetch-gate tail reproducer
  pinned. Tests (DirectedBurnTest x3), BurnTest unchanged; control smoke clean at keys 1 and 2 (35s per config).
  Note: clients lose their transaction in 10.9% of control runs (3% before), from downed nodes that never heal.
  Electorate cuts apply to the fast PreAccept only. **R11 queued (queue 16, `bench-A11` at `6cc41288`, -jobs 3):**
  controls keys 1 and 2 first (gate), quick, 9 hard x 8 x 600s at keys 1, a keys-2 pair (new vs R10's set, 4 x 600s).
  Merge into `directed-burntest` after the controls are clean.

- **22:00, R11 controls clean** (`A11-controls-k1`, `-k2`: 32/32 each, no over-budget runs); quick 4/4 x3 and
  instability 3/4 (MTTD 50s vs 12s in A10-set-quick; within its 3-4/4 history). **Merged track-A into
  `directed-burntest`**: build, Fingerprints (schedule `d910738ed5a038d7`, Scenario `0eb4d766afcbc06c`), the three
  tests (XMLs 22:02), BurnTest 956/0/41/2/1. R11's hard runs continue for information.

- **22:20, B merged `directed-burntest`** (`b9ca51b2`; Fingerprints `d910738ed5a038d7`/`0eb4d766afcbc06c` with
  conformance off; tests; BurnTest). Request 10 revised (~33 CPU-h): false positives with new `-keys 2` arms (every
  earlier false-positive run was single-key), and value over `@tuned,@unseen,@heldout2` (group scores only) and the
  hard configs, each with a matched baseline. **Queue 17**: (a) after queue 15 at -jobs 2, (b) after queue 16 at -jobs 4,
  then B.

- **22:28, R10 hard done** (`bench/A10-set` vs `stack2`, 8 x 600s): TUNED mean P@600s 0.21 -> 0.22; pooled 15 -> 16;
  higher on 3 (fast-quorum-medium-path 0 -> 1/8, privileged-coord-wp 0 -> 1/8, committed-no-wait 0 -> 1/8), lower on
  medium-path-quorum (1 -> 0/8) and privileged-skip-earlier-wait (3 -> 2/8), discard-preaccept-deps 8/8 both (rate
  0.68x). "Not worse" by A's rule; not an improvement; still below base2's 0.31. A resumed by queue 15 to read it.

- **22:30, A's R10 verdict** (`7764c46b`): adopted as "not worse" (stable-fast-ignore-promised's quick MTTD 2.08x of
  A6-quick, a hair past 2x at ~1s; counted as noise). Against base2 (`stack1-slowscatter`) pooled 23 -> 16, so
  placement does not recover stack2's drop; discard-preaccept-deps rate 0.37x (p 0.047). Remaining suspects: the
  entry point of direct starts (Recover 65% vs MaybeRecover before A2) and fetch gating. A's queue-15 message said
  "do not flip yet", superseded by the user's defaults policy; the set stays default (no revert). For the user: an
  ablation of the entry point and of fetch timing on the new defaults.

- **22:50, the user:** finish all feature improvements before any ablations; then study which features matter.
  Proposal 8 agreed; proposal 4 agreed, with "hold" waiting only until the members' replies are **sent**; proposal 5
  (fetch sources by the composition vocabulary) to be confirmed. Proposal 1 under discussion: the user wants delivery
  order encoded by a short random value per slot (or per run), controlled also against other active slots so that
  they can interleave, with replies controlled the same way; plus **qualitative, meta-randomised interleaving
  distributions** across phases and transactions (e.g. favour the earlier or later transaction, chosen per slot), since
  uniform interleavings rarely find interesting ones. A resumed on 8, then 4 (authorised to edit Genome/Scenario
  with Scenario's Fingerprint unchanged). No ablations queued.

- **23:20, the user's interleaving model (under discussion, the highest-impact part of the model):** at each round S,
  decide for every pending message of earlier rounds (scope mode: intersecting / non-intersecting / all) whether it
  is delivered before, with or after S; every round counts, with a lower chance for fetches and retries; replies the
  same way, with a run mode that delivers them immediately; a qualitative per-slot level (none / one / minority /
  minimal quorum / all at low chance) and, independently, intersecting or non-intersecting replicas or coordinators;
  "intersecting" = S's cut. My reply: agree from first principles. Sharpen: protocol thresholds (one, quorum-1,
  quorum, fast quorum, all) and one shared role vocabulary. Central issue: catch-up at intersecting nodes is the same
  decision as proposal 4's composition and hold; proposed that the composition owns reply-time overlap. Missing: start
  timing relative to levels; per-(S, P) keying under a per-S mode; reply content follows request order; deferral vs
  drop; per shard; it replaces late positions, scatter, slow replies, blend and relations. Proposed: R writes the
  design note; A does 8 now and holds 4 for the joint design.

- **23:30, A had already built 8 and 4 at legacy** (`ebd4b304` 8; `1f4fdd69` QuorumAudit from track-R; `86e51703` 4;
  notes `00732b59`). **4's QuorumAudit is null:** compositions at 0.3 or 1 leave Q3 and Q8 unchanged (Q6 +10% at
  chance 1, keys 1); the liveness tail releases ~11 held parts per run against ~2.4 kept until replies are sent; the
  reference sets were the planned early parts, not actual repliers; 87% of decision sets empty, 61% of non-elector
  pivots void. Input to the joint interleaving design. A fresh: flip 8 alone to default (new Fingerprint, checks,
  smoke at keys 1 and 2), 4 stays at legacy, then a request for 8.

- **23:45, the user agrees with the sharpened model** and with the "missing" items as proposals; the composition owns
  the reply-time overlap (option (a)); **new level SUSPECT_FAST** (the fewest PreAccept deliveries such that a recovery
  quorum cannot rule out the fast path; "in many ways the most dangerous protocol state"), with a dedicated, favoured
  recovery feature (a recovery quorum of exactly those witnesses plus non-witnesses). **Compatibility:** for this major
  change, a dedicated cleanup pass will find new genomes per fault and then remove the deprecated mechanics. R resumed
  to write the design note (`plans/tracks/R-interleaving.md` on track-R); A implements after the user's review.

- **Overnight (11-23 23:45 to 11-24 13:05; the coordinator's loop had stopped with its turn, so the machine idled
  from 10:57):**
  - **R11 read by A** (`18983ba9`): controls clean (keys 1 and 2); hard keys 1 A10-set 16 -> 14 (2 higher, 4 lower),
    stack2 15 -> 14; keys 2 R10's set 7 -> new 4 (0 higher, 3 lower); instability 3/4, MTTD 12 -> 50s (p 0.069).
    Nothing significant; three measures lean lower. Defaults stay (policy). A proposed R12 ablations (per-shard
    cuts, node-down crashes): **not run**, per the user (features first).
  - **8 is the default** (`85e1759d`, notes `383b9e73`): schedule Fingerprint `d1c3c35082c56896 actions
    88b64e5705e60cbd`; `-schedule-config scenario` reproduces `d910738ed5a038d7`; tests, BurnTest, smoke clean.
    R13 (its controls and quick) queued as queue 18. 4's findings for the joint design written up.
  - **B's Request 10** (`d1174e86`, `0deed714`): false positives on controls. RR8 (10 detections, 2 genomes) was an
    oracle bug (accepted no-ops registered per store, not per key), fixed. **RR7_REJECT_NOT_FAST (8 detections, 2
    genomes, Scenario director, keys 1) unexplained: oracle error or a real divergence** (a replica rejected a fast
    path after a full fast quorum of t0 votes, citing a write committed with empty deps). B resumed to diagnose.
    Value: TUNED P@120s 0.28 -> 0.41, hard P@600s 0.19 -> 0.39, HELDOUT2 (group) 0.71 -> 0.81, UNSEEN 0 -> 0;
    RR8 adds nothing out of sample. recover-accept-skip-wait and privileged-skip-earlier-wait are 0/4 without the
    oracle at the new defaults (3/8 each in stack2).
  - **R's session was refused by the safety classifier** while writing the interleaving design note (36% context;
    its measurement commit `adfbc935`: QuorumAudit fast-path state of recovery quorums, SUSPECT_FAST formula
    max(1, r - m - e)). The note was not written. For the user.

- **13:20, callbacks built** (PLAN section 8): `agents/notify.sh`, `agents/inbox/`, `agents/run-agent.sh` (wraps every
  agent session; notifies on end), watchdog notifies, `events.sh` consumes the inbox, and the session extension
  `agents/coordinator-inbox.ts` (registered in `~/.pi/agent/settings.json`; `~/.pi/agent/extensions` is read-only)
  wakes the idle coordinator. Needs a `/reload` of the coordinator's session. A one-off watcher notifies for B's
  current session and queue 18, which predate the wrapper, plus a test event.
- **R restarted fresh on claude** (the user: (1), then gemini if refused again) to write the interleaving design
  note, section by section with commits.

- **13:40, R's interleaving design note** (track-R `plans/tracks/R-interleaving.md`, sections 0-13, commits
  `6bf4fb0e`..`cc36541b`; measurement `b970dde6`): positions go for messages; time advances by round events; at
  each round S, in order: cut, composition (P-first or S-first at shared nodes), catch-up (before / with / after S,
  deferral re-decided at the next round), keyed order; acyclic, one round window at a time. SUSPECT_FAST = r - m - e
  = fq - f fast votes inside the recovery quorum (the paper's |Q| - e; void at rf 3; privileged coordinator outside
  the quorum with its own vote), plus EXCLUDE and CONFIRM. Dedicated recovery feature (exactly k fast voters plus
  non-witnesses; SUSPECT / CONFIRM / EXCLUDE / ABOVE per shard). Measured (1,500 control runs): 381 of 722 recoveries
  reaching the fast-path decision proceed in the unknown state (a third exactly at SUSPECT_FAST); **CONFIRM never
  happens** (0 in 1,500). 10 open questions for the user. **Integrity note:** R saw two `h2_*` switch sites while
  reading the recovery rule (recorded, not used).

- **13:47, R13 clean** (`A13-controls-k1`, `-k2`: 32/32 each, no over-budget runs; quick 4/4 on all four, instability
  MTTD 34s). **Merged track-A** (`383b9e73`): schedule Fingerprint `d1c3c35082c56896`, Scenario `0eb4d766afcbc06c`,
  the three tests (XMLs 13:47), BurnTest 956/0/41/2/1.

- **13:50, A resumed on R's open question 9** (state leaking between runs in one JVM, A's finding 6): find it, check
  whether it affects replays and bench trials, fix and test. Not blocked on the user's answers to the design note.

- **14:10, the user on R's note:** composition and catch-up partition P's pending messages by destination (explained
  with an example); SUSPECT_FAST keeps R's original definition (boundary of the unknown state; the user's interest is
  the *falsely suspected* fast path, R's "hidden dissent"), with the privileged/Unoptimised difference explicit;
  question 6 via a director-controlled TopologySorter. R was stopped mid-revision (after `cca3dfe2`) and resumed with
  the correction. Checked in the implementation: `RecoveryTracker.inferFastPathDecision` returns Accept only when the
  fast-path accepts among recorded replies (plus a privileged coordinator's vote) reach fastQuorumSize per shard, so
  with a full electorate at n = 5 (fq 4, r 3) a recovery can never confirm by votes. (While reading that file my
  output showed one `h2_*` site; noted, not used.)

- **14:13, R's note revised** (track-R `cbfd5da2`..`940b77aa`): 1.1 composition/catch-up partition with a worked
  example; SUSPECT_FAST back to the boundary of unknown (fq - f votes in Q; delivery level fq - f Unoptimised, fq -
  f + 1 privileged); table for rf 3/5/7; a single-shard recovery records exactly r replies at its inference, so more
  than r only per shard of a multi-shard recovery; the harness shrinks electorates only above fq, so CONFIRM is
  unreachable for Unoptimised single-shard recoveries in the benchmark (weight drawn only where possible); new
  FALSE_SUSPECT variant (weight 0.4: Q holds exactly SUSPECT_FAST votes while electors outside cannot vote t0); fetch
  sources via a director-controlled TopologySorter (one caller, ReadTracker: reads, fetches, recovery waits; status
  kept HEALTHY; today's choice is biased to the highest id; option `-schedule-sources`, step 0 of A's plan). Open
  questions 11-14 for the user.

- **14:15, A: no cross-run state leak** (finding 6 was a mislabelled QuorumAudit file; `IsolationCheck`: 0 of 40
  genomes differ after 200 other runs). **Found and fixed a replay bug** (`cceb36f7`): `DirectedBurn -genome` never
  applied `legacyScheduleArgs`, so since the first default flip a hand replay of an older reproducer ran at today's
  defaults (1 of 29 A11 reproducers detect without the mapping, 29 of 29 with it). KnownDetections and bench trials
  unaffected. Tests `testIsolatedFromEarlierRuns`, `testReproducersComplete`. **Merged into `directed-burntest`**
  (Fingerprints unchanged, the three tests pass at 14:16). Any conclusion from a hand replay before `cceb36f7` should be
  re-checked (e.g. my 11-20 replay of a BC-cases reproducer).
- **14:20, the user agreed** with my leans on R's questions 11-14 (accept rf 3 as written; degraded nodes as a later
  feature; the sorter falls back to the default on a context mismatch, counted; Y's coordinator by a role so its
  clock is ahead). A starts implementing the interleaving model.

- **14:45, A: step 0 and step 1 of the interleaving plan** (track-A `0099fa9b` replays get `-max-run-seconds 30`;
  `de2b0c9e` the director's TopologySorter, `-schedule-sources sorter`, off; on: schedule Fingerprint
  `69cafe9281f07b59`; `1959f3b9` `Levels`/`Roles` as pure functions with `LevelsTest`; R's QuorumAudit extensions
  cherry-picked). Sorter context matched in 1,650 of 1,653 sorts (0.2%, under 1%, so the API stays); first sorts hit
  the drawn role 85-90%. `Levels` matches R's table and agrees with `RecoveryTracker.inferFastPathDecision` on random
  quorums (property test). Deviations for R's review: coordination kind found from the call stack; source genes
  keyed per transaction and kind. **Integrity:** A saw the UNSEEN switch `recoverCoordVoteWaitUsesRf` and its test
  while reading RecoveryTracker; not used; told to filter fault lines. A resumed for steps 2-9 and the flip.

- **15:08, A step 2** (`c4aad8d7` decide0 split, no behaviour change; `36b9a657` `-schedule-delivery
  positions|levels` with `RoundEngine`: round events, threshold cuts by keyed rank, replies immediate, no catch-up
  yet, releases oldest-first). First smoke stuck (CheckStatus retry loop) -> throttle repeats; re-run smoke clean at
  keys 1 and 2. Deviations for R: genes keyed by round key (`T0:PRE_ACCEPT`) with `round` override lines; held-back
  messages without waiters released before the tail's timeouts; crashes and node faults inert until step 6.

- **15:30, A steps 3-5a** (`37103924` catch-up, `908ab481` reply levels with a 0.3 immediate-replies run mode,
  `c2f852d3` compositions; behind `-schedule-delivery levels`, Fingerprints unchanged, smokes clean). Tail still
  releases most held-back messages (after 5a per run: 5.6 for a waiter, 1.75 none waiting, 5.0 drained at the end),
  above R's 20% pass mark; to be judged at step 9 once anchors are in. More deviations for R (one catch-up weight
  vector per earlier round kind; simple reply compositions; overrides at step 8). A fresh for 5b onwards.

- **16:30, A steps 5b-7** (`ed9632d7` anchors with Y's coordinator waiting until it has seen X; `Options.copy` fix:
  it dropped LEVELS/sorter options so meta-randomised schedules fell back to POSITIONS; `8f39acf5` crashes, node
  faults and fetches under LEVELS; `09b496f4` per shard; the coordinator now counts in its own cut). Tail releases
  ~220 per run against ~200 deferrals, far from R's 20% mark; arranged dissent 3.1 -> 1.8 per run. Design questions
  (ONE in a cut delivers nothing if the coordinator counts; waiting PreAccepts for planned suspect recoveries;
  anchors ignoring keys at keys 2). **R resumed to review A's implementation, deviations, questions and the tail
  share**; A on step 8 (mutations, Extraction, overrides), screen and flip held for R's review.
- BC-fp6 (queue 19): the two schedule-director lines read 0/8 detections each (scenario lines still running).

- **16:48, R's review of A's implementation** (track-R section 14; `d7dadb23` merge, `bff2aecf` experimental
  counters and six rules behind `-Dr.exp`, not for merging; `bench/R-review-levels/`): A's deviations accepted (with
  guard tests), except release-without-waiter ordering; found three more (waiter definition too broad; undefined
  inside levels fall back and inflate ONE; anchors on never-sent rounds wait for quiescence). **Tail share 75% at keys
  1 (69% keys 2) -> 27% (26%) with all six rules**: half the problem is rounds whose cut or reply level the sender
  meets alone (~115 of 219 round events per run are polls, CheckStatus, InformDurable), plus remainders above top-up
  levels, plus release order. Dissent (3.1 -> 1.8) not yet fixed: hypotheses (tail releases X's PreAccept remainder
  first; quiescence fallbacks start recoveries late). Prioritised list for A (14.6). **Four decisions for the user.**

- **17:00, B's Request 11 clean** (`bench/BC-fp6-*` at `732fec3a`: 64 trials, 0 conformance detections, keys 1 and 2,
  schedule and Scenario directors). **Merged track-BC** (`b48e163b`: increment 5 RR8, fatal-observation rule id, the
  RR8 and RR7 oracle fixes) into `directed-burntest`: Fingerprints unchanged, the three tests pass (17:01). B resumed
  by the queue to read it.

- **17:02, A step 8** (`5e8ef3b0` round keys as R specifies, explicit genes and LEVELS mutation operators;
  `f2c23c4c` materialisation, Minimisation and Relaxation for LEVELS; a sender-omission bug in ALL cuts fixed;
  replays exact for 8+48 genomes; smokes clean). Transcribing old POSITIONS reproducers deferred to the cleanup
  pass. A fresh on R's review items that need no decision (waiter definition, renormalised inside levels, early
  anchor fallback, key-aware anchors, guard tests); the four user decisions pending.

- **17:04, B** (`a622c18f`): two of its three C-rr-4a mechanisms are covered by R's model (per-shard splits, which
  need a nonzero default `perShardChance`; straddling recovery quorums via compositions and per-shard anchors); the
  third lacks anchors on another transaction's recovery round and a "holds the other re-accepted" role (sent to R).
  **Open question 1 summarised for the user:** the paper (R l.41) and the TLA+ spec (l.337-341) put every earlier
  undecided conflicting transaction, pre-accepted ones included, in a recovery reply's wait set; the implementation
  does so only with a privileged coordinator (checked by RR8), otherwise only accepted ones that may execute later.
  Common (~22,600 times in 8 x 30s of controls), never a failure; argued safe because recoveries commit with quorum
  deps (RD4), unproven for the medium path. Options: ask the authors; a TLC check; a targeted schedule.

- **17:06, R section 15** (`524ec313`): compositions already reach other transactions' rounds; two small additions
  for A after its current items: anchors on another transaction's recovery rounds (`AC+`/`CM+` = at a recovery
  ballot; `anchorOtherChance` 0.1; Y by overlapping keys) and two roles on Y's state for recovery quorums ("holds Y
  re-accepted, X undecided"; "has Y decided, X not"; 0.1 each). `perShardChance` already 0.5 at the defaults.

- **17:33, A: R's undecided-free items** (`91ab8e28` waiter definition; `2052fb30` renormalised inside levels;
  `e0c25734` early anchor fallback; `c2a5b9d9` key-aware anchors, 10% unrelated; guard tests). Tail share 75.9% ->
  69.8% (keys 2: 75.8% -> 69.2%), almost all from the early fallback (quiescence fallbacks 2.29+3.31 -> 1.12+1.40);
  dissent barely moved (1.13 -> 1.24; keys 2 1.81 -> 1.83). With the new waiter definition R's rule C (hold releases
  nobody waits for) would hold ~187 releases per run (R measured 74), so its effect and liveness risk are larger.
  Smokes clean at keys 1 and 2. A resumed on R's section 15 additions while the user decides the four points.

- **17:56, A section 15 additions** (checkpoint 16): other-transaction anchors drawn 1.09 per run (reached 0.59,
  quiescence fallback 0.42, mostly Y never re-proposing); "Y re-accepted" role in the cut 0.53, "Y decided" 0.69; tail
  69.2% -> 70.2%, dissent 1.83 -> 1.99 (keys 2). Bug fixed (a mutated anchor without Y fell back to itself: IOOBE in
  guided smoke). **C-rr-4a at keys 2 (control, 4 x 30s, conformance): positions 10 in one seed; interleaving 2 (off)
  and 4 (on) over four seeds; C-rr-4b ~2,050 vs 9,249.** The new model reaches these multi-shard recovery cases far
  less, at equal runs/s; A's guess: the tail delivers leftovers at once, so late re-proposals rarely overlap a later
  recovery. Step 9's screen must include C-rr-4a. Waiting for the user's four decisions.

- **18:05, the user on R's four points:** (1) yes, ONE = one other replica for cuts and reply levels, provided
  delivery to a given coordinator stays a separate choice (the rank head roles P_COORD/X_COORD/Y_COORD); (2) yes,
  rule C; (3) asks why ALL 0.6 for superseded remainders rather than not delivering them; (4) asks what
  suspectDeliverChance controls. A resumed on 1 and 2.

- **18:15, the user on points 3 and 4:** superseded remainders should favour lingering (NONE) and dropping over
  delivering (delivery increases knowledge and reduces ambiguity). My caveats: NONE is late delivery, not less
  knowledge (it arrives at a later round or at the drain); keep ALL ~0.2 so "a round or two late" is common; make DROP
  kind-dependent (more for replies and PreAccept/Accept remainders, less for Commit/Apply). Proposed NONE 0.5 / DROP
  0.3 / ALL 0.2; watch runs/s, tail share, recovery counts, C-rr-4a/4b. suspectDeliverChance 0.75 agreed, to be tuned
  later. **Documentation:** A to create `plans/parameters.md` (every parameter: option, default, meaning, rationale,
  who decided and when, evidence, tuning range), kept current. Pending for A at its checkpoint.

- **18:19, A: points 1 and 2 built** (head roles with `LevelsTest.headRoleFirst`; X_COORD delivered first 1.87 of 1.89
  draws per run; ONE as one other; rule C). **Tail share 69.8% -> 13.5% at keys 1 (70.2% -> 14.1% keys 2)**; with the
  drain 25%; the model delivers ~148 deferred messages per run itself; C-rr-4a 5 -> 12 over four 30s seeds (p ~0.06;
  positions ~10 in one); smokes clean. A resumed with points 3 (NONE 0.5 / DROP 0.3 / ALL 0.2, DROP by kind) and 4
  (0.75), `plans/parameters.md`, then dissent reservation, the screen and the flip.

- **18:42, A points 3-4 built** (`17aefc32`: superseded remainders linger/drop/all 0.45/0.35/0.2 for
  PreAccept/Accept/BeginRecovery/aux, 0.65/0.15/0.2 for Commit/Stable/Apply, 0.4/0.4/0.2 for replies;
  suspectDeliverChance 0.75), `97e06dde` **`plans/parameters.md`**, `d5a64d02` rule E (null: dissent unchanged,
  kept), `df3b099f` anchor-mutation test. Measured: tail 13.5% -> 14.4% (with drain 25.0% -> 22.4%), ~31 drops per
  run, unplanned home runs 11.1 -> 12.2 and fetches 11.0 -> 12.8, runs/s unchanged, C-rr-4a 12 -> 22 (one seed
  dominates). A fresh for the screen and the flip.

- **19:27, A: step 9 screen and the flip** (track-A `30ecd19b` screen, `721cf1d0` flip, `8c87a2c2`; `bench/A-screen9/`):
  tail share 14.7% (keys 2 14.5%, mark met); privileged `RECOVER_INFERRED_FAST_PATH` +55%; mixed per-shard
  fast-path states -25%; Q3 +8-25%, Q8 up, **Q6 -15-25% (mark missed)**; **order diversity at shared PreAccept voters
  16% vs 59% under positions**; at keys 2 over 4 x 30s **C-rr-4a 55 -> 22, C-rr-4b 34,001 -> 7,622, C-rr-3a 4,388 ->
  437**; cost equal; the aux rule no difference (off). New schedule Fingerprint `e259a73de4bb7bd3 actions
  c0bcf70cbee8fa81` (positions reproduces `d1c3c35082c56896`); tests and BurnTest pass; smokes clean. **Not merged.**
  Queue 20: R14 steps 1-2 (controls keys 1 and 2, quick) at `8c87a2c2`; the hard arms held. R resumed to analyse the
  order-diversity and overlap losses and propose a fix. For the user.

- **19:35, the user:** wait for R's fix before merging or the hard runs. Goal: restore the lost capability (order
  diversity at shared nodes, recovery-overlap cases) within the new design or, if the new behaviour is better for
  other reasons, understand why and make sure the old behaviour can be selected by a parameter. **A general check
  from now on: no regression in interesting state-space exploration (the screen's measures against positions)
  before a model change is merged.**

- **19:40, the user refines the exploration check:** not a hard requirement. Exploration is largely zero-sum, so a
  slippage can be the price of covering other cases; but notable slippage must be understood and restorable by a
  parameter, and unexplained dips in detection rate are always investigated (PLAN section 5).

- **20:12, R14 steps 1-2 (queue 20, `8c87a2c2`, levels default):** controls clean at keys 1 and 2. Quick: three 4/4
  (stable-fast 0.4s, privileged-commit-fail-stable 1.1s, rejected-no-medium-path 2.8s), but **instability 0/4 (vs 4/4,
  MTTD 34s in A13-quick under positions)**, with activation about the same (694 vs 812 per CPU-second). An unexplained
  detection dip: the harm after activation is missing, plausibly the order-diversity loss. To R with its analysis.

- **20:17, R's analysis (section 16, `02b05174`; `bench/R-overlap/`; experiments `e0761a7c` behind -Dr.exp):** the
  order-diversity and overlap losses come from **serial coordinator starts**: every later coordinator waits for an
  anchor on an earlier transaction's PreAccept, plus the "see X" wait, plus window priority over client releases. At
  Y's PreAccept event only 18% of pairs have any of X's PreAccept pending at Y's cut (66%: X already at
  Accept/Commit), so compositions have nothing to split. Concurrent starts: both orders 17.9% -> 49-50% (positions
  59%); C-rr-4b ~1,100 -> ~9,100, C-rr-3a ~63 -> ~460, C-rr-4a ~1 -> 10 per 30s seed; Q6 unchanged (gap to
  positions within noise). Recommendation: concurrent start for coordinators at 0.8 (released on arrival, no "see X"
  wait), anchors for the other 0.2; "see X" only for the dissent case; leave compositions, superseded weights and rule
  C. For the user: reverses "anchor every start" for coordinators, narrows answer 14. Likely also explains
  instability 0/4.

- **22:25, the user on R's section 16:** (1) do not rely on Y witnessing X to raise Y's timestamp (the see-X
  wait); restore the earlier direct mutation of MaxConflicts (as `Scenario.injectVotes` did with
  `unsafeInjectMaxConflict`), so that Y's timestamp being above or below X's is a feature drawn directly. (2) Asks
  whether a PreAccept delivered only to {its coordinator, one replica other than another coordinator} should already
  give concurrency. My reading: by design yes (anchors at "sent" and ONE are 0.3+0.2 of `coordinatorAnchorWeights`),
  but Y's release waits until X's window has delivered the whole cut (the window comes before client releases), and
  then the see-X wait; R's arms: anchored on sent with see-X 29% both orders, released before X's event opens
  without see-X 49%. So the fix may be to make low anchors take effect mid-window, not a CONCURRENT mode. A resumed:
  build (1), and screen yield-style low anchors against CONCURRENT 0.5/0.8/1.0; no default flip before the user sees
  it.

- **22:35, correction (the user asked why a cut of one replica would not give concurrency):** my 22:25 reading was
  wrong. The window holds only the opened event's decided actions (X's cut, catch-up and compositions), so with a
  cut of ONE Y is checked after ~2 deliveries. The code shows two witnessing rules instead: `anchorHeads` puts the
  coordinators of later transactions anchored on X at the head of X's PreAccept cut (so the "one replica" is Y's
  coordinator), and `heldSubmission`'s see-X wait. R's arms confound these with the start time. A interrupted and
  resumed: drop both (parameters keep them), use the direct MaxConflicts gene, then measure X's partiality at Y's
  event by Y's anchor level and X's cut level before building yield or CONCURRENT.

- **22:45, the user: steer concurrency through the first-cut distribution** (bias towards a single recipient, NONE as
  an option), not new start modes: fewer parameters, full control. Supporting reading: `cutLevelWeights` put ~60% of
  PreAccept first cuts at a quorum or more, and X's replies are delivered (step 3) before Y's PreAccept event opens
  (step 4), so X moves on first. A had committed `c92614dc` (`seeXWait`, `laterCoordinatorHeads`, pair timestamp
  genes by MaxConflicts injection, overlap counters; legacy by default, Fingerprints identical); interrupted and
  resumed: per-kind first-cut weights with NONE, screen 2-3 PreAccept biases, no CONCURRENT or yield. Watch the
  waiter-release share of quorum composition and the threshold cases.

- **23:20, A: witnessing options and small first cuts** (track-A `c92614dc`, `69b6d8bb`, `fc07bee5`, `299e0d0f`;
  `bench/A-cuts/`; Fingerprints identical, tests pass). Both orders at shared voters: positions 55.8%, levels 14.9%,
  witnessing off (W) 19.0%, + small PreAccept first cuts 17-19% (B1 NONE 0.15/ONE 0.45, **B2 ONE 0.5**, B3 ONE 0.3).
  Q6 (per 600 runs, keys 1): 400 -> W 414 -> **B2 651** (positions 529). C-rr-3a/4b (2 x 30s, keys 2): levels
  209/3,816, W 438/8,052, B2 498/6,809, positions 2,208/16,835. Instability 1/1 in each biased arm (0/1 today;
  single trials). Costs: below slow quorum at next round 26% -> 30%, exact fast 22% -> 20%, tail ~15% unchanged,
  waiter releases 2.6% -> 4.6% of PreAccept deliveries. Answer to the user's question 2: with witnessing off, X is
  still partial when Y's PreAccept is sent (~50% at sent/ONE anchors; 72-80% at X cuts NONE/ONE), but Y's event waits
  behind 3+ queued events in 56% of cases, which deliver X's remainder first. NONE level not needed (B1 = B2).
  Queue 21: R15 steps 1-2 (controls k1/k2, quick) for B2 at `fc07bee5`; step 3 (hard, 12 CPU-h) held for the user.
  A fresh: diagnose which events and rules deliver X's remainder before Y's event; propose 1-2 restorable mechanisms.

- **00:05, queue 21 (R15 steps 1-2, B2 at `fc07bee5`):** controls clean at keys 1 and 2 (both modes, liveness).
  Quick (`bench/A15-quick`): stable-fast 4/4, privileged-commit-fail-stable 4/4, rejected-no-medium-path 4/4 (0.7x,
  p 0.73), **instability 3/4 (MTTD 92s; A14 levels 0/4, p 0.049; A13 positions 4/4 at 106/h, here 39/h, p 0.23)**:
  restored by A's rule (3/4 or better). Step 3 (hard) still held for the user.

- **00:19, A: the order-diversity gap diagnosed** (track-A `3c8c4347`, `3437b326`, `4fba867e`, `cc8354e6`;
  `bench/A-gap/`; options off, Fingerprints identical). Mostly **overlap in time, not order**: under B2, 62% of
  conflicting pairs with common voters have disjoint PreAccept vote intervals (positions 25%); among overlapping pairs
  both orders 58% (positions 78%), so ~2/3 of the gap is overlap. Cause: coordinators held until their anchors (25% of
  "X finished" from X's coordinator crashing); "X partial at Y sent" was mostly X's own event not yet open (FIFO).
  Arms: random event position for coordinators' PreAccepts (E1) or all events (E2) +1pp; catch-up only for the
  event's own transaction (C) +5pp both orders but Q6 -27%, Q3 -25%, drain 16 -> 26 per run (cross-transaction
  catch-up produces Q6). A resumed: screen `coordinatorAnchorWeights` shifted to sent/ONE (an existing parameter's
  bias, the user's preferred kind of lever). For the user: is both orders still a target, given B2's Q6 is 23% above
  positions; and whether holding a share of coordinators at all is wanted.

- **00:33, A: anchor weights on B2** (track-A `c2782e40`, `bench/A-anchors/`; measurement only). A2
  (`coordinatorAnchorWeights` 0.6/0.25/0.05/0.05/0.03/0.02): both orders 18.2% -> **31.0%** (positions 55.8%);
  disjoint pairs not from crashes 50.7% -> 24.3% (positions 24.5%); both orders among overlapping pairs 58-59% in every
  levels arm (positions 78%: FIFO event order); Q6 per CPU-hour flat (-2%), Q3 up; C-rr-3a/4a/4b 498/5/6,809 ->
  925/20/14,931 (positions 2,208/26/16,835); fast paths 6.3% -> 2.7% (positions 3.7%); tail 13.8%. Crashes of X's
  coordinator before its PreAccept are 33% of A2's disjoint pairs (~12% of all). Queue 22: controls and quick for
  B2 + A2 at `c2782e40` (`bench/A16-*`). A resumed: analysis of the crash timing and the in-overlap order gap.
  For the user: B2 + A2 as the default; the crash question; the B2(+A2) hard run.

- **01:01, A: crashes and order** (track-A `3b860027`, `bench/A-crash-order/`; option `levelsCrashAfterSend` off;
  tests pass). Under levels a crash at slot k fired as round k was sent and **dropped all of round k** (positions
  delivers it): a fidelity bug, a third of A2's disjoint pairs. Crash-after-send on B2 + A2: disjoint 36.4% -> 28.5%,
  both orders 31% -> 45%, Q6 660 -> 924 (+40%), C-rr-3a 925 -> 333 (2 seeds). Plus keyed event order
  (`levelsEventOrder=2`, removes FIFO): earlier-first-everywhere 15-17% -> 11.8% (positions 11.5%), later-first
  0.5% -> 2.8% (2.3%), **both orders 47-48%**, Q6 917, C-rr-3a 1,572. The remaining ~7 points are pairs with 1-2
  common voters, from small cuts and drops: Q6's trade. Queue 23 (after 22): controls and quick for the full
  candidate at `3b860027` (`bench/A17-*`). A: more C-rr seeds, keys-2 QuorumAudit, and the flip prepared on
  `track-A-flip2` (not merged).

- **01:17, queue 22 (B2 + A2 at `c2782e40`):** controls clean at keys 1 and 2. Quick (`bench/A16-quick`) vs A15
  (B2): 4/4, 4/4, 4/4, instability 3/4 at 66.7/h (B2 39.2/h; positions A13 106.5/h). Queue 23 (full candidate) started.

- **01:48, A: the full candidate measured and the flip prepared** (track-A `a8ebbb1c`, `b03feeae`; `bench/A-cand/`;
  flip on **`track-A-flip2` `ad855e24`**, not merged). C-rr over six seeds (keys 2, 30s) positions / B2+A2 / full:
  3a 6,135 / 2,767 / 5,280; **4a 87 / 45 / 27; 4b 46,881 / 40,683 / 31,245** (to explain). QuorumAudit keys 2: both
  orders 55.8 / 31.2 / 48.2%; in overlapping pairs 79 / 59 / 72%; Q6 474 / 648 / 899; Q3 205 / 222 / 248; runs/s
  44 / 49 / 47. Paths fast/medium/slow: full 4.0/2.5/93.5, positions 4.7/4.0/91.2 (medium -40% in both levels arms);
  heard below slow quorum 28 / 13 / 8%. Flip: `-schedule-levels-defaults 2` (1 = old levels values), absent -> 1;
  schedule Fingerprint **`4f8a2242f84030f8` actions `b20926289c7dbef8`** (1 gives `e259a73de4bb7bd3`, positions
  `d1c3c35082c56896`), Scenario unchanged; tests pass, BurnTest 956/0/41/2/1, smokes clean. A resumed: explain the
  4a/4b drop (crash fix vs event order) and the medium-path deficit.

- **02:03, queue 23 (full candidate at `3b860027`):** controls clean at keys 1 and 2. Quick (`bench/A17-quick`):
  stable-fast 4/4 (0.34x vs A16, p 0.12), privileged-commit-fail-stable 4/4, rejected 4/4, **instability 1/4
  (8.3/h; A16 B2+A2 3/4 66.7/h, p 0.063; A13 positions 4/4, p 0.013)**, activation unchanged (666/s vs 690). Fails
  A's rule (3/4 or better): an unexplained dip to investigate. Queue 24: instability 12 x 120s, loop seed 52, arms
  positions / B2+A2 / +crash-after-send / +keyed event order / full (`bench/A18-inst-*`), to separate the two
  changes with power. The flip stays unmerged.

- **02:34, queue 24 (instability 12 x 120s, seed 52, `3b860027`):** positions 8/12 (MTTD 107s), **B2+A2 10/12
  (57s)**, +crash-after-send 6/12 (157s; vs B2+A2 0.36x, p 0.067), +keyed event order 9/12 (79s), full 4/12 (289s;
  0.20x, **p 0.004**). Activation 669-723/s in all levels arms. So the instability dip is the crash fix, and the event
  order is neutral; the old levels crash (the round dropped, X known only to its coordinator) reaches something
  instability (and plausibly C-rr-4a/4b) needs. Suggests keeping "crash before the send" as a drawn share rather than
  removing it. For A when it ends.

- **02:37, A: the slippages explained** (track-A `1ab6fb55`, `b72d3498`; `bench/A-rr4/`; measurement only). C-rr-4a
  (six seeds, keys 2): positions 89, B2+A2 42, +crash fix 14, +event order 50, full 25; 4b 47,325 / 36,855 / 35,379 /
  28,761 / 30,655. The 4a loss is the crash fix: a legacy slot-2 crash dropped the Commit after an Accept quorum (60% of
  B2+A2's 4a); the 4b loss is the keyed event order. Positions sends the crashed slot's round 96/45/25/1% by slot,
  so old levels (never) and the fix (always) both miss positions' "crash after hearing round k, before round k+1".
  Proposal: a crash after round k's send at a drawn reply level (NONE = the fix). Medium paths: short of fast votes
  from a slow quorum of electors (11.8% -> 7.3% of medium-flagged decisions; levels delivers in blocks); candidate a
  composition level, not built. A sighting: a grep printed one fault-switch line (`CoordinateTransaction.java:130`),
  site not opened, recorded. A fresh: build the crash point by reply level, screen, request instability.

- **03:19, A: crash reply levels** (track-A `8089cddd`, `dae07d18`, `b1f5996f`; `bench/A-crashlv/`; option
  `crashReplyWeights` NONE/ONE/QUORUM_1/QUORUM/FAST/ALL, null legacy; `levelsCrashAfterSend` now its NONE-only alias,
  replaying FC's `4f8a2242f84030f8`; Fingerprints identical; tests pass). On B2+A2+event order, W1-W3 keep FC's
  overlap (both orders ~49%, keys 2) and 3a (~6,100-6,300; positions 6,141), restore 4a (49-55; B2+A2 42, FC 25,
  positions 89) and 4b (~38,700; B2+A2 36,855), Q6 940-1,003 (keys 2). W3 (0.1/0.1/0.1/0.4/0.1/0.2) matches legacy's
  "crash after a quorum, next round dropped" (1.97 vs 1.84 per run; positions 1.25). Open: positions fires ~2x the
  coordinator crashes (6.5 vs 3.6; levels never fires a crash at an unsent slot). Queue 25: R16 (instability 12 x
  120s, seed 52, W3 and W2 at `8089cddd`; rule >= 9/12 restores, <= 6/12 not), then for the first restoring arm
  controls (keys 1, 2) and quick.

- **03:31, queue 25 (R16 at `8089cddd`): inconclusive.** Instability 12 x 120s, seed 52: W3 8/12 (MTTD 104s), W2
  7/12 (131s); vs B2+A2 10/12 0.55x (p 0.23), vs EO 9/12 0.76x (p 0.63), vs FC 4/12 2.8x (p 0.14); positions was 8/12
  (107s). Controls skipped by the gate. Queue 26: 24 x 120s at seed 53 (trial seeds disjoint from 52's) for W3, EO
  and B2+A2, to resolve whether crash reply levels cost instability against the legacy crash.

- **03:57, queue 26 (instability 24 x 120s, seed 53, `8089cddd`):** **W3 22/24 (MTTD 52s)**, EO 19/24 (66s), B2+A2
  18/24 (79s); W3 vs B2+A2 1.52x (p 0.21). Pooled with seed 52: W3 30/36, EO 28/36, B2+A2 28/36. So crash reply
  levels cost no instability (the seed-52 1/4-style dips were noise plus the NONE-only crash fix). **Candidate 2** =
  B2 + A2 + keyed event order + W3. Queue 27: its controls (keys 1, 2) and quick at `8089cddd` (`bench/A21-*`).

- **04:42, queue 27 (candidate 2 at `8089cddd`):** controls clean at keys 1 and 2 (both modes, liveness). Quick
  (`bench/A21-quick`): 4/4 on all four (instability MTTD 57s; vs A13 positions: 0.59x p 0.48, others 0.75-2.7x, none
  significant). Candidate 2 passes the gates so far; awaits A's medium-path/crash-count work and the user's decision
  on the flip and the hard run.

- **04:50, queue 28: the hard run for candidate 2** (my call, the machine otherwise idle overnight; measurement only,
  can be stopped): 9 hard configs x 8 x 600s at `8089cddd` (`bench/A22-hard-c2`), then the same-code positions arm
  (`bench/A22-hard-pos`), ~3 h each at -jobs 4. Comparator also A11-hard (positions, older code, same seed).

- **05:20, A: medium paths and dead crashes** (track-A `07ef9919`, `bfac120a`; `bench/A-medium/`; options off,
  Fingerprints identical, tests pass). Two composition/catch-up forms for medium paths measured null and removed
  (X's fast votes are lost before its remainder is delivered: 60% of coordinators start at X sent). What works is a
  seventh `coordinatorAnchorWeights` weight (Y starts once X's PreAccept has reached a slow quorum): at 0.1 / 0.2
  (from "sent"), medium paths 361 -> 447 / 574 (positions 466; keys 2), but both orders 49 -> 43 / 38%, C-rr-3a and
  4b down ~20 / ~35% per 1,000 runs; Q3, Q6, 4a flat. A trade for the user. `levelsCrashDeadAtLast` (a crash at a
  slot its flow never sends fires after its last round): coordinator crashes 3.62 -> 6.35 per run (positions 6.46),
  recovery crashes 0.43 -> 1.07 (1.08); QuorumAudit flat except Q3 keys 2 279 -> 251; C-rr within noise. Queue 29:
  R17 with more power (24 x 120s, seed 53, -jobs 1) for W3+dead crashes and Q10+dead crashes.

- **06:17, queue 29 (R17, instability 24 x 120s, seed 53, `07ef9919`):** W3 + dead crashes 21/24 (MTTD 59s), Q10 +
  dead crashes 20/24 (65s), vs W3 22/24 (p 0.76, 0.54): both pass. Dead crashes join: **candidate 3** = candidate 2
  + `levelsCrashDeadAtLast`; the medium-path weight stays 0 pending the user. A resumed: flip on `track-A-flip3`.

- **07:15, queue 28 first arm: candidate 2's hard run** (`bench/A22-hard-c2`, `8089cddd`, 9 configs x 8 x 600s,
  keys 1, seed 51): **33/72 detected, mean P@600s 0.45** against A11-hard (positions, older code, same seed) 14/72,
  0.19 (and base2's 0.31). Per config: discard 8/8 (46/h vs 27/h), **privileged-coord-wp 8/8 (24.6x, p < 0.001)**,
  **privileged-skip-earlier-wait 6/8 (9.6x, p 0.015)**, recover-accept-skip-wait 5/8 (2.9x), medium-path-quorum 2/8,
  committed-no-wait 2/8 (0 before), recover-await-committed 1/8 (0), fast-quorum-medium-path 1/8 (0),
  propose-no-mark-unstable 0/8 (0). No config lower. The same-code positions arm runs now (until ~10:40).
  A's 06:17 session failed on API timeouts before any work; resumed with the same task (flip3).

- **08:26, A: the third flip prepared** on **`track-A-flip3` `45aea9c6`** (on `bfac120a`): `-schedule-levels-defaults
  3` = candidate 3 (B2 + A2 + `levelsEventOrder=2` + W3 + `levelsCrashDeadAtLast`; medium-path anchor weight 0), 2 =
  flip2's set, 1 = old levels; absent -> 1; KnownDetections pinned to 1. Schedule Fingerprint **`ef489b594700237f`
  actions `3b2b97398b43149b`** (1: `e259a73de4bb7bd3`; 2: `4f8a2242f84030f8`; positions `d1c3c35082c56896`); Scenario
  unchanged; tests pass, BurnTest 956/0/41/2/1, smokes clean at keys 1 and 2. Note: under 3, crash-after-send alone
  needs `crashReplyWeights=null`. Queue 30: R18 (controls keys 1, 2; quick) at `45aea9c6`, -jobs 1.

- **10:21, queue 28 done: same-code positions arm** (`bench/A22-hard-pos`, `8089cddd`): 18/72, mean P@600s 0.25.
  **Candidate 2 vs positions (same code, seed): 33/72 vs 18/72, mean P@600s 0.45 vs 0.25**; 7 configs higher, 1
  lower, 1 equal (0/0). privileged-coord-wp 8/8 vs 1/8 (48x, p < 0.001); discard 2.4x (p 0.10); recover-accept-skip-wait
  2.9x, privileged-skip-earlier-wait 2.7x; committed-no-wait, recover-await-committed, fast-quorum-medium-path 1-2/8
  vs 0/8. **The one lower: medium-path-quorum 2/8 vs 4/8 (0.37x, p 0.25)**, consistent with the medium-path deficit
  (A: medium paths 361 vs 466; the QUORUM anchor at 0.1 restores them at a cost in both orders) - an input to the
  user's medium-path weight decision.

- **10:25, queue 31:** the medium-path weight on detection, at `45aea9c6` (candidate 3 defaults): medium-path-quorum
  and fast-quorum-medium-path, 8 x 600s, weight 0 vs 0.1 (`bench/A25-med-*`, -jobs 3; ~1.8 h).

- **11:07, queue 30 (R18, flip3 `45aea9c6` defaults):** controls clean at keys 1 and 2 (both modes, liveness). Quick
  (`bench/A24-quick`) vs A13 (positions): instability 4/4 (MTTD 53s; 0.64x, p 0.72), stable-fast 4/4 (7.8x, p 0.008),
  privileged-commit-fail-stable 4/4 (5.1x, p 0.028), rejected 4/4 (1.1x). Flip3 passes the merge gates; merge held
  for the user's decision (and the medium-path weight, queue 31).

- **12:12, queue 31 (medium-path weight, `45aea9c6`, 8 x 600s):** weight 0: medium-path-quorum 1/8,
  fast-quorum-medium-path 0/8; weight 0.1: 2/8, 0/8. Underpowered; no difference resolved. Levels arms on
  medium-path-quorum pooled 5/24 (c2 2/8, c3 1/8, c3+0.1 2/8) vs same-code positions 4/8: a possible detection deficit
  on that fault that the 0.1 weight does not visibly close. Understood mechanism (fewer in-between vote splits) and
  restorable by the parameter; detection effect open. Recommend weight 0 (keeps both orders) and the item kept open.

- **12:15, queue 32** (machine otherwise idle; measurement only): hard runs at flip3's defaults `45aea9c6`: keys 1, 9 x 8
  x 600s (`bench/A26-hard-c3`, the would-be post-merge baseline), then keys 2, 9 x 4 x 600s for c3 and same-code
  positions (`A26-hard-k2-*`). ~24 CPU-h, ~6 h.

- **14:27, queue 32 first arm: candidate 3 (flip3 defaults) hard, keys 1:** 31/72, mean P@600s 0.42 (candidate 2
  33/72, 0.45; same-code positions 18/72, 0.25). vs positions: privileged-coord-wp 8/8 vs 1/8 (45x), discard 2.2x,
  privileged-skip-earlier-wait 6/8 vs 3/8, recover-accept-skip-wait 4/8 vs 2/8, committed-no-wait 2/8 vs 0,
  recover-await-committed 1/8 vs 0; medium-path-quorum 2/8 vs 4/8 again. Keys-2 pair running.

- **17:52, queue 32 done: keys 2** (`45aea9c6`, 9 x 4 x 600s): candidate 3 12/36, mean P@600s 0.32; same-code
  positions 6/36, 0.16. privileged-coord-wp 4/4 vs 1/4 (10x, p 0.024), privileged-skip-earlier-wait and
  recover-accept-skip-wait 2/4 vs 0/4, discard 4/4 both; medium-path-quorum 0/4 vs 1/4 (the same direction as keys 1).
  Summary of the flip3 evidence: keys 1 31/72 vs 18/72, keys 2 12/36 vs 6/36; medium-path-quorum the one fault
  lower in every comparison (pooled levels 5/32 vs positions 5/12 counting keys 2). Machine idle; awaiting the user.

- **18:00, A fresh:** investigate medium-path-quorum's detection deficit under levels (activation, route conditions
  levels reaches less than positions; then one general, restorable mechanism and a 16 x 600s check request).

- **19:52, A: medium-path-quorum's dip mostly not real** (track-A `d44d6077`, `7bd8a251`; `bench/A-mpq/`). FaultBench's
  directed mode draws a fixed genome stream per (loop seed, trial), so c2/c3/w0/w10 at seed 51 detect **the same two
  genomes**: my "lower in every comparison" counted one comparison four times (**correction**; likewise arms at one
  seed are paired, not independent replicates). Evidence is 2 vs positions' 4 (keys 1), 0 vs 1 (keys 2): not
  significant. Activation per run equal (0.249 vs 0.260); the bench's act/s gap is runs/s (855 vs 1,068), not seen in
  QuorumAudit (open question). Real part: levels takes 30-39% fewer medium paths here (fast votes from a slow quorum of
  electors 15.6% vs 24.9%: half the levels model, half B2); Contrast: the later recovery awaiting the earlier Accept
  0.32x. Five existing-distribution biases null; B2h (first cuts halfway back) MEDIUM +3-11% at Q6 -15/-22%. The
  levels half would need per-elector interleaving of concurrent PreAccepts (not built; for the user). Queue 33: R19
  (medium-path-quorum 16 x 600s, seed 52, c3 vs c3+B2h, plus positions) at `d44d6077`.

- **20:35, the user:** fine so long as feature visitation increases; medium paths on one config are for
  metarandomisation. **Merged `track-A-flip3` into `directed-burntest` (`f7e2c54f`)**: one conflict
  (RecoveryConformance, BC's C-rr-4a detail + A's counters); Fingerprints schedule `ef489b594700237f` actions
  `3b2b97398b43149b`, Scenario `0eb4d766afcbc06c`; KnownDetectionsTest, DirectedHarnessTest, DirectedBurnTest pass
  (XML 20:30); BurnTest -s 1 956/0/41/2/1. A resumed: merge directed-burntest into track-A, then a per-run first-cut
  profile mixture. **Track X launched** (explainer: run viewer, glossary, sync test; `briefs/X.md`). launch.sh fix:
  a new track needs `logs/<T>.pid` to exist (set -e on the cat).

- **21:13, Track X checkpoint; merged `track-X` (`454482fb`)**: `Explain` (trace of one run; one hook,
  `ScheduleDirector.counts` as `TracedCounts`, plus `DirectedBurn.Result.onAttach`), viewer `explainer/index.html`,
  glossary (35 entries) generated with `ExplainerSite` from `glossary.md`, `Schedule.Options` defaults/javadoc,
  `parameters.md` and `RoundEngine.redecide`'s step comments; `ExplainerSyncTest` (6 tests, pass on the main tree);
  examples control-k1, control-k2, TUNED stable-fast-ignore-promised. Fingerprints identical after the merge.
  Host copy regenerated into `directedburn/explainer/` (examples.sh resolves its output dir relative to accord-core:
  moved; for X to fix). X's open questions: raw draw values (hooks in catchUp/compose), an exact hook in
  `RoundEngine.open`, positions-model runs show no rounds. For the user's review.

- **21:25, X follow-ups merged (`0a1d0797`)**: `Tracer.opened` one-liner in `RoundEngine.open` (exact window
  attribution), `explainer/tools/examples.sh /tmp/cp-main.txt directedburn/explainer` from the root as the one
  regeneration command, generated-from stamps. Host copy regenerated (stamp `0a1d0797`). Note for X: regenerating
  rewrites the tracked `explainer/` traces and `glossary.js` (stamp churn); I reverted them; the host copy should be
  the only output, or the tracked ones regenerated only on commit.

- **21:55, A: per-run first-cut and anchor profiles** (track-A `5d62bdbe` merge of directed-burntest before X,
  `c723ee7f`, `96952f00`; `bench/A-cutmix/`; options off, Fingerprints identical, tests pass). `preAcceptCutProfileWeights`
  (B2 / B2h / old cutLevelWeights per run) and `coordinatorAnchorProfileChance` (the weights with the medium-path anchor
  0.2 per run). Control keys 1 [2], positions / c3 / MA25 (0.5/0.25/0.25 + 0.25): medium paths 285 [466] / 208 [378] /
  276 [442]; both orders 55.8 / 47.9 / 46.6%; Q6 529 / 992 / 858; C-rr-3a per 1,000 runs 951 / 1,051 / 983. On
  medium-path-quorum no mixture adds more than ~10% (positions +43%): the rest needs per-elector interleaving of
  concurrent PreAccepts. Queue 34: R20 (MA25 controls keys 1 and 2, quick) at `c723ee7f`, after queue 33. A resumed:
  merge directed-burntest (explainer, ExplainerSyncTest; glossary entries for its new options), then a design note for
  per-elector interleaving.

- **22:01, A: merged the explainer into track-A** (`6bf54678`), glossary entry `run-profiles` (`9cc0af84`; sync test
  passes), and the **per-elector PreAccept race design** (`af65a7ec`): at any delivery of a PreAccept to a node with
  a conflicting PreAccept pending there, a keyed draw (seed, both round keys, node) puts the earlier-sent one first with
  probability rho; reorders only (reach, Q6 unchanged); replaces PA<PA compositions and `pairTimestampChance`;
  `preAcceptRaceWeights` per run over OFF / 0.5 / 0.75 / 0.95 / per-pair uniform. Pass marks: medium-path-quorum's
  fast-vote share >= 22% [30% keys 2], both orders / C-rr not below c3, Q6 >= 0.9x c3. Approved to build behind the
  option and screen.

- **22:07, queue 33 (R19, medium-path-quorum 16 x 600s, seed 52, `d44d6077`):** **c3 7/16, c3+B2h 5/16, positions
  1/16** (c3 vs positions 9.3x, p 0.025). Detecting trials: c3 {1,3,4,7,10,12,14}, B2h {0,1,4,12,14}, positions {7}.
  With seed 51 (c3 2/8 vs positions 4/8), pooled c3 9/24 vs positions 5/24: **no detection deficit on
  medium-path-quorum**; seed 51 was noise. B2h not better than c3. Fewer medium paths taken remains an exploration
  measure (MA25, the race) but not a detection loss.

- **22:35, A: the PreAccept race built and screened: null** (`2dedff4a`, `bench/A-race/`): fast-vote share on
  medium-path-quorum 15.8-16.7% [21.3-22.2%] (c3 15.6 [21.9], positions 24.9 [33.5]); medium paths unchanged; both
  orders -2 to -13pp (skipped PA<PA compositions); Q6 0.90-0.97x. So fast votes are not lost where two PreAccepts meet
  while both pending; the loss is earlier (an earlier cut/release, or the clock). My call: remove the code (fewer
  parameters, less for the explainer), keep the note. A resumed: revert it, then a short blocked-fast-vote diagnostic.

- **22:44, A: race removed** (`1e843276`; Fingerprint `ef489b594700237f`, sync test and tests pass) **and lost fast
  votes diagnosed** (`60d9dd80`, `bench/A-reject/`): c3 loses 0.96 fast votes per medium-eligible decision vs
  positions' 0.78 (keys 1); the extra 0.18: +0.07 nothing conflicting first (elector's clock/timestamp already higher),
  +0.06 TxnId order inverted (a later TxnId sent before X), +0.015 a later PreAccept first (the race's target), +0.02
  recoveries. So timestamps, not delivery order: little simulated time between rounds under levels. Lever: the direct
  timestamp gene `pairTimestampChance` (the user's 2026-11-24 direction; 0 today). A resumed: screen it at 0.25/0.5,
  alone and with MA25.

- **22:53, queue 34 (R20, MA25 at `c723ee7f`):** controls clean at keys 1 and 2. Quick (`bench/A28-quick`) vs flip3
  defaults (A24): 4/4 on all four; instability MTTD 65s (0.82x), privileged-commit-fail-stable 0.88x, rejected 0.79x,
  stable-fast-ignore-promised 0.21x (p 0.036; MTTD 0.4s vs 0.1s, runs/s 107 vs 673).
  Passes the gates; held until A's timestamp screen decides the final mix.

- **23:12, A: `pairTimestampChance` screened** (`5c406c33`, `bench/A-pairts/`): at 0.25 / 0.5 it lowers the fast-vote
  share (15.6 -> 14.6 / 13.7%), medium paths (control 208 -> 157 / 128) and fast paths (3.5 -> 2.1 / 1.8%); raises
  C-rr-3a (1,042 -> 1,260 / 1,381 per 1,000 runs); both orders, Q6 unchanged. The gene can only add a higher
  timestamp, so it only blocks. Left at 0. The remaining lever for fast votes would be the clock advance per round
  (not pursued: no detection deficit). **Decision (mine): MA25 becomes the default** (`-schedule-levels-defaults 4`),
  following the user's "metarandomise what we visit less"; R20's controls and quick stand for it. A preparing it.

- **23:25, merged track-A `88a2734f` (`a9b9e6e9`): MA25 the default** (`-schedule-levels-defaults 4`). Fingerprints
  schedule `d9e28cb711a0ebee` actions `a62c7930f3f08de3`, Scenario `0eb4d766afcbc06c`; the three tests and
  ExplainerSyncTest pass (XML 23:22); BurnTest -s 1 956/0/41/2/1. Explainer host copy regenerated. A stopped for the
  user's next direction.

- **23:35, the user:** proceed with the cleanup pass overnight; clock advances make sense as a feature; a higher
  PreAccept timestamp to the backlog (PLAN section 9); the explainer looks good as a start, questions later. A fresh:
  part 1 cleanup (new reproducers under defaults 4, KnownDetections re-recorded, deprecated mechanics removed where
  nothing depends on them, positions removal only prepared on `track-A-nopos`), part 2 clock advance per round as a
  drawn feature. A may run searches itself at up to -jobs 3 overnight (no queues).

- **00:28, cleanup part 1 (a)-(b) merged (`57e6183b`, track-A `37efd35f`)**: tool `Reproducers`; 125 of 180 detecting
  trials from A21-A28 still detect at defaults 4 (all pass with faults off); KnownDetections re-recorded: 13 entries,
  12 TUNED faults (`known-schedule 4f830f8cd93dae6a`); no reproducer yet under the defaults for recover-await-committed,
  not-accept-precommitted, propose-no-mark-unstable, privileged-multi-key, replica-execution (Scenario entries kept).
  Retired: the levels review round's legacy rules, levels generations 1-2 (seeXWait, laterCoordinatorHeads, FIFO,
  crash at the send, no dead crashes): levels reproducers recorded before the third flip no longer replay (use
  `a1c156e8` or earlier). Fingerprints identical; tests pass (XML 00:28). A resumed: remove the positions-era opt-ins
  (Meta only if positions-only), then the clock (A found the simulated clock frozen and TxnIds from a logical clock,
  +100 per planned transaction; expiry against now may cost fast votes), then prepare track-A-nopos.

- **01:28, cleanup continued, merged (`3cd5d52a`, track-A `a18f78e3`)**: removed blend, aux positions, early
  recoveries, drawn start roles; stances/selectors/relations stay (extraction tools); Meta kept (acts under levels); a
  determinism fix (`4abd6692`, `-schedule-bind kind` only, identity-hash order in `resolveLevels`). Part 2: neither the
  node clock (expiry 1-3 per 10,000 runs) nor TxnId issue (a logical clock) causes the lost fast votes; rejects are
  mostly vote genes and the suspect feature's injections; under levels no TxnId pair is inverted against op order
  (positions half). TxnId skew built (off), screen null: kept off, PLAN backlog. `track-A-nopos`: plan only
  (`plans/tracks/A-nopos.md`; needs levels reproducers for recover-await-committed and privileged-multi-key's
  false-positive check; changes the Scenario Fingerprint once). My calls: keep skew off; accept the fast-vote gap (no
  detection deficit); nopos for the user. Fingerprints identical; tests pass (XML 01:27). **Queue 35** (overnight,
  ~5.5 h): reproducer search at defaults for recover-await-committed, propose-no-mark-unstable, privileged-multi-key
  (keys 1), not-accept-precommitted (keys 2), 8 x 600s directed then guided (`bench/A29-search-*`). X resumed:
  ExplainerSyncTest flake, regeneration churn. A at 46% context: next session fresh.

- **01:35, X upkeep merged (`f43df296`)**: ExplainerSyncTest's flake was the 2 s per-run CPU limit under load (one of
  the compared runs hit it); runs now end only by step limits (`-max-run-seconds 600`), the test fails on any limit
  hit; regeneration writes only the host copy unless `--tracked`. Sync test passes on the main tree; host copy
  regenerated, tree clean.

- **02:53, queue 35 directed half:** 0/8 on each of recover-await-committed (act 13.9/s), propose-no-mark-unstable
  (11.5/s), privileged-multi-key (218/s), not-accept-precommitted (keys 2; 0.3/s). Guided half running.

- **04:18, queue 35 done: 0/64** (directed and guided, 8 x 600s each, recover-await-committed, propose-no-mark-unstable,
  privileged-multi-key at keys 1, not-accept-precommitted at keys 2; ~21 CPU-h). The schedule director under the
  current defaults finds none of the four. recover-await-committed was detected under c2/c3 (A22, A26 trial 0,
  "invariant"); a defaults-3 pin is a non-legacy option for KnownDetections. A fresh: try that, and the
  privileged-multi-key false-positive replacement.

- **04:27, R23 merged**: recover-await-committed pinned at defaults 3 (A26-hard-c3 trial 0 replays, passes with
  faults off); two levels replacements of privileged-multi-key's false-positive check at keys 2 (the old one-replica
  ChosenValues shards report "chosen" within ~6 CPU-s; the current oracle passes). known-schedule `e4a9279f40bf810d`;
  Scenario, schedule identical; tests pass (XML 04:27). nopos prerequisites done; waiting for the user. Quiet: no
  queues, agents ended.

- **05:40, the user:** update the holdout fingerprints first; then remove what is fully defunct; then a fresh look at
  the codebase, vocabulary and concepts for simplification without loss of capability, after ensuring every feature is
  represented in at least one fingerprint. State: there is no held-out fingerprint; U's sealed UNSEEN reproducers and
  E's @heldout2 verification material were recorded under the positions-era mechanics (11-20 to 11-23) and not
  re-verified since the levels flips; held-out group scores not re-measured at the new defaults. Launched: **U and E
  fresh** (merge directed-burntest; re-verify replays; re-establish under the current defaults; a sealed replay script
  printing one line (count meeting expectation + outcome hash) for the coordinator to gate on; aggregates only), and
  **A**: feature coverage of the fingerprints (inventory; a 'features' line; a check for uncovered Options; defunct
  candidates). Then: removals (nopos etc.), then a fresh review (R or a new track).

- **09:34, R24 merged (track-A `e6fbff0b`)**: `FeatureCoverage`: 220 claims (every Schedule.Options field, unmirrored
  ScenarioOptions, enum/boolean values, Meta's 20 draws), each verified by a perturbation changing some run; new lines
  features `9e24dccecb6d47d8` (21 corpora) and features-positions `6f1f68dd6a84488e`; `FeatureCoverageTest`; two pinned
  conformance detections. Existing lines identical; all five tests pass (XML 09:33). Findings: under levels probes,
  late replies, scatter and local timeouts are drawn but not acted on (effects only under positions); defunct:
  `crashEndsCoordination` (no effect in any setting), `relationGraph=RANDOM` (unreachable); no effect found:
  `awaitSourceWeights`, `electorateExcessWeights`; uncovered: liveness outcome, individual mutation operators,
  extraction/minimisation tools.

- **09:50, U hit 48% context** (Gemini; first ~40 min) and the watchdog restarted it with its generic message, which
  would not carry the task (U's notes did not yet hold it). I stopped that session and started U fresh with the task
  restated, its merge (`3af7f979`) and uncommitted edits noted, and a context warning. Its predecessor had already
  written levels schedules into the sealed directory. Lesson: the watchdog's restart should pass the coordinator's
  last message for the track.

- **09:55, watchdog fix:** `fresh.sh`/`resume.sh` save the coordinator's message to `logs/<T>.lastmsg`; the
  watchdog's restart message now includes it. Watchdog restarted (the old process had the previous script loaded).

- **10:02, U done, merged (track-U `a7bb35bf`)**: all 5 legacy sealed reproducers replay with their recorded outcomes;
  for the 3 reachable UNSEEN faults, sealed reproducers under the current defaults (explicit levels schedules; each
  30/30 seeds, controls 0/30); bare genomes do not carry over (nor within -nearby 500); a 30s sense-check search at the
  defaults 0/6. Aggregates: recover-coord-vote-wait-rf, recover-await-unstable-dep, reaccept-keeps-max-conflicts
  reachable, per-run rate < 1e-7 under the default generator (positions 10M runs; levels 25-30k); the other 3 not
  reachable as harm (1 proved, 2 argued). **Gate:** `bash directedburn/heldout/unseen/fingerprint.sh [worktree]` ->
  `FINGERPRINT heldout-unseen matched=8/8 (current=4/4 legacy=4/4) combined=930e19eb1cd8643e current=f53cf6b2fea46480`
  (run from the main tree after the merge); `--current` for the non-positions subset after nopos.

- **10:05, E done (track-E fast-forwarded to `d8544e22`, no code)**: 16/16 @heldout2 faults replay with recorded outcomes
  (108/108 sealed trials); 15/16 have reproducers under the current defaults (16 defaults-4 reproducers incl. one with
  conformance), 1/16 only by Scenario; 22 non-positions reproducers cover all 16. Group-level: two of the three faults
  at 0/4 under positions now have defaults-4 reproducers; the hardest positions-era one 3/4 (MTTD 424s) -> 4/4 (85s).
  **Gate:** `bash directedburn/heldout2/fingerprint.sh` -> `FINGERPRINT heldout2 matched 36/36 (defaults4 16/16,
  scenario 6/6, legacy-positions 14/14) combined d9369eb121e804b3 ... current-combined 0ee429cb0a91b94f ...
  defaults4-combined 94f56ceb5dd920e7` (main tree, a32408d0); `--no-positions`: 22/22, combined 0ee429cb0a91b94f.
  **Held-out fingerprints updated.** Next: removals (A: nopos and the defunct list), gated on the five Fingerprint
  lines (Scenario's expected to change once), both held-out lines' non-positions parts, the tests.

- **10:26, A: nopos part 1** (track-A-nopos `478d7825`; not merged): positions model retired (`ScheduleDirector`
  3,273 -> 2,579 lines; `Delivery` LEVELS only; positions reproducers and absent `-schedule-delivery` rejected with one
  "retired" message rather than silently mapped); legacy KnownDetections entries, LEGACY_REVIEW_ROUND and the
  features-positions line gone. Gates: Scenario `3b97ed3b913d544d` (was `0eb4d766afcbc06c`: the two legacy entries, as
  predicted), schedule/known-schedule/features identical, five tests pass, heldout-unseen current 4/4
  `f53cf6b2fea46480`, heldout2 --no-positions 22/22 `0ee429cb0a91b94f`. **`crashEndsCoordination` is not defunct**
  (removing it changed 9 of 150 schedule-guided runs): perturbation over a few hundred runs is not proof; only the full
  Fingerprint is. Inert-under-levels genes (slot positions/shapes, probes, late replies, scatter, local timeouts, adhoc
  options) kept: removing them shifts the random stream and every genome, held-out included. **My call:** batch all
  stream-changing simplifications (these plus the review's) into ONE deliberate re-baselining, then U and E re-verify.
  Last positions-replaying commit: `1321c43e`. A fresh: stances/selectors/relations/windows, positions-text tools,
  remaining gates, R25.

- **10:51, R25 merged (`09fb487d`): positions model retired.** Gates on the main tree: Fingerprint Scenario
  `3b97ed3b913d544d`, schedule `d9e28cb711a0ebee`, known-schedule `e4a9279f40bf810d`, features `0eea5778dbb63be2`; five
  tests pass after cleanTest (XML 10:50); heldout-unseen --current 4/4 `f53cf6b2fea46480`; heldout2 --no-positions
  22/22 `0ee429cb0a91b94f`. A also trimmed U's Achievability (positions families gone). Explainer host copy
  regenerated. Next: the simplification review (R fresh).

- **10:55, the simplification review started: Track R fresh on `track-R2`** (from directed-burntest `7d3f752e`, R's notes
  carried over): concept map; ranked proposals, each stream-preserving or stream-changing (batched into one
  re-baselining with A's inert genes, then U/E re-verify); levels-native forms for the capability gaps; a vocabulary
  pass. Deliverable `plans/tracks/R-simplify.md`. Proposals only; A implements.

- **11:20, R's simplification review merged** (track-R2 `61defb63`, `plans/tracks/R-simplify.md`, tool OperatorEffect;
  Fingerprints identical). Findings: ~79% of schedule mutations give a child identical to its parent (17 operators,
  60% of operator weight, never change behaviour); 5 more inert genes (MAYBE_RECOVER, START_NODE, ADHOC_FLOW,
  FETCH_DRAW, PER_SHARD); local timeouts live (1.6/run); slow replies planned 86/run, enacted 0; the liveness tail not
  keyed (~50 positional draws/run); FeatureCoverage claims can hold via stream shifts. 14 overlaps (five enums for one
  level ladder, ~11 role lists, anchors in five tables, ...). Proposals P1 (levels-native genome, ~2x effective
  mutations) and P2 (keyed tail) stream-changing -> the re-baselining; P3-P11 mostly stream-preserving; P8 (retire
  legacy alternatives without reproducers) needs the user (2026-11-23 policy); vocabulary pass with aliases. Gaps: G3
  slow replies missing, G6 coordinator timeouts only at quiescence, G1 a lost reply while waiting, G5 another
  coordinator as first recipient; G2, G4 expressed. A resumed on P3, P7, P10, P9 (preserving); R on design notes
  for G1, G3, G5, G6. For the user: P8, the vocabulary list, the re-baselining's contents.

- **11:22, R's gap designs merged** (`plans/tracks/R-gaps.md`): G3 slow levels (NONE/ONE/FAST_EXCLUDED/ALL), G6
  timeouts 1-16 round events later (heal-delay ladder), G1 reply fate (pending/drop), G5 Y_COORD cut head; each off by
  default (null weights), keyed per round (no stream shift), restorable, glossary text and coverage claim, screen
  with pass marks fixed in advance. For A after the preserving proposals, in the order G3, G6, G1, G5.

- **11:46, R26 merged (track-A `a58a8968`)**: P3 (OperatorEffect INERT list of 17 operators + OperatorEffectTest;
  FeatureCoverage's read-by-the-engine check: of 107 Options claims 57 read at run time, 41 GENERATOR, 9 STREAM_ONLY),
  P9 preserving merges (faultAnchorWeights, otherAnchorWeights, fetchPhaseWeights), P7(a) (defaults in one place).
  Gates on the main tree: four Fingerprint lines identical, six tests pass (cleanTest; XML 11:45), held-out 4/4 and
  22/22 identical. Deferred to the re-baselining: P7(b), O2, O8; held for the vocabulary decision: P4-P6. A fresh:
  P10, then the gaps G3, G6, G1, G5 (R-gaps.md).

- **13:00, R27 merged (`3fcea639`, track-A `4f99eae8`)**: P10 (earlyOf unreachable, removed with the positions
  residue; explicit-only text keys retired; Tail/Starts/Failures collaborators, ScheduleDirector 2,319 -> 1,009 lines;
  `redraw`'s position logic kept for the re-baselining), **G3 slow levels** (FAST_EXCLUDED enacted 0.75/run; fast path
  abandoned with a slow vote pending 0.45/run; medium +16%, fast -17%) and **G5 Y_COORD cut head** (in the cut 10-16
  per run), both off by default, marks pass; the Q6 per-CPU-hour guard fails by ~+16% in both, which A attributes to
  the first arm's cold JVM (arm order reversed: runs/s follows position, not the mechanism). Gates on the main tree:
  Scenario, schedule, known-schedule identical; features `0fa7c8c108cccff8` (new items only; without them
  `0eea5778dbb63be2`); six tests pass (XML 12:58); held-out 4/4, 22/22. Queue 36: control smokes for G3 and G5 on.
  A resumed: screen warm-up fix, then G6, G1; one stacked detection run (off vs all accepted gaps) after.

- **13:55, R28 merged (`a1b4d5e9`, track-A `13cbd861`)**: screen warm-up (`-warmup`; the Q6 guard failures were the cold
  first arm: re-read G3 +0.4/+1.2%, G5 +0.9/+2.2%, pass); **G6** coordinator timeouts built, off, **fails one mark**
  (tail AWAITING_REPLY -9% vs -25%: most tail timeouts come from crashed flows, superseded remainders, isolation);
  **G1** reply fates built, off, passes (10.4 drops/run, 21.9% while waiting; C-rr +2%). Accepted gaps: G3, G5, G1.
  Gates on the main tree: features `616aba9b3b4f2d08` (new items only), others identical, six tests pass, held-out 4/4,
  22/22. **Queue 37** (after 36): smokes for G1 and the stack (G3+G5+G1), then the stacked detection run off vs on at
  seed 81: hard 9 x 8 x 600s, @unseen 4 x 600s, @heldout2 2 x 600s (group scores) (~43 CPU-h). R resumed on G6's scope.

- **14:05, R on G6** (`R-gaps.md` section 6, merged): the failed mark was R's (most G6 timeouts are added, not moved:
  the tail stops when the work completes); widen G6 to isolation losses (switch `timeoutLost`), restated marks fixed in
  advance (M1: in-scope tail-decided timeouts down >= 30%). G6 as built stays not accepted. A fresh on it, one core.

- **14:10, two slips, fixed:** (1) I ran a merge and a notes commit in the main tree in parallel; the merge failed on
  the ref lock and was completed by hand (`ca01b11e`; content checked against track-R2). Never run two git writes in
  the main tree at once. (2) R's G6 section 6 never reached the repository (its commits changed 3 + 3 lines); A was
  launched on it and stopped; R resumed to write it.

- **14:10, queue 36:** control smokes for G3 and G5 on, keys 1 and 2, both modes: 0 bad. Queue 37 starting.

- **14:56, queue 37 gate:** smokes clean for G1 and the stack (keys 1 and 2, both modes); the stacked detection run
  (off vs G3+G5+G1, seed 81) started.

- **15:10, A: G6 widened screened** (`bench/A-gaps/g6w-*`): as built passes M1 on its own sources (-37.5%), M2 (8.2/run,
  77% short), M4 (0.435), M5; widened passes M1 narrowly (-30%) but **fails M3** (isolated-replica timeouts by levels
  0.000/run): structural, isolation losses come after the last round event, so a due in round events never arrives.
  **G6 as built accepted**; widened to be removed (A resumed), counts by source kept. **Queue 38** (after 37): the stack
  + G6 as built as a third arm at a1b4d5e9, seed 81 (smokes first).

- **15:20, R30 merged (track-A `9b1a4bd6`)**: widened G6 reverted, timeout-source counts kept; Fingerprints identical
  (features `616aba9b3b4f2d08`). Accepted gap mechanisms, all off: G3, G5, G1, G6 as built. A stopped until the
  detection results (queues 37, 38) and the user's decisions (P8, vocabulary, re-baselining).

- **18:49, queue 37 off arm (current defaults, a1b4d5e9, seed 81):** hard 27/72; **@unseen 1/24 trials (group score
  only; the first UNSEEN detection by a default generator in any run since the stage-2 baselines)**; @heldout2 30/32.
  The on arm (G3+G5+G1) runs now.

- **22:42, queue 37 done (a1b4d5e9, seed 81): the stack G3+G5+G1 is detection-neutral.** Hard 27/72 -> 28/72, mean
  P@600s 0.38 -> 0.39 (medium-path-quorum 2/8 -> 4/8, 2.3x p 0.43; fast-quorum-medium-path 0 -> 1/8; discard 0.57x p
  0.30; privileged-skip-earlier-wait 6 -> 5/8; recover-accept-skip-wait 2 -> 1/8; none significant). @unseen 1/24 ->
  2/24 trials (P@600s 0.04 -> 0.08; 1/6 configs in both; group only). @heldout2 30/32 -> 28/32 (0.91 -> 0.87). With the
  screens' mechanism-level passes, a candidate for adoption as per-run (metarandomised) shares within the single
  re-baselining; the user to decide. Queue 38 (stack + G6) running.

- **02:48, queue 38 done (stack + G6 as built, a1b4d5e9, seed 81):** hard 28/72 (mean P@600s 0.40 vs off 0.38),
  @unseen 2/24 (0.08 vs 0.04), @heldout2 28/32 (0.87 vs 0.91): the same totals as the stack without G6, though 53/72
  hard rows differ in runs or outcome (paired genomes: G6 changes runs, not which genomes detect at this power).
  Per config vs off: medium-path-quorum 2.3x, fast-quorum-medium-path 0 -> 1/8, discard 0.57x; none significant.
  Verdict: the four gap mechanisms are detection-neutral together; adoption (as per-run shares, in the re-baselining)
  is for the user. Quiet: no queues, all agents ended.

- **(next morning) the user agrees: P8, the vocabulary pass, the single re-baselining.** Asked for more on adopting
  the gap mechanisms as per-run shares. A fresh: P8, P4-P6 + vocabulary renames (aliases), then prepare the
  re-baselining (applied last, after the user's answer on the gap mechanisms).

- **09:13, R31 merged (`19e3b794`, track-A `4f93f734`)**: P8 retired (checked against KnownDetections and 1,672 levels
  reproducer lines in bench/; the unkeyed tail kept for stored texts after the held-out gate fell to 1/4 without it:
  three UNSEEN reproducers are texts without a tailKeyed line; A logged only its own parse checks to find this, read
  nothing sealed); P4 one level ladder, P5 one role vocabulary (weights by name), P6 preserving part, the vocabulary
  pass's preserving part (count-string renames moved to the re-baselining, since count strings feed the features).
  Gates on the main tree: Scenario, schedule, known-schedule identical; features `06e430588738919a` (P8's seven items
  gone); six tests pass (XML 09:11-09:12); held-out 4/4, 22/22. Re-baselining planned in A's notes (P2, O2/O8, P1,
  P7(b), the gap slot, inert leftovers, the count-string renames; gates). Queue 39: control smoke at 19e3b794.
  Explainer host copy regenerated. A at 42%: next session fresh.

- **09:31, queue 39:** control smoke at 19e3b794 (defaults, keys 1 and 2, both modes, liveness): 0 bad. Quiet; the
  re-baselining waits for the user's answer on the gap mechanisms' form.

- **09:40, the user:** the gap mechanisms as metarandomised per-run shares (some runs with all on: 1/16 at 0.5 each);
  push the refactor through and retire old vocabulary/tokens (no aliases). A fresh: apply the re-baselining (P2, O2/O8,
  P1, P7(b) generation 5, gap shares 0.5 each, inert leftovers, renames; old tokens retired; generation 4 retired,
  generation 3 only if the pinned entry cannot be re-found). Then: controls/quick/hard against queue 37's off arm; U
  and E re-establish held-out material at A's final commit; then merge.

- **12:25, A: the re-baselining applied (R32, track-A `5245d2da`; not merged).** Steps: P2 keyed tail, O2/O8, P1
  levels-native genome, P7(b) generation 5 only, gap shares (each on in 47-52% of runs; all four 6.8%, none 7.3%),
  inert leftovers (INERT/STREAM_ONLY now empty), renames with no aliases, KnownDetections re-recorded, explainer. New
  baselines: Scenario `3b97ed3b913d544d` (unchanged), schedule `083921c2eb400c45` actions `510b18a054652bab`,
  known-schedule `636bb5476cbf1e21`, features `7b68cbd3ed4ccf17`; seven tests pass; BurnTest unchanged. Held-out gates
  fail by design. KnownDetections now 8 entries: no generation-5 reproducer yet for committed-no-wait,
  fast-quorum-medium-path, recover-accept-skip-wait, recover-await-committed (generation 3 could not be kept: P1
  removed the genes its genome was drawn from), discard-preaccept-deps at keys 2; the privileged-multi-key
  false-positive checks dropped (not re-found). Two bugs fixed (a shared random input between per-shard and G3 draws;
  FaultBench initialisation order in ExplainerSyncTest). catchUpHeadWeights possibly defunct. **Queue 40**: controls,
  quick, hard/@unseen/@heldout2 at seed 81 vs queue 37's off arm (-jobs 3). **U and E fresh**: re-establish held-out
  material at 5245d2da (one core each); merge after their gates are restored.

- **12:44, U done (track-U `d3f3634c`, on 5245d2da)**: the 3 reachable UNSEEN faults have generation-5 explicit
  reproducers (30/30 seeds, controls 0/30), the Scenario one replays unchanged; old material sealed as pre-rebaseline
  and legacy. Gate at 5245d2da: `heldout-unseen matched=4/4 (current=4/4) combined=f53cf6b2fea46480` (an outcome
  hash, hence the same value). Aggregates: recover-coord-vote-wait-rf ~5e-7 to 1.3e-6 per run under levels (the
  queue-37/38 detections); the other two reachable < 1.6e-7; three not reachable as harm.

- **13:22, E done (track-E fast-forwarded to 5245d2da; no code)**: 15/16 @heldout2 faults have generation-5 reproducers
  (16 entries, one with conformance), the Scenario six replay unchanged, 22/22 cover all 16. New gate at 5245d2da:
  `heldout2 matched 22/22 (defaults5 16/16, scenario 6/6) combined 76f4fe8d50a3b2b8 ... defaults5-combined
  49b0ada2baca0ab6`; `--defaults4` reproduces the old line at older commits. **Queue 40:** controls clean (keys 1, 2);
  quick: stable-fast, privileged-commit-fail-stable, rejected 4/4, **instability 1/4** (7.8/h vs A28 55/h, p 0.06):
  queue 41 checks it with power (24 x 120s, seed 53, vs 22/24 and 21/24 at the old defaults). Hard arms running.

- **13:41, queue 41:** instability under generation 5, 24 x 120s, seed 53: **18/24** (MTTD 88s); vs the generation-4
  defaults with dead crashes (A23-inst-w3d 21/24) 0.67x, p 0.26; vs W3 22/24 0.59x, p 0.11; equal to B2+A2 (18/24).
  Passes the 9/12-equivalent bar; not a significant dip; a watch item. The quick 1/4 was mostly noise.

- **18:26, queue 40 done; the re-baselining merged** (`6344e19f` + track-U `bee3960b`). Generation 5 vs queue 37's off
  arm (generation 4), seed 81: hard 27/72 = 27/72 (P@600s 0.38 -> 0.36; recover-accept-skip-wait 2 -> 4/8,
  privileged-skip-earlier-wait 6 -> 4/8, recover-await-committed 1 -> 0/8, privileged-coord-wp 7 -> 8/8; none
  significant); @unseen 0.04 -> 0.07 (2/24); @heldout2 0.91 -> 0.93. Gates on the main tree: Fingerprints as R32; six
  tests pass (XML 18:27); BurnTest 956/0/41/2/1; held-out unseen 4/4 `f53cf6b2fea46480`, heldout2 22/22
  `76f4fe8d50a3b2b8`. PLAN section 2 and 4 updated; explainer copy regenerated. Open: reproducers for the five
  missing KnownDetections entries and the privileged-multi-key guard (from A34's detecting trials), catchUpHeadWeights
  possibly defunct, instability on the watch list.

- **18:50, R33 merged (`6d545514`, track-A `1b3fb09e`; test-side only)**: KnownDetections filled under generation 5
  (`bench/A-known5`): committed-no-wait and recover-accept-skip-wait from A34-hard's detecting trials,
  discard-preaccept-deps at keys 2 from a directed search (2/2), RD3_WAITS's conformance entry back; the
  privileged-multi-key false-positive guard re-created (two passed entries; found 4/4 in 1-13 s with
  `bench/A-pmk/buggy-shards.diff`, which contradicts the re-baselining's 0-in-270s pmk searches: A suspects the diff was
  not in effect then); catchUpHeadWeights is not defunct (null or reversed changes the full Fingerprint), now claimed on
  `anchors-unrelated`. Still without reproducers: fast-quorum-medium-path, recover-await-committed. Gates on the main
  tree: Scenario `3b97ed3b913d544d`, schedule `083921c2eb400c45` identical; **known-schedule `5706739149fe51e8` (13
  entries), features `f1b08d76c3d7694d`**; seven tests pass (cleanTest; XML 18:47-18:48); BurnTest 956/0/41/2/1;
  held-out 4/4 `f53cf6b2fea46480`, 22/22 `76f4fe8d50a3b2b8`. **Queue 42**: reproducer search for the two missing
  faults, 12 x 600s each at seed 97, at 6d545514 (`bench/F42-repro`, -jobs 4, ~4 CPU-h).

- **20:02, queue 42 done (6d545514, seed 97, 12 x 600s each):** fast-quorum-medium-path 1/12 (trial 8, agreement,
  516s; genome `-203043195450083169`), recover-await-committed 0/12 (now 0/20 at generation 5, with A34-hard). A
  resumed to record the fast-quorum-medium-path entry (R34).

- **20:07, R34 merged (`6a530f95`, track-A `40389ae5`)**: the fast-quorum-medium-path entry (F42-repro trial 8, replays
  under the defaults, passes without its fault). Gates on the main tree: Scenario, schedule, features identical;
  **known-schedule `89c18d243ec7d15d` over 16**; seven tests pass; BurnTest 956/0/41/2/1; held-out 4/4, 22/22.
  recover-await-committed is the only fault without a generation-5 reproducer (0/20). Quiet: no queues, all agents
  ended; next direction with the user.

- **20:20, the user:** (1) an agent to find out *why* recover-await-committed is hard to reproduce: U resumed (TUNED
  only, analyses and tools, general recommendations for A; facts: generation 4 3/24, generation 5 0/20 at 600s); (2)
  the history cleanup and rebase onto the fixes branch now, then the clock advance and metarandomisation. History
  saved: **branch `directed-burntest-history-20261127` at `2080814f`**.
- **Rebase, first pass (worktree `directedburn/worktrees/rebase`, branch `directed-burntest-rebased`, WIP `9eb8cf33`):**
  the directed work squashed as one diff over its old base `e7b0ec92c` and cherry-picked onto `local/fixes-121126`
  `e85a201a` (the only copy in the container; the host remote is unreachable). Seven main-code conflicts resolved
  (Invalidate, SafeCommandStore, BeginRecovery, Propagate, LatestDeps, TopologyCollector, ProtocolModifiers); the
  privileged multi-key fault hook moved to `Node` with the fixes branch's single-key restriction;
  `latest-deps-drops-coord-deps` retired (the fixes branch's revert makes it the normal behaviour). Builds. **Blocked:
  `e85a201a` itself fails plain `BurnTest -s 1`** (NPE in `PendingEpochs.ifExists` on an empty set, from its
  "editing/review" commit), so every directed test fails too. Asked the user for the current fixes branch.

- **01:14, U done (track-U `d41b26cf`, merged `e1454ef8`; gates identical, seven tests pass)**: why recover-await-committed
  is rare (`U-achievability.md` R6, `RecoverAwaitDiagnosis`). A 7-step harm route; generation-5 funnel over 20k runs
  (seed 81): pair 0.50, slow Accept 0.35, REC(T_L) awaits T_E 1.6e-2 (21x narrowing), fault activated 1.1e-2, P0's
  Commit unstabilised and narrow 4.1e-3, a later REC(T_E) misses C0 8.0e-4 (5x: 87% of such recoveries are placed into
  C0 by the X_COORD/BOTH placement and cut-head weights), **its Accept quorum avoiding T_L's witnesses 0/16 (est.
  2e-7..1e-6 per run): T_L's PreAccept has widened beyond r - q_s by waiter release, catch-up or composition in 16/16**.
  The gen-3 and gen-4 genomes, reconstructed, still detect on the generation-5 engine (131/200 and 65/200 tail
  seeds), so it is the generator's distribution, not a capability loss. **Gen-4 3/24 was one genome in three paired
  arms** (seed 81): 1/16 independent trials vs 0/20, p 0.44: not significant. Recommendations: (1) A: a KnownDetections
  entry from the reconstructed schedule (after the rebase); (2) a recovery placement profile avoiding the original
  coordinator; (3) drop/hold the undelivered PreAccept remainder of a crashed coordinator more often (DROP 0.15);
  (4) B/C: a conformance rule on RecoverAwait accepting at DepsCommitted (detects at F3, ~50,000x). (2)-(4) to the user.

- **(11-29) the user:** abandon the rebase until the fixes patchset is reviewed; clean history on the current base;
  then features: (3) per-message delivery chance, then meta-randomising each feature's chance; (2) recovery placement
  rarely at the original coordinator; (4) the RecoverAwait conformance rule, plus a "hard" mode without fault-motivated
  oracle assistance. **Done: history cleaned** (`c7937221`, tree identical; old history on
  `directed-burntest-history-20261127`); track branches reset (PLAN section 2). A fresh on (3), (2); BC fresh on (4).

- **09:55, the user refines (1):** per round's delivery, a sequence of cuts/fates chosen qualitatively, each occurring
  at an approximately uniform point across the remaining slots (after the previous), rather than a uniform
  per-message chance (more control over fates). A stopped and resumed with it (its edits kept).

- **10:22, BC increment 6 (track-BC `9cccc36f`, notes `a589e1f1`; not merged)**: RA1_AWAIT_SUPERSEDED (general) and
  RA2_AWAIT_STABLE (fault-motivated) on RecoverAwait replies, from R l.111-131, protecting `inv:stbl-ms-t` case (c);
  RA2 fires ~1.1e-2 per run on recover-await-committed (U's reconstructed genomes caught at decisions 30-57). Hard mode
  `-hard-oracles true` with provenance tags (fault-motivated: RR8, RA2, ReplicaAgreement's REJECTED check,
  MaxConflictOracle; B-rules Decision 16); `KnownDetections.HARD`: rejected-no-medium-path then passes. A keys-2 RA2
  false positive found in smoke controls and fixed (partial recovery's HasDecidedExecuteAt wait). Fingerprints
  identical, tests pass, BurnTest unchanged. **Held-out sighting:** a grep showed BC the description of an UNSEEN
  config (recover-await-unstable-dep) and RecoverAwait's fault lines; BC kept RA1/RA2 to RD3's existing deps test;
  discount @unseen for that fault at this commit (to the user). **Queue 43** (-jobs 3): Requests 12 (false positives,
  gate) and 13 (value: new/base/hard/prev arms, @tuned+@heldout2, 4 x 120s, seed 33). BC resumed on C-stbl-c (small).

- **10:25, A R35 (track-A `401f3925`, merged `070fb7f7`; options off; features `cacf02353e4d7f61`, other lines
  identical; seven tests pass on the main tree)**: today's late delivery written up (one fate per late part, 0.7/0.15/
  0.15, released in blocks by later rounds' catch-up/composition/superseded/liveness rules); `late=SEQUENCE` (0-2
  further cuts to rising levels then the rest with the round's fate, each segment at a slot uniform over the events left,
  horizon 10 events per planned flow) and `placeCoord=LOW`. Screen (`bench/A-late`, 1,500 control runs per arm, keys 1
  and 2): placement passes (recoveries at X's coordinator 21% -> 1.2%); SEQUENCE with rest fates 0.45/0.3/0.25 keeps
  narrow PreAccepts narrow after 4 events 92% vs ~60% (8 events 85% vs ~33%), Q6 -7%, both orders +12 points, but fails
  runs/s (-20%), tail releases (+7.5 points) and the 60% own-slot mark (55%). **Queue 44** (SP arm: sequence +
  placement + 0.45/0.3/0.25, -jobs 2) and **queue 45** (P arm: placement, -jobs 3, after queue 43): controls, quick, hard
  seed 81 vs A34-hard, @unseen, @heldout2 (~30 CPU-h each). The user to decide both defaults after.

- **11:41, BC (track-BC `06159f72`, notes `e086f469`; not merged)**: Track C's C-stbl-c counters (inv:stbl-ms-t case
  (c)): on short controls about half of t0 proposals after a wait rest on the dep clause, and the RA2-guarded boundary
  (a commit below the highest ballot) is reached a few hundred times per 4 CPU-min; so recover-await-committed's rarity
  is in the later steps of U's route. Open question 3 sharpened (the divergence stands), question 8 drafts for the
  authors. **Second held-out sighting:** reading CommandsForKey's recovery code with fault lines filtered, BC saw the
  effect lines of two unnamed fault switches and stopped (to the user). Waiting for queue 43.

- **11:58, queue 44 (SP):** controls clean at keys 1 and 2; quick 14/16 (instability 2/4 vs A34 1/4, others 4/4).

- **12:58, queue 43 gate:** Request 12's schedule lines clean (@control 2 x 600s, keys 1 and 2, conformance with
  RA1/RA2). Request 13 running.

- **16:32, queue 43 Request 13 (BC increment 6; @tuned + @heldout2, 4 x 120s, seed 33, detections of 64 each):**
  TUNED base (no conformance) 19, prev (oracle before RA1/RA2) 26, **new 30**, hard 19; HELDOUT2 47 / 54 / 53 / 54.
  Per TUNED config: **recover-await-committed 0 -> 4/4 with RA2** (new only); recover-accept-skip-wait 0 -> 4/4 with any
  conformance (RD3, general, so also hard); privileged-skip-earlier-wait 1 -> 4/4 with RR8 (hard 1); rejected-no-medium-
  path 4/4 except hard 0 (ReplicaAgreement's REJECTED check is its only detector); privileged-coord-wp 1/4 except new
  0 (noise). **Hard mode loses nothing out of sample** (HELDOUT2 54 = prev 54): the fault-motivated features help only
  their own faults. Request 12's Scenario lines running.

- **18:03, queue 44 SP hard (seed 81, vs A34-hard):** 24/72 vs 27/72; privileged-coord-wp 8 -> 5, medium-path-quorum
  2 -> 0, privileged-skip-earlier-wait 4 -> 6, committed-no-wait 1 -> 2, discard 8 -> 7, recover-await-committed 0 -> 0;
  runs per CPU-s 621 vs 913 (-32%, more than the screen's -20%). Neutral to slightly worse so far; @unseen, @heldout2 next.

- **19:06, queue 43 done; BC increment 6 merged (`def53b55`)**: Request 12's Scenario lines: no conformance
  detections; 6 over-budget trials, all in control-epochs / privileged-epochs-fixed (as in BC-fp5/fp6: the Scenario
  director's epochs configs, pre-existing). Gates on the main tree: four Fingerprint lines identical, seven tests pass,
  held-out 4/4 `f53cf6b2fea46480`, 22/22 `76f4fe8d50a3b2b8`. BC resumed with the results.

- **19:37, BC (track-BC `47c584b2`; notes + observations `6896cb54`, off unless -conformance)**: Request 13 written up
  (TUNED mean P@120s base 0.30, prev 0.41, new 0.47, hard 0.30; HELDOUT2 hard = prev, so the out-of-sample gain is all
  from the general rules); the privileged-coord-wp / instability differences are a CPU-budget artefact (same detecting
  run numbers in all arms: **compare near-budget arms by runs**). Question 3's observations
  (wp-unreported-...); **Request 14** queued as **queue 46** (after queue 44: gates, then @control 1 x 300s per director).
  Third sighting (minor): BC printed a summary with HELDOUT2 per-config lines; used the group score only.

- **(11-29 21:13) queue 44 done (SP: late=SEQUENCE + placeCoord=LOW + rest fates 0.45/0.3/0.25, at 401f3925, seed 81)**:
  controls clean; quick 14/16; hard 24/72 (A34 27); @unseen 1/24 (A34 2); @heldout2 30/32 (A34 30); runs per CPU-s
  -32% on hard. Detection-neutral to slightly worse at a third less throughput.
- **(11-29 19:37) BC (track-BC `47c584b2`):** Requests 12/13 written up (TUNED mean P@120s base 0.30, prev 0.41, new
  0.47, hard 0.30; the 2 non-conformance differences are budget artefacts: same detecting run numbers, CPU budget
  under load; compare near-budget arms by runs); question 3's observations built (`6896cb54`, conformance-only);
  **third sighting**: ParallelBench's summary.txt prints HELDOUT2 per-config lines (BC used only the group score).
  Request 14 (~80 CPU-min) runs as **queue 46** (11-30 08:45), alongside queue 45 (P hard 53/72).

- **08:45, Request 14 (queue 46):** I had already run it on 11-29 at 21:16-22:08 (the notice came during an interrupted
  turn); a duplicate I started this morning was stopped after its gates and `bench/BC-wp3` restored. Gates at
  `6896cb54`: four Fingerprint lines identical, seven tests pass. @control 1 x 300s, conformance: no detections;
  wp-not-reported-after-later-vote 3,067 (schedule) / 516 (Scenario), wp-unreported-coordinator-outside-q-t0-proposed
  51 / 16, **wp-unreported-then-fast-commit-without-dep 0 / 0**. Merged track-BC (`47c584b2`). Lesson: check the
  delivered inbox after an interruption before starting a queue.

- **08:55, BC merged (`36e02bd1`)**: ParallelBench prints UNSEEN/HELDOUT2 as group scores only (summary.txt,
  -summarise/-compare, progress lines) unless `-heldout-details true`; `ParallelBenchHeldOutTest` added to the
  after-change tests (PLAN section 4; my gates script). Not covered: FaultBench's own output, worker logs, trials.tsv.
  Gates identical, eight tests pass. Request 14 written up (question 3 open, low priority). BC at a checkpoint.

- **09:37, queue 45 P hard (placeCoord=LOW, seed 81):** 29/72 vs gen 5 27/72 (medium-path-quorum 2 -> 3,
  privileged-skip-earlier-wait 4 -> 6, committed-no-wait 1 -> 0; others equal), runs per CPU-s 888 vs 913 (-3%); quick
  14/16; controls clean. SP for comparison 24/72 at 621 runs/s; SP also lowers activations per run (e.g.
  FAST_QUORUM_MEDIUM_PATH 0.38 vs 0.48 per run on fast-quorum-medium-path). @unseen, @heldout2 next.

- **11:21, queue 45 done (P, placeCoord=LOW):** controls clean; quick 14/16; hard 29/72 (gen 5 27); @unseen 3/24 (2);
  @heldout2 30/32 (30). Summary R35 vs generation 5 (A34, seed 81): P 29 / 3 / 30 at -3% throughput; SP 24 / 1 / 30 at
  -32%. None significant. To the user: placement LOW as the default; the sequence not as is (cost, and fewer
  activations per run), but as a metarandomised per-run share once its cost is cut.

- **(11-30) the user on R35:** LOW will be the default; some version of the sequence must be adopted; first find what
  slows it, whether it explores qualitatively different participation (coordinators in quorums, overlaps), and review
  the cut distribution (most mass on predicted-interesting cuts: suspected quorum overlaps, above all quorums with
  neither original coordinator). No re-baselining (new genomes) until these are settled; A35-P is the reference arm.
  A fresh on (1) profile, (2) participation measures, (3) cut distribution, (4) a revised arm. U fresh on the funnel for
  BC's question 3 (the 67 instances: T's cuts/fates, crash, recovery, how far T got) and a panel of rare-situation
  rates on controls as a yardstick for generator arms and meta-randomisation.

- **13:50, A R36 (track-A `c43e2174`; not merged: ExplainerSyncTest 3 and FeatureCoverageTest 2 fail on the main tree,
  the new options lack glossary entries and coverage claims; my merge was reset)**: (1) SEQUENCE's cost: 2.06x messages
  in flight per decision, 3.9x held pending, scanned several times per decision; fixes (`db9f426b`) cut the gap from 19%
  to 13% (SEQUENCE 44.0 -> 49.7 runs/s, ROUND 55.8 -> 57.1). Fewer activations: coordinators stall more (+25-30%, fast
  decisions -31%), partly crashes after PreAccept, rest unexplained. (2) QuorumParticipation: recovery quorums with
  neither original coordinator ~10% in gen 5, LOW and SP alike; SEQUENCE changes timing (straddling X's decision
  +19-25%) not participation. (3) Cut options (neitherHeadChances, seqHeadRank, neitherQuorum, restSupersededDrop; off):
  neither-coordinator quorums only 1.2-1.5x (mark 1.5x), with minimal overlap 1.05-1.10x (mark 1.3x): fail; the cut
  holds the head but the quorum heard barely moves. (4) S3N2 (seq2 fates + superseded drop 0.6 + cut options + LOW):
  Q6 restored (+1/+8%), runs/s -10%, but stalls +35%. **Queue 47:** S3N2 vs A35-P (R35's protocol, -jobs 2). A resumed:
  fix the gates, then where neither-coordinator quorums are lost, and stalls by reason.

- **13:54, queue 47 restarted:** its first start failed to build (concurrent Gradle in the main tree) and the gate
  counted missing trials.tsv as clean, so it "finished" in seconds with 0/0. Fixed in run-queue47.sh: a failed build
  aborts, and a missing trials.tsv counts as bad. Lesson: never start a queue's build while another Gradle runs.

- **14:21, R37 merged (`80061124`, track-A `cabfcd1c`)**: the gate fixes (glossary, four coverage items; features
  `c9f7c569d56c70c1`, other lines identical; eight tests pass; held-out 4/4, 22/22). Findings: (1) recovery quorums
  without any coordinator (X's or a key-sharing transaction's), per quorum under P: the recoverer is itself a
  coordinator 70%, the shard has too few non-coordinator replicas 20%, a coordinator in the cut 6%, a reply from
  outside the cut 1%, neither 2%; where the NEITHER head is drawn it works (81%). Levers: who recovers (planned
  placements 5.6/run, NEITHER 0.04; **unplanned progress-log recoveries 13/run at protocol-chosen nodes**) and topology.
  (2) The extra coordinator stalls under SEQUENCE are the dead-crash rule firing in the window after a coordinator
  heard its quorum but before it sent Accept (local work): 0.42 -> 0.64 per run. A resumed: dead-crash timing option,
  a non-coordinator recoverer placement, and the progress-log recoveries' placement.

- **14:58, R38 merged (`52173889`, track-A `75dc3e39`; features `927feb1e4f9c0c1b`, other lines identical; eight tests
  pass)**: options deadCrashAt, placeAwayFromCoords, homeCoordChance (off). (1) Dead-crash timing QUIESCENT changes
  nothing in the stall window and worsens stalls: R37's diagnosis refuted; SEQUENCE's extra coordinations ending with no
  next round still unexplained. (2) Recoverer away from every key-sharing coordinator + NEITHER head: neither-coordinator
  recovery quorums 10.8 -> 14.7% (keys 1) / 11.1 -> 16.5% (keys 2), 1.36x / 1.49x vs the 1.5x mark: now limited by
  topology (shards where 3+ of 5 replicas coordinate a key-sharing transaction: 2.85 -> 6.08 per run). Fewer coordinators
  among replicas (coordinatorRoleWeights=0.3/0.4/0.3) gives 7.5x such quorums but changes the scenario and costs 7 points
  of both-orders voters: for the user. (3) homeCoordChance=0.25: Home runs at a coordinator 73% -> 45%. **Queue 48**: S4b
  (S3N2 + placeAway + homeCoord 0.25) vs A35-P and A36-S3N2, -jobs 2 (first build failed: "Too many open files in
  system", transient; rebuilt).

- **15:30, U's task reassigned to BC:** five U sessions on Gemini (11-30 13:48-15:25) ended on network errors
  (UND_ERR_SOCKET) before committing anything (one at ~414k tokens, the rest small), while Anthropic sessions ran
  normally. The Q3 funnel and the rare-situation panel are controls-only work, so BC (fresh) does them. A fresh on
  SEQUENCE's extra coordinations with no next round, by outcome.

- **16:25, queue 48:** S4b controls clean at keys 1 and 2; quick and hard next.

- **16:54, R39 merged (`11d2cdfb`, track-A `e764ecd9`; features `420248c767cc26ac`, other lines identical; eight tests
  pass; BurnTest unchanged)**: SEQUENCE's extra coordinations without a next round are all preemptions (+0.41-0.43 per
  run): a recovery's request overtakes X's held PreAccept (replicas promising the recovery first 2.2 -> 4.5-4.9 per
  run), which ROUND's composition and catch-up prevent. Option `seqOlderFirst` (a later round of the same transaction
  opening its event first delivers the earlier round's held DELIVER requests to its cut, at a keyed chance). Screen
  S4bO (S4b + 0.75) vs P: no next round 0.97-1.02x (pass), overtaken 1.24-1.30x (pass), narrow PreAccepts kept
  1.43-1.53x (pass), fast decisions 0.83-0.85x (fails narrowly), runs/s -10/-4% back to back, NEITHER quorums
  1.28-1.32x. **Queue 49**: S4bO, R35's protocol, -jobs 2; it starts when queue 47 (S3N2) reaches @unseen and ends
  queue 47 there (hard only for S3N2).

- **18:23, BC merged (`762d186d`, track-BC `5221191c`; gates identical, eight tests pass, held-out 4/4, 22/22)**:
  `RarePanel` (matched-seed rare-situation rates on controls per -schedule-params arm, per run and per CPU-hour with
  intervals). Open question 3: harm unreachable (structural: T's fast quorum would need pre-X votes inside the recovery
  quorum, which RR6 checks; outside it too few electors; 102/102 instances; 306 replays forcing T onward: 21 fast
  commits, always with X in deps); fates explain only why T rarely continues (coordinator crashed 72/102). Proposed:
  close as a divergence argued safe. Panel (844k runs per arm; g5 | P | S3N2 | S4b, per run): Q3 situation 2.0e-5 |
  2.1e-5 | 4.0e-5 | 3.9e-5; neither-coordinator recovery quorum 4.1e-2 | 4.9e-2 | 9.5e-2 | 1.02e-1; C-stbl-c-bc ~2.7e-3
  all; U's F7 1.10e-3 | 1.35e-3 | 1.63e-3 | 1.64e-3; F8 runs 1 | 1 | 5 | 6 (p ~0.06). **Fourth sighting:** FaultBench's
  group lines showed BC three UNSEEN config names (no descriptions).

- **19:30, the user:** (1) why keep and scan a list of held messages if their fates and slots are predetermined? (2)
  bounded retry with backoff for agent sessions: **done in agents/run-agent.sh** (a non-zero exit whose log ends with a
  transient provider/network error resumes the same session with "continue", up to 4 times, waiting 1/2/4/8 min;
  logged to agents/logs/retries.log; written as a new inode so the running wrapper was unaffected). (3) the tail's many
  recoveries (13 per run vs 5.6 planned, even under ROUND+LOW) suggest something is wrong, possibly SEQUENCE's held
  slots confusing stall detection: **R fresh on a targeted review** of stall detection and the liveness tail (both
  models), why the tail recovers so often, and the held-message data structure, before more experiments. Correction
  to my earlier report: progress-log Home runs are tail-only by default (progressLogChance 0); homeCoordChance only
  changes which node's entry the tail picks.

- **19:30, R40 merged (`fdfec6ab`, track-A `a904c7ef`; measurement only, gates identical)**: the fast-decision gap
  (S4bO 0.82-0.85x P) is the protocol's response: after a slow quorum, one slow vote from a cut member abandons the fast
  path while electors' requests are still held (2+ held in 575 vs 248 cases); fates explain 25-40%. Levers: P's fates
  (cost Q6) or an early FAST-level PreAccept segment (Meta's skewed slot law, unbuilt). RarePanel, per run, P | S4b |
  S4bO: neither-coordinator recovery quorum 4.9e-2 | 1.02e-1 | 1.03e-1; with minimal overlap 9.9e-3 | 2.19e-2 |
  2.28e-2; RA F7 1.35e-3 | 1.64e-3 | 1.76e-3; F8 runs 1 | 6 | 8. A idle until R's review.

- **19:48, R's tail review (`plans/tracks/R-tail.md`, cherry-picked as `c5dc05ff`; census code track-R2 `098bace5` not
  merged)**: SEQUENCE does not make the tail fire more (episodes 43 vs 40, Home runs 13.7 vs 12.6, tail-started
  recoveries 7.5 vs 7.2 per run); SEQUENCE's higher tail share is the drain (41.6 vs 15.6 decisions: ~12% of segments
  have slots past the run's last event). Deliverable held work exists at 90% of tail episodes in both models (rule C:
  unawaited held messages land after the tail's timeouts, clock and Home runs). The tail's recoveries are a design
  consequence: at Home runs the coordinator had crashed 67% (6.3 coordinator crashes per run), the planned recovery had
  ended undecided 54%, the decision had been sent but dropped/failed by fate 64%. Bug: the waiter rule counts a quorum
  of 1 for status-check/Await rounds, ignores fast-path waiting and superseded rounds (fixing it cuts tail recoveries
  6-10%, halves the drain). The list scans: fates/slots do depend on state at firing (top-up recipients, next slot drawn
  at firing, superseded/early releases), but no full scan is needed (section 4: a slot-keyed queue and indexes).
  Proposals: P1 waiter fix, P2 Home runs as keyed genes, P3 past-the-end segments before the drain, P4 indexes, P5 rule
  C as a keyed per-message chance. **A fresh on P4 (pure refactor), P1, P3 (options) with screens; P2, P5 for the user.**

- **20:15, queue 47 ended after hard: S3N2 hard 35/72** (A35-P 29, gen 5 27) at 889 runs per CPU-s (P 888, SP 621):
  mean P@600s 0.38 -> 0.49 vs P; discard-preaccept-deps 5.0x (p 0.002), recover-accept-skip-wait 4 -> 7 (3.2x, p 0.06),
  medium-path-quorum 3 -> 4, privileged-skip-earlier-wait 6 -> 7, committed-no-wait 0 -> 2, privileged-coord-wp 8 -> 7.
  The first sequence arm ahead of the baseline. @unseen/@heldout2 skipped (superseded by S4bO). **Queue 49** (S4bO)
  restarted to follow queue 48 (S4b), since R's review found no fault in the stall logic that the sequence causes.

- **20:30, the user on R's P2/P5 and crashes (for A after its P4/P1/P3 checkpoint):** (1) P2 yes: Home runs as genes,
  drawn lazily by a keyed hash as entries appear (as unplanned flows' genes are), so no count is needed up front; the
  node by the placement distribution. (2) P5: rule C exists so that no information beyond the fates' agreed limit drips
  into the state machine; better a TOTAL fate per delivery: the sequence of levels ending with a final "deliver the
  remainder" at some chance, else the remainder is lost; then nothing is held for the tail to release. (3) crashes:
  6.3 coordinator crashes per run is far too many; vary separately the crash rates of original coordinators and of
  recovery coordinators, with a decay (each successive recovery fails with lower chance than the last); target a mean of
  2-3 crashes per run at most: recovery coordinators should not ordinarily crash, and some original coordinators should
  not crash; meta-randomised per run. Today: coordinatorCrashChance 0.5 per transaction, firstRecoveryCrashChance when a
  second recovery is planned, node-down crashes, and unplanned flows' drawn genes.

- **21:58, R41 merged (`2c0bac36`, track-A `fc8dcbca`; features `249032c3c12bcee9`, others identical; eight tests pass;
  BurnTest 956/0/41/2/1; held-out 4/4, 22/22)**: P4 indexes (pure refactor, byte-identical Inventory; the real cost
  was rebuilding the rounds index and scanning every round per decision, the held-message scans only 1-2%): runs/s
  +25-33%. P1 `waiter=CALLBACK` (tail recoveries 0.93x; C-rec-8c 0.74x, reported) and P3 `seqClock=TAIL` (drain
  segments 0.5x; passes) as options. Queue 49 repointed to fc8dcbca (same behaviour, faster). R41's detection arm not
  run: superseded by the user's total-fate and crash decisions. A fresh on those.

- **12-01 00:02, queue 48 done (S4b at 75dc3e39):** controls clean; quick 15/16; hard 36/72; @unseen 1/24; @heldout2
  29/32 (A35-P: 29, 3, 30).
- **12-01 07:21, queue 49 done (S4bO at fc8dcbca = R39 behaviour + P4's speed-up): controls clean; quick 16/16; hard
  43/72; @unseen 1/24; @heldout2 30/32.** vs A35-P: mean P@600s 0.38 -> 0.58; every hard config >= P:
  recover-accept-skip-wait 4 -> 8 (5.7x, p 0.004), discard 4.2x (p 0.005), committed-no-wait 0 -> 4 (p 0.03),
  medium-path-quorum 3 -> 6 (3.4x, p 0.09), privileged-skip-earlier-wait 6 -> 8 (2.8x, p 0.08), fast-quorum-medium-path
  0 -> 1 (its first since F42). Runs per CPU-s 1009 vs 888 (P4's refactor, ~1.13x of the rate ratios). Hard series:
  gen 5 27, P 29, SP 24, S3N2 35, S4b 36, S4bO 43. @unseen 1 vs 3 of 24 (group score; not significant), @heldout2 equal.
- **00:20, A's session ended on "Request timed out"** (not in the retry patterns): added ("timed out") to
  run-agent.sh; A resumed at 07:40 (commits to 23aef034: crashModel=RUN, the crash breakdown 7.4 crashed flows per run,
  homeRuns=GENES, screen R42 started).

- **07:40, R42 merged (`416748d6`, track-A `53937eb6`; features `ff84d9c8bae89f58`, others identical; eight tests pass)**:
  options crashModel=RUN (per-run rates: ~2 original-coordinator crashes and ~0.4 recovery crashes expected, decaying per
  successive recovery), homeRuns=GENES (scheduled Home runs with placement; homeProtocolShare for the tail's own),
  seqFate=TOTAL (no anchor/waiter/callback early releases under SEQUENCE). Crash breakdown at controls: 7.4 crashed flows
  per run (4.7 original coordinators at 0.5, 1.7 drawn again by interleaved recoveries, 1.0 first recoveries; none from
  unplanned flows). Screen: crashes 7.4 -> 2.4 (17% of runs none), but tail recoveries 8.2 -> 8.6: they come from
  decisions never reaching home replicas (S4bO's fates lose 55% of late parts); scheduled Home runs: tail recoveries
  0.67x, Home runs 2.3x, runs/s -12%; TOTAL alone lowers C-stbl-c/F5/F6 to 0.74-0.80x and doubles the drain; combined
  KHT passes all guards but runs/s (-13/-16%), panel >= 0.89x, C-rec-8c 2.8x. **Queue 50**: S4bOX (S4bO + the four) at
  53937eb6, R35's protocol, -jobs 4. For the user: decision-round fates (55% of late parts lost), Home-run chain length,
  whether seqOlderFirst and restSupersededDrop belong under total fates.

- **08:00, workload mismatch found (the user's question: how 4.7 failed coordinators with 1-2 transactions per run?):**
  A's screens since at least R42 (bench/A-crash/screen.sh, OPTS without -ops) ran Inventory at the default workload,
  4-15 operations per run (Genome: 4 + nextInt(12); A's "~9.9 transactions per run"), while all benchmarks run -ops 1-2.
  The crash and tail counts (7.4 crash genes, 13 Home runs, 7.5 tail recoveries per run) are at that workload; R's tail
  census probably too. A resumed: confirm, list affected screens, re-measure at -ops 1-2, answer from code what ends a
  run and why the tail's Home runs recover; screens at -ops 1-2 from now on. Lesson: a screen must use the benchmarks'
  workload (check OPTS against the queue's N).

- **08:19, queue 50:** S4bOX controls clean at keys 1 and 2; quick and hard next.

- **08:34, R43 merged (track-A `2d219c98`; counts only, gates identical)**: confirmed: R36-R42 screens (A-part, A-p4,
  A-crash), the A-seqprof profile and R's tail census ran at the default 4-15 operations (~9.9 transactions); R35's
  A-late screen and every RarePanel ran at -ops 1-2. **At -ops 1-2 (per run; P | S4bO | S4bOX):** transactions 1.51;
  crash genes 1.12 | 1.12 | 1.32 (fired live 0.54 | 0.52 | 0.63); crashed recoveries 0.18 | 0.18 | 0.39; tail episodes
  3.7 | 3.4 | 4.3; tail Home runs 1.07 | 0.96 | 0.66 (+2.49 scheduled); tail-started recoveries 0.49 | 0.43 | 0.27 (+0.72
  from scheduled Home runs). Causes of tail recoveries (S4bO): coordinator crashed without/with decision sent 19/21%,
  alive but stalled 28%, decision sent but not yet known durable 32%; none from a decision dropped before home. A run's
  work ends when every client has a reply; a home replica stays Undecided until it learns durability, so MaybeRecover
  recovers. Changed conclusions: crashModel=RUN raises crashes at this workload (targets set for ~10 transactions);
  the fast-decision gap disappears (S4bO 1.08-1.11x P); overtaking reverses; Q6 ~0.02 per run (its guards say little).
  **Queue 50 (S4bOX) stopped** during hard (quick 15/16) since it measured more crashes, not fewer. To the user.

- **09:00, the user after R43:** (1) crashes: parameterise per transaction, open to meta-randomisation; recoveries
  may draw higher chances in some runs with decreasing (log) likelihood; tuning later. (2) asked how scheduled Home runs
  differ from the tail's (answered: a planned slot and node during the run, via the progress log's MaybeRecover path,
  whether or not anything is stuck; the tail's run only when stuck, at the entry the tail picks). (3) wants total fate as
  the only fate model, biased towards interesting fates later; first understand its cost. A fresh on (1) and (3) (my
  hypothesis: idle time passes only through tail decisions; test a discrete-event rule firing the next pending segment
  before any tail action), plus a plan for TOTAL as the sole model. Screens at -ops 1-2.

- **12:10, the user refines:** (2) scheduled Home runs add little: no extra streams of recovery-like actions; planned
  recoveries may instead draw the Home run / MaybeRecover entry point; for tail Home runs, measure how many concern a
  transaction with a decision somewhere and whether the client could get it directly without more recoveries. (3) the
  tail must act only once all the run's predefined slots/schedule are exhausted. A stopped and resumed with these.

- **12:42, R44 merged (track-A `21ef6526`; features `8d38fb53e326d98b`, others identical; eight tests pass)**: (1)
  crashModel=RUN per transaction (coordinator chance U[0, 0.6]; first recoveries log-distributed from 0.02, median
  ~0.04; decay): 0.55 crashes per run (0.46 coordinators, 0.10 recoveries) vs S4bO 1.11; 57% of runs none. (3)
  `idle=JUMP` (jump to the next held segment or registered timeout before the tail): 79-83% of tail decisions had been
  taken while a segment still held messages. Per run (keys 1), S4bO | +jump | TOTAL | TOTAL+jump: tail Home runs 0.96 |
  0.79 | 1.40 | 0.78; tail recoveries 0.44 | 0.35 | 0.61 | 0.36: TOTAL's cost is gone with the jump. C-rec-8c 0.72x
  (fails its mark; TOTAL without the jump had 2.8x: tail recoveries racing held messages). (2) planned recoveries can
  already enter via MaybeRecover (entry weight 0.10/0.05); half of tail Home runs concern a transaction committed or
  stable somewhere but applied nowhere: a committed replica has no result (execution needs reads and Apply from a
  coordinator), so these recoveries complete decided transactions. Plan for TOTAL as the sole model in A-control.md
  (Design). **Queue 51**: TJC = S4bO + seqClock=TAIL, seqFate=TOTAL, idle=JUMP, crashModel=RUN, R35's protocol, -jobs 4.

- **13:20, queue 51:** TJC controls clean at keys 1 and 2; quick and hard next.

- **13:35, the user agrees the plan (TOTAL as the sole fate model), the order (C-rec-8c via planned recoveries from
  partial knowledge, G6 in every run, then the re-baselining; fate biasing after), and crashes: a high maximum is fine
  under meta-randomisation, but the law biased towards a modest rate, tapering at both ends.** A resumed with these.
  Queue 51 TJC quick 16/16.

- **16:06, R45 merged (track-A `74bc1022`; features `3c17b165463ceb06`, others identical; eight tests pass)**:
  crashLaw=TRIANGULAR (coordinators over [0, 0.9] mode 0.25, first recoveries [0, 0.3] mode 0.02): 0.73 crashed flows
  per run (0.58 / 0.15), 47% of runs none; G6 in every run (gapShares=0.5/0.5/0.5/1, timeoutDelayWeights=0/1): tail
  timeouts 0.37x, tail recoveries 0.80-0.93x, panel 0.95-1.01x: passes; anchorOtherCoordChance (recoveries anchored on
  another transaction's coordinator rounds) leaves C-rec-8c unchanged (0.99x): fails; next hypothesis: C-rec-8c came
  from recovery rounds timing out on slow (not dropped) replies. Re-baselining plan (generation 6) in A-control.md.
- **16:10, queue 51 TJC hard (S4bO + TOTAL + JUMP + crashModel=RUN doubling 0.6, at 21ef6526): 35/72** vs S4bO 43/72;
  mean P@600s 0.58 -> 0.49; medium-path-quorum 6 -> 3, committed-no-wait 4 -> 1, discard rate 0.41x (p 0.09),
  privileged-skip-earlier-wait 8 -> 7, recover-accept-skip-wait 8 -> 7, fast-quorum-medium-path 1 -> 0,
  **recover-await-committed 0 -> 1** (the first without RA2), privileged-coord-wp 8/8; runs/s 926 vs 1009. None
  significant per config, but a consistent drop. **Queue 52** (after 51): hard ablations TJ (no crash change) and TJT
  (TJ + the triangular crash law) to locate it. The re-baselining waits for them.

- **16:35, R46 merged (track-A `aeee1b53`; measurement only, gates identical)**: `ActivationRates`: over the same 1,500
  genomes at -ops 1-2, S4bO, J, TJ, TJC, TJT activate the hard faults alike (only TOTAL without the jump is lower), so
  TJC's loss, if real, is after activation. A's reading: under S4bO 79% of tail decisions (Home runs, timeouts of awaited
  replies and crashed coordinators) race still-held messages; the jump defers them until the schedule is used up, and
  that racing may be what produced some detections (RarePanel under TJ: C-rec-8c 0.71x, RA F5/F6 ~0.88x). C-rec-8c is
  mostly a second planned recovery placed at the first recoverer's node (0.006 per run), not slow-reply timeouts. Next
  (A): a placement option for later recoveries at the previous recoverer's node. If the jump is the cause, the design
  question for the user: plan those racing actions (timeouts, Home runs, recoveries while messages are in flight) in the
  schedule rather than let the tail produce them.

- **17:10, queue 51 done (TJC):** controls clean; quick 16/16; hard 35/72; @unseen 0/24 (P 3, S4bO 1); @heldout2
  31/32 (P 30, S4bO 30). @unseen falls across the sequence arms (3 -> 1 -> 0 of 24; group score; small numbers). Queue
  52 (TJ, TJT hard) starting.

- **17:51, R47 merged (track-A `8f497097`; features `d8fbb97564a6d256`)**: `recSameNodeChance` (a later planned
  recovery at the previous recoverer's node): C-rec-8c under S4bO + TOTAL + JUMP 2.37e-3 -> 2.90e-3 (0.5) / 3.41e-3 (1,
  = S4bO's), other panel rows 0.98-1.01x, guards pass; proposed for the generation-6 defaults. Design note "Planned
  tail-like actions" (slow-reply timeouts at slots, crashed-coordinator timeouts at slots, recovery/fetch starts at
  slots), to build if queue 52 shows the jump costs detections.

- **(evening) the user:** recSameNodeChance low but non-zero (recovery from a different witness is generally
  preferred; detecting C-rec-8c eventually with enough CPU is enough; not to trigger it often): e.g. 0.1, meta-drawn
  over [0, 0.2]. (C-rec-8c is Track C's coverage case "a recovery's wait inconclusive, retried at a new ballot",
  implementation only; a coverage rate, not a detection.) **Queue 53** (after 52): powered @unseen, 16 trials x 600s per
  config at seed 91, arms P and S4bO at 883c767a (group scores only); the candidate arm to follow.

- **21:15, the user on topology:** C-rec-8c may need more replicas; explore more rf-7 and rf-9 topologies and bias
  against small electorates (enough non-witnesses). Today: -rf 5,5,5,7 (no rf 9), -electorates 0.7 with excess weights
  1/1/1. A fresh: rare-situation rates by rf and electorate excess at -ops 1-2 (incl. rf 9 support, CPU per run), then a
  proposed topology distribution for the re-baselining (it changes the benchmarks' N line); recSameNodeChance ~0.1
  (meta [0, 0.2]) into the plan.

- **21:25, the user adds:** a very low rate of rf 3 (some optimisations become possible) and rf 6 (a bug once needed an
  even topology) topologies, strongly preferring larger odd ones. A stopped and resumed with it.

- **21:28, queue 52 done (hard, seed 81, at 74bc1022):** **TJ (S4bO + TOTAL + JUMP, old crashes) 41/72, mean P@600s
  0.57** (S4bO 43, 0.58): neutral; **TJT (TJ + triangular crash law) 38/72, 0.52**; TJC (doubling 0.6) 35/72, 0.49. So the
  crash reduction, not TOTAL/JUMP, costs detections: medium-path-quorum S4bO 6 / TJ 7 / TJT 4 / TJC 3, committed-no-wait
  4 / 3 / 2 / 1; but recover-await-committed 0 / 0 / 2 / 1 (fewer crashes help it). **propose-no-mark-unstable 0 -> 1
  under TJ** (its first detection by the schedule director in these benchmarks). Runs/s ~1000 for all but TJC (926).
  Crashed flows per run at -ops 1-2: old 1.12 genes (0.54 fired), triangular 0.73, doubling 0.55. Reading: adopt TOTAL
  + JUMP; re-centre the crash law nearer the old effective coordinator rate (~0.6 per transaction) keeping the tapered
  shape and rare recovery crashes (to the user). Queue 53 (powered @unseen) starting.

- **21:35, the user agrees:** adopt TOTAL + JUMP; re-centre the crash law (coordinator mean ~0.6 per transaction,
  tapered at both ends, recovery crashes rare), meta-randomised like the other parameters (a sensible mean with
  tapering occurrence of higher and lower chances). For A at its next checkpoint (on topology now); then its arm joins
  the @unseen comparison.

- **23:12, R48 merged (track-A `be02ea10`; RarePanel option overrides and -runlog; gates identical)**: topology at
  -ops 1-2: rf 3/5/6/7/9 all supported; per CPU-hour relative to rf 5 (rf 3 | 6 | 7 | 9; CPU per run 0.68 | 1.19 |
  1.31 | 1.73x): C-rec-8c 1.07 | 1.09 | 0.66 | 0.45; neither-coordinator quorums 0 | 0.85 | 0.95 | 0.78; with minimal
  overlap 0 | 1.11 | 0.58 | 0.33; C-stbl-c-bc 1.22 | 0.42 | 0.97 | 0.78; RA F5 1.37 | 1.47 | 0.79 | 0.60. With at most 2
  transactions an rf-5 shard always has a quorum without the pair's coordinators (R38's shortage was the 4-15 workload).
  Electorates: in privileged controls the smallest is worst (full 1.35x C-rec-8c); elsewhere no effect. **Workload
  matters more: -ops 2-4 gives 1.6-2.9x of every panel row per CPU-hour vs -ops 1-2.** Proposal: -rf weights 3 0.05, 5
  0.30, 6 0.05, 7 0.40, 9 0.20, -electorates 0.5, electorateExcessWeights 1/1/2: screen passes (1.165x CPU per run;
  per CPU-hour 0.71-1.01x). Sighting (5th overall, A's first): a grep showed FaultBench Fault. switch names incl. an
  UNSEEN one already in PLAN.md. Meta's draws are fixed to [0.25, 1] and off by default: recSameNodeChance drawn per run
  directly. To the user: workload (-ops) and topology weights.

- **12-02 01:48, queue 53:** P @unseen 9/96 (16 per config, seed 91; group score). S4bO next.

- **05:52, queue 53 done (powered @unseen, 16 per config, seed 91, group scores):** P 9/96, S4bO 6/96 (Fisher p ~0.6).
  With queue 44-49's 4-per-config runs: P 12/120, S4bO 7/120 (p ~0.35). No significant loss on @unseen; a watch item.
  Machine idle; A waits for the user's workload/topology decision.

- **06:00, the user:** workload 1-4 transactions per run as the interim choice, but find the inflection point with
  comparisons at more transactions, then a biased distribution around it (likely lowish, maybe above 3-4); topology a
  tuning note alongside meta-randomisation. A fresh: rates per CPU-hour at fixed 1, 2, 3, 4, 6, 8 (12) transactions on
  TJ, a weighted transaction-count option, the re-centred crash law, a proposal to generalise Meta to per-parameter
  tapered laws, and the updated generation-6 plan.

- **11:53, R49 merged (track-A `a6a9ad14`; features `db29d07e6f632a10`, others identical; eight tests pass)**:
  coordCrashMin and `-ops-weights`. Workload (TJ, fixed 1-12 transactions, keys 1 and 2): single-transaction runs add
  nothing to the panel; most rates per CPU-hour rise steeply 2 -> 3-4 and turn down between 4 and 6; best fixed count 4;
  pair faults activate best at 2-3, multi-transaction faults at 4-8. Proposal **W = -ops 1-6 -ops-weights 1/1/2/4/2/1**
  (mean 3.7): vs 1-4, CPU per run 1.6x, panel per CPU-hour 1.19x, hard activations per CPU-hour 1.06x (recover-accept-
  skip-wait 0.72x, intervals overlap); vs 1-2 ~3x panel per CPU-hour. Crash law re-centred (coordinators 0.3/0.6/0.9,
  first recoveries 0/0.015/0.27): 0.90 + 0.14 crashes per run at 1-2 (LEGACY 0.93); at W recovery crashes 0.36 per run.
  Meta per-parameter laws designed (Design). **Queue 54**: hard, TJK at W and 1-4 (parallel), then 1-2.

- **12:10, the user has no strong intuition on the recovery crash rate: decide by evidence.** **Queue 55** (after 54):
  hard set at W with the lower first-recovery law (0/0.005/0.12, ~0.15 recovery crashes per run) vs queue 54's W arm
  (0/0.015/0.27, ~0.36). Rule: the arm with the higher mean P@600s on the hard set, tie -> the per-recovery law (simpler,
  scales with recoveries); the per-run law's parameters go to Meta either way.

- **16:08, queue 54 part 1 (TJK = TJ + re-centred crash law, hard, seed 81):** W 38/72, 1-4 39/72 (mean P@600s 0.52
  both) vs TJ at 1-2 with old crashes 41/72 (0.57), S4bO 43 (0.58). Runs per CPU-s 268 (W) / 471 (1-4) / 998 (TJ 1-2).
  Per config: committed-no-wait W 1 vs 3, privileged-coord-wp 6-7 vs 7, recover-await-committed 1 vs 0,
  fast-quorum-medium-path W 2. The proxies (activations 1.06x, panel 1.19x per CPU-hour) did not turn into
  detections; confounded with the crash law until TJK at 1-2 (part 2) lands.

- **18:16, queue 54 done:** TJK (re-centred crash law) hard: W 38/72, 1-4 39/72, **1-2 38/72 (mean P@600s 0.51)** vs
  TJ (LEGACY crashes, 1-2) 41/72 (0.57) and TJT (triangular 0.25) 38/72 (0.52). So workload makes no detectable
  difference under TJK (W = 1-4 = 1-2), and both new crash laws sit ~3 detections below LEGACY (medium-path-quorum 7 ->
  4, committed-no-wait 3 -> 0-2; recover-await-committed 0 -> 1-2). **These differences (3-5 of 72) are below what an
  8-trial hard set resolves** (43 vs 35: Fisher p ~0.24). Queue 55 (recovery crash law at W) stopped before its first
  trial for the same reason; the question goes to a proxy screen (RarePanel, ActivationRates, structure of LEGACY vs
  RUN crashes) instead, and the final candidate gets a powered hard comparison after the re-baselining.

- **18:30, the user: first make sure the rare-situation panel predicts enough of the faults.** BC fresh: run
  RarePanel and ActivationRates for every arm with hard-set detections (A34 ... A49, 12 arms), test per TUNED hard fault
  whether the rows on its route predict its detection rate across arms (UNSEEN and HELDOUT2 kept out of the
  validation), add route-step rows where missing. A resumed: crash structure LEGACY vs RUN (counts), and the recovery
  crash-law screen prepared, not run.

- **19:09, R50 merged (track-A `12bae3ab`; features `ffa7e5a55b86f23e`, others identical; tests pass)**: `CrashStructure`
  (planned crash structure, generation only): LEGACY and RUN crash equally often (0.94 vs 0.91 per run) and at the same
  points, but **RUN lacks LEGACY's recovery handoffs**: per transaction in 2-transaction runs (TJ | TJT | TJK): takeover
  (crashed coordinator, its first recovery crashes, a planned second takes over) 0.113 | 0.013 | 0.018; recovery crashes
  with no successor 0 | 0.101 | 0.086; two live recoveries racing 0.038 | 0.100 | 0.158; both coordinators crashed
  0.455 | 0.181 | 0.375 (LEGACY's interleave step draws a second coordinator crash). Options recCrashSuccessorOnly,
  crossCrash, recCrashLow (off); S5 reproduces LEGACY's structure with per-run laws; S6 keeps ~0.6 per transaction
  without crossCrash. **Queue 56**: medium-path-quorum and committed-no-wait, 24 x 600s each, seed 83, arms TJ, TJK, S5
  (a powered test of the deficit, instead of another full hard set). reclaw screen waits for BC's validation.

- **21:16, queue 56 TJ (seed 83, 24 each):** medium-path-quorum 14/24, committed-no-wait 9/24. TJK and S5 next.

- **21:37, BC merged (`b1941cad`; RarePanel -route-rows; gates identical)**: proxy validation over 12 arms (TUNED only):
  `rec Q NEITHER` predicts discard-preaccept-deps and medium-path-quorum (pre-specified; 61-64% of arm differences),
  the direction for recover-accept-skip-wait (found afterwards) and weakly privileged-skip-earlier-wait; together 302 of
  423 hard detections; privileged-coord-wp not predicted across workloads; 4 faults undecidable. Cautions: activation
  rates flat (+-15%) across schedule arms; **the panel overstates longer workloads ~2x per CPU-hour** (do not choose
  -ops by it); within the SEQUENCE family only discard differs detectably, so the panel's within-family differences are
  extrapolations. Route rows (13 Track C cases): none better. **Queue 57**: BC's Request 15 extended: failing runs per
  run (not stopping at the first) on matched genomes, arms S4bO, TJ, TJC (approx.), W12 (=TJK), S5, faults discard,
  recover-accept-skip-wait, privileged-skip-earlier-wait, privileged-coord-wp, 5M runs each (job pool, 2 runners, 2
  more after queue 56).

- **21:50, the user:** vary the recovery/crash structure by meta-randomisation rather than pick an extreme (handoffs
  vs racing recoveries, successor-only recovery crashes, correlated coordinator crashes: per-run shares), as a
  behavioural variation that explores different behaviours. Agreed: failing-run rates on matched genomes become the main
  decision metric; the hard sets the periodic overall check; the panel a diagnostic.

- **22:20, R51 merged (track-A `cc00ae9e`; features `d40cca4b04d9eb60`, others identical; tests pass incl. the new
  LawsTest, added to the after-change tests)**: per-parameter laws (`laws=name:lo/mode/hi|lo/hi|v` for floats,
  `name:share` for booleans; drawn every run before use; recorded in the schedule text); `handoffCrashChance`. Arm M
  (on TJ): coordinator crash 0.2/0.55/0.9, ordinary recovery crashes 0/0.015/0.27, handoffs 0.5/0.75/1, successor-only
  in half the runs, crossCrash in half, recSameNodeChance 0/0.1/0.2: takeovers 0.071 (TJ 0.113, TJK 0.018), racing
  0.091 (0.038, 0.158), both coordinators crashed 0.424. **Queue 58** (after 57): failing-run rates for M on the four
  faults, and TJ/S5/M on medium-path-quorum and committed-no-wait. Rule (A's, fixed now): prefer M unless it is below
  the better of TJ and S5 on any fault at p < 0.05, and it must be above the worse on at least one.

- **23:45, queue 56 TJK (seed 83, 24 each):** medium-path-quorum 16/24 (TJ 14), committed-no-wait 6/24 (TJ 9): the
  seed-81 deficit on medium-path-quorum does not recur; committed-no-wait 9 vs 6 (not significant). S5 next.

- **02:26, queue 56 done (seed 83, 24 x 600s each):** medium-path-quorum / committed-no-wait: TJ 14 / 9, TJK 16 / 6, S5
  12 / 10. All within noise: **no evidence of a crash-law deficit** on these two faults; the seed-81 hard-set
  differences (7 -> 4, 3 -> 0-2) were noise. Queue 57 gets its two extra runners now.

- **08:42, queue 57 done (failing runs per 5M matched runs; failures | per CPU-hour):**
  | fault | S4bO | TJ | TJC | W12 (=TJK) | S5 |
  |---|---|---|---|---|---|
  | discard-preaccept-deps | 72 / 41.6 | 70 / 44.6 | 43 / 26.8 | 45 / 28.6 | 70 / 44.2 |
  | privileged-coord-wp | 25 / 15.6 | 24 / 16.4 | 17 / 11.4 | 17 / 11.6 | 15 / 10.2 |
  | privileged-skip-earlier-wait | 22 / 13.5 | 24 / 16.2 | 13 / 8.6 | 14 / 9.4 | 17 / 11.4 |
  | recover-accept-skip-wait | 24 / 14.9 | 24 / 16.3 | 15 / 10.0 | 13 / 8.8 | 19 / 12.8 |
  **TOTAL + JUMP (TJ) = S4bO** (pooled 142 vs 143); **the RUN crash laws (TJC, W12) cost ~37%** (pooled 88-89 vs 142,
  p < 0.001; discard 70 vs 43-45 alone p ~0.005); S5 (RUN reproducing LEGACY's structure: handoffs, correlated
  coordinator crashes) restores discard (70) and part of the rest (121 pooled). The metric resolves what 8-trial hard sets
  could not; queue 56's two faults showed no difference at their (lower) power. Queue 58 (arm M) running.

- **11:42, BC merged (`be46f014`; ActivationRates -failures true; gates identical)**: within the SEQUENCE family the
  panel rows stay flat (rec Q NEITHER 1.04-1.09x) while failing-run rates move 1.6x with the crash law: the panel is a
  proxy only for large structural changes, never for -ops. Failing-run rates as the main metric, with conditions:
  record failing seeds and compare arms paired (close arms fail on the same genomes), count attributed failures only,
  per CPU-hour from the same interleaved process, pool with a common arm effect but check trade-offs. Resolution per
  arm: pooled 4 faults 38M runs for 1.3x (12 CPU-h), 16M for 1.5x, 5.5M for 2x; queue 57's 5M resolved ~1.45x pooled.
  Blind spot: faults below ~1e-6 per run (recover-await-committed, fast-quorum-medium-path, propose-no-mark-unstable,
  committed-no-wait); the held-out groups remain the overfitting guard. Sample of 20 failures: all activated, all
  attributed. Future failure-rate queues: -failures true.
- **Interim, queue 58 M on the four faults (5M runs):** discard 66, privileged-coord-wp 19, privileged-skip-earlier-wait
  17, recover-accept-skip-wait 14: pooled 116 (TJ 142, S5 121, W12 89).

- **13:39, queue 58 done (failing runs per 5M matched runs):** medium-path-quorum TJ 4, S5 16, M 9; committed-no-wait
  TJ 7, S5 2, M 3; M on the four: discard 66, privileged-coord-wp 19, privileged-skip-earlier-wait 17,
  recover-accept-skip-wait 14. Six faults pooled: TJ 153, S5 139, M 128 (W12, TJC ~90 on four). **The crash structure
  trades faults**: S5's handoff structure 4x TJ on medium-path-quorum (p ~0.003), TJ ahead on committed-no-wait and the
  three slower faults. M is intermediate and passes A's rule (no fault below the better of TJ/S5 at p < 0.05). Reading:
  the trade-off supports a mixed (meta-randomised) structure; tuning M's shares needs ~38M runs per arm for 1.3x.
  **Queue 59**: M at -ops 1-4 on the six faults (5M each, -failures true), vs M at 1-2, for the workload decision.

- **14:00, stock-take (the user asked):** TUNED 16 under the current best schedule arms (S4bO/TJ; hard 8 x 600s, quick 4
  x 120s, keys 1): reliable 8 (instability, stable-fast-ignore-promised, privileged-commit-fail-stable,
  rejected-no-medium-path, discard-preaccept-deps, privileged-coord-wp, privileged-skip-earlier-wait,
  recover-accept-skip-wait); partial 2 (medium-path-quorum 4-7/8, committed-no-wait 1-4/8); rare 2
  (fast-quorum-medium-path 0-2/8; recover-await-committed 0-2/8, but 4/4 at 120s with RA2 conformance); not detected by
  the schedule director in the benchmarks 4: propose-no-mark-unstable (5 detections in 372 trials ever, 1 under TJ),
  not-accept-precommitted (18 detections ever, all Scenario director at keys 2; the fetch gate closes its route),
  privileged-multi-key (7 ever, schedule director at keys 2, 6 by conformance), replica-execution (3 ever, liveness,
  Scenario). **The benchmarks run keys 1 only**, so the keys-2 faults are never measured. UNSEEN (6; 3 reachable per
  U): 6-9% of 600s trials (group). HELDOUT2 (16): ~0.93 P@600s at 2 trials (group; near ceiling).

- **14:10, the user agreed the four follow-ups** (keys-2 benchmarks with the re-baselining; funnels for the four
  undetected TUNED faults; powered UNSEEN after each re-baselining; HELDOUT2 made discriminating), and noted that
  piercing the held-out veil (an agent that chooses what to share) is a last resort, once the tuned faults and other
  ideas are exhausted (PLAN section 2). BC fresh on the four funnels.

- **14:40, coordinator handover:** `directedburn/agents/briefs/coordinator.md` rewritten (in-flight state, measurement
  method, the generation-6 path after queue 59, lessons since 11-27). Running: queue 59 (M at -ops 1-4), BC (funnels).

- **15:33, BC's funnels (track-BC `a143720a`, merged `9bde292f`; Fingerprints identical; tools FaultTrace, FaultFunnels;
  `bench/BC-funnels`):** propose-no-mark-unstable **reachable** (the F52-TJ genome `70231900926515766` replays at head; ~7e-9
  per run vs Scenario 2.6e-6): narrows at a later transaction's Accept discovering an undecided earlier write (4-9%), then
  that write decided before the later one while a replica holds the later Stable without it (each ~2e-4, jointly 0/120k).
  **replica-execution unreachable in this harness** (the test data model never writes without read keys; its second site
  needs a fast-write mode the configuration forbids): a harness change, for the user. not-accept-precommitted: 0 in
  14.6M, binds at the promise (0/12 schedule vs 2/2 Scenario), not the fetch gate. privileged-multi-key: **never genuinely
  detected** (all 7 recorded detections were oracle false positives since fixed); replica-execution's 3 liveness
  detections also fail on the fixed config (not detections). Recommendations for A (to screen): a replica missing a whole
  recovery/invalidation (correlated across its rounds); recoveries of an earlier transaction started after a later
  conflicting one is Stable; keys 2 in benchmarks. Sighting: an H2_02 switch's condition line (Decisions 18).
  Gates: ParallelBenchHeldOutTest failed after the merge (test-order dependence within a Gradle fork; BC's new classes
  changed the fork assignment): fixed test-side (`219ce450`: directed tests call `DirectedBurn.configure()`); gates pass.
  BC resumed: Request 16 (KnownDetections entry, TJ-pinned), a hand-built not-accept-precommitted schedule, Open question 9
  (a rule for propose-no-mark-unstable's first deviation; FAULT_MOTIVATED if the paper does not state it).
- **Interim, queue 59 (M at -ops 1-4 vs 1-2, failures | per CPU-hour; `directedburn/bench/failrates-agg.py F58-failrates
  F59-failrates`):** discard 128 / 44.7 vs 66 / 42.4 (2x per run, equal per CPU-hour); recover-accept-skip-wait (5M) next.

- **16:30, the user's direction** (PLAN section 2, 16:30; new section 7 "Track R: behavioural coverage"): blind writes;
  a behavioural coverage audit (configuration options, workload, topology); per-coordinator fate structure (SHARED /
  FINAL / FRESH, meta-randomised); steering towards oracle-defined relationships between conflicting transactions,
  different per key. **A resumed**: blind writes and the fate structure as options, semantics first, then screen
  Requests; into generation 6 if they do not lose. **R resumed** (new branch track-R3 from directed-burntest + its R-tail
  notes): `R-coverage.md`, the audit and the relationship catalogue, proposals only.

- **16:16, BC (merged `40239083`; gates pass, Fingerprints identical):** Request 16 done (KnownDetections
  `SCHEDULE_PINNED`: propose-no-mark-unstable, TJ-pinned, outside the known-schedule Fingerprint). not-accept-precommitted
  hand-built (175 isolation variants on near-miss `0x5EED1BC9`): not settled; the route needs every replica answering Y's
  fetch to know T's decision without having promised the deciding recovery's ballot (learnt only from Commit/Apply);
  isolation cuts both, the schedule text has no per-recipient per-round fate (**for A's fate modes**). **NP5_DEPS_PLUS**
  (conformance only; the paper's medium-path dep^+; tagged FAULT, off under -hard-oracles): propose-no-mark-unstable
  failing runs 7e-9 -> 7.2e-3 per run; 0 in 36k short control runs. **Queue 60** (after 59): Requests 17 (false
  positives, @control 2 x 600s, both directors, keys 1/2, gate) and 18 (value: new/base/prev on @tuned,@heldout2 4 x
  120s; keys-2 copies). BC fresh: the seed search on the near-miss genome (1 core, ~2 CPU-h), and the exact
  per-recipient fate pattern its route needs.

- **16:30, R's `R-coverage.md` merged** (track-R3 `45147e50`; notes + a QuorumAudit property): (A) never varied: the
  control config has no privileged fast path (and no replica execution), so control screens never exercise a privileged
  coordinator; benchmarks have at most 2 transactions (45% of runs 2), so no intervening transaction, and relationship
  classes are 40-100x rarer than at 4-15 ops; only writes and key reads, 1-2 keys; ~17 static ProtocolModifiers never
  varied (per-trial draw via a system property costs nothing: trials run in their own JVMs); two quirks in the random
  protocol setup (both privileged fast paths never together; the full medium-path set never permitted; fixing changes
  BurnTest -s 1). (B) ten relationships B1-B10 (oracle-defined at the recovery quorum); not expressible today: the
  anchored pair's TxnId order, recovery anchored on the other's Commit/Stable, witnessing by a decided transaction,
  per-key relations, intervening transactions; proposed a relation gene per recovery and shared key. **Questions for
  the user:** privileged fast paths in controls? 3+ transactions per run in benchmarks? R resumed: the census tool.
  Held-out sighting: one h2 config sets -keys 2 (name and option only).

- **16:41, R52 merged (track-A `ccece169`, merge `90360de6`; Scenario/schedule/known-schedule identical, features
  `db2959332feafd9c`; nine tests pass; BurnTest -s 1 956/0/41/2/1):** blind writes (`-blind-writes` law, own stream;
  ListUpdate/ListWrite/ListStore append at apply) make replica-execution activate (15% of runs keys 1, 8% keys 2; no
  failure in 2k); per-flow fate modes (`fateSharedShare`, `fateFinalShare`; FRESH the rest; SHARED: one flow key for all
  rounds' genes; FINAL: the decision rounds share one key). Sanity clean on controls. Replica-execution's second site
  needs fastWriteExecution MAY_BYPASS_SAFESTORE, which requires dataStoreDetectsFutureReads (no config sets it).
  **Queue order now:** 59 -> 61 (A's Request 1: controls for M|MF|MB|MFB, AR 200k x 8 configs x keys 1/2 + ParallelBench
  controls MF/MFB; gate) -> 62 (A's Requests 2-3, failing-run rates, ~70 CPU-h, workload from 59) -> 60 (BC's 17/18).
  A fresh: generation 6 prepared on track-A-gen6 (workload one switch; fate modes and blind writes one line each).
  R fresh: building RelationCensus.

- **16:47, RelationCensus merged (track-R3 `b34b8e6c`/`fbb1f4c3`, merge `e87c8c1f`; gates pass, Fingerprints
  identical):** per recovery, other transaction and key, B1-B10 from replicas' states at reply time. Smoke (@control 300
  runs): ops 1-2 B1 2, B3 1, B4a 14, B9 0; ops 2-4 B1 79, B3 43, B4a 100. Correction: @control includes the privileged
  configs (privileged-multi-key-fixed etc.), so privileged branches are exercised there; only `control` itself lacks them.
  Request R-census (~1 CPU-h, six matched arms, `bench/R-census/census.sh` at `b34b8e6c`): with queue 62.

- **17:41, BC's not-accept-precommitted round search merged (track-BC `6bbe7bf6`; gates pass):** 0 of 1.06M variants on
  near-miss `0x5EED1BC9`; the promise half is reachable (a source that learns only from the recovery's Apply), the
  NotAccept half not on this genome (late NotAccepts only in the tail; early ones lead to invalidation). **For A:** the
  route needs per replica one fate for a recovery's ballot rounds (BeginRecovery, Accept, Commit/Stable) and an
  independent one for its Apply (SHARED ties them; FINAL only by chance, ~p_lost^3), and an earlier flow's message held
  per replica across the recovery. BC now: whether ListStore satisfies dataStoreDetectsFutureReads (replica-execution's
  second site). Sighting: an empty block where a switch line was removed in Commands.commit (Decisions 19).

- **17:45, A R53: generation 6 prepared on `track-A-gen6`** (`32d6ae53`, notes `35f778d0`; gates pass there: schedule
  `7c5aa48f07b4fcbc`, features `1e4c14267184f18f`, Scenario/known-schedule unchanged, BurnTest unchanged): GEN6 = TJ + RUN
  crashes with M's laws + G6 in every run + electorates 1/1/2; `-schedule-defaults 5` legacy; one-line switches for fate
  modes, ops, keys mix (`-keys 1-2` per-genome draw; GuidedSearch crosses only equal key counts), blind writes;
  `BENCH_OPTIONS` the one workload line. Fate modes in -> schedule `14820f487828c29d` and three FeatureCoverage claims +
  OperatorEffect's ELECTORATE need re-picks. Caveat: G6-always and electorates 1/1/2 were not in the measured M arm (the
  post-rebaselining checks cover them). A materialisation fix (`cbd9d846`: per-shard flag of a single-shard round, which
  broke replay under neitherHeadChances+neitherQuorum; drawn runs unaffected) cherry-picked (`c77e3897`; gates pass).
  A resumed: SPLIT fate mode (BC's pattern) as an option + MFS arm for queue 62; the ELECTORATE question.

- **17:51, BC (notes `3a5951ac`, merged):** the list store satisfies dataStoreDetectsFutureReads (per-key latest-write
  timestamps incl. unique HLC; ListData.validateReply rejects at/above the read's HLC); burn() already sets the flag in
  half of runs, fast read/write execution from all three values, so controls exercise it. Never run: ReplicaExecution.ALL
  with the flag on (both replica-execution configs force it off). **Note: today's `replica-execution-fixed` runs ALL with
  the flag off, which Configure.validate permits only via a fault flag** (an invalid configuration as a control). BC
  resumed: Request 19 built (a replica-execution-detects pair, the -fixed one into @control; ProtocolConfig fast
  execution overrides), with blind writes in its checks.

- **18:40, R54 merged (track-A `c95495f8`, merge `a4d34d8e`; features `76f4ebcfcaf46118`, others identical; tests pass):**
  fate mode SPLIT (`fateSplitShare`: ballot rounds PreAccept/BeginRecovery/BeginInvalidation/Accept/NotAccept/Commit/
  Stable/CommitInvalidate share one fate per recipient, Apply another; auxiliary rounds fresh); arm MFS (shared
  0.05/0.25/0.45, final 0.05/0.2/0.35, split 0.1/0.25/0.4). OperatorEffect's ELECTORATE near-inert at every setting
  (1/90): it redraws one of 8 electorate genes, most unread; a fix (redraw read entries) for generation 6.
  **Queue 62 written** (waits for 61 CLEAN and `bench/F62-workload.txt`): MFS controls (gate) + R's census, then
  failing-run rates M|MF|MB[|MFS] keys 1 on five faults (committed-no-wait dropped: cannot resolve), MB on
  replica-execution(-fixed) keys 2, and probes on not-accept-precommitted / privileged-multi-key keys 2. At -ops 1-4
  3 chunks per fault (equal failures per CPU-hour; ~48 CPU-h), at 1-2 5 chunks. Queue 60 after 62.

- **18:15, BC Request 19 built (track-BC `197f977e`/`bd9bda5c`, merge `93072fec`; gates pass, BurnTest unchanged):**
  `replica-execution-detects` (ungrouped) and `-fixed` (in @control, default selection): ReplicaExecution.ALL,
  dataStoreDetectsFutureReads, fastWriteExecution MAY_BYPASS_SAFESTORE via new ProtocolConfig overrides applied after
  burn()'s draws. Correction: replica-execution-fixed passes validate because validate never sees per-run values (burn()
  sets them by reflection), not via a fault flag. Smoke clean; the fault activates, undetected in 60 s. **Queue 63**
  (after 60): Request 19 false positives (gate) then value. Sighting: UNSEEN names (as in PLAN section 5) on a group line.

- **19:34, queue 59 done (M at -ops 1-4 vs 1-2, matched seeds, 5M each; failures | per CPU-hour):**
  | fault | M 1-2 | M 1-4 |
  |---|---|---|
  | discard-preaccept-deps | 66 / 42.4 | 128 / 44.7 |
  | recover-accept-skip-wait | 14 / 9.0 | 26 / 8.7 |
  | privileged-skip-earlier-wait | 17 / 10.4 | 30 / 9.9 |
  | privileged-coord-wp | 19 / 11.5 | 35 / 11.5 |
  | medium-path-quorum | 9 / 5.8 | 27 / 9.4 |
  | committed-no-wait | 3 / 2.0 | 9 / 3.2 |
  Per run ~2x; **per CPU-hour equal** (pooled 14.5 vs 13.5 per CPU-h; runs cost ~1.8x); medium-path-quorum 1.6x per
  CPU-h (p ~0.15) and committed-no-wait 1.6x (n.s.). **Verdict: `-ops 1-4`** (the user's interim choice): no loss per CPU
  on the known faults, and it admits 3-4 transaction runs, which R's relationships need (intervening transactions, B9;
  relationship classes 40-100x rarer at 1-2). Written to `bench/F62-workload.txt` ("-ops 1-4 3": 3 chunks per fault).

- **21:56, queue 61 done: controls CLEAN** for M|MF|MB|MFB (ActivationRates 200k x 8 controls x keys 1/2: 64 lines, 0
  failed; ParallelBench @control directed+guided 2 x 120 s, MF and MFB at keys 1/2: 0 bad of 32 trials each). Queue 62
  started (-ops 1-4, 3 chunks): MFS controls + census, then the failing-run rates.

- **23:01, queue 62 gate:** MFS controls clean (16 lines, 0 failed): MFS joins the arms; R's census done
  (`bench/R-census/census.txt`; e.g. arm a: recoveries with a quorum in 83% of runs, B1 ~4.5e-3 per run, B2 0.10, B3
  0.011). R resumed: first relation-gene categories from the census. Failing-run rates running (~12 h).

- **23:20, R Part C merged (track-R3 `0ba73599`/`e8dd0ca4`, merge `2fea360f`; gates pass, Fingerprints identical):**
  census fix (read-read pairs were counted: queue 62's B1/B3/B9 rows ~4-5x too high; at ops 1-4 B1 0.187 -> 0.035 per
  run; TJ = M on every row); rows also for recoveries that must infer X's fast path (38% of recoveries). Rare relative to
  potential (ops 1-4, inferring): B1 1.3%, B3 2.8%, C-rr-3a 0.9%, C-rec-8b 1-2% of awaits, B9 0.17% of runs. **Relation
  gene** proposed: per planned recovery and shared key, values NONE / LATE_BLIND_DECIDED(one|some|all) /
  LATE_BLIND_ACCEPTED / EARLY_ABOVE_DEP / EARLY_ABOVE_BLIND_DECIDES / EARLY_COMMITTED_BLIND / BRIDGE / PRIVILEGED_BLIND;
  NONE mode 0.45, a focus chance 0.15, per-key contrast; needs partner choice, four anchor points (Accept at a quorum;
  Commit at one/quorum-1/all), a cut-head family by another round's reach; est. +5-15% CPU per run. Marks for the
  requested-vs-achieved check fixed (>= 50% achieved, >= 30% among inferring, voids <= 30%, targeted rare >= 3x).
  **A fresh: building it** (off by default). Open for the user (still): privileged fast paths in controls.

- **23:50, R55 merged (track-A `5c0f0324`/`b8687baa`, merge `b1daab91`; features `f3a54aa33336e2ba`, others identical;
  tests pass incl. new RelationsTest; BurnTest unchanged):** the relation gene, three of R's values (LATE_BLIND_DECIDED
  with spread, LATE_BLIND_ACCEPTED, EARLY_ABOVE_DEP), partner choice, four anchors, REACHED/UNREACHED cut heads, per-key
  draws, focus and contrast, voids counted (~1.2 requests and ~0.5 voids per run at keys 1, voids mostly in 1-transaction
  runs; the recovery's anchor reached ~58%). Not yet: the Z values (need a per-recipient hold, also BC's second
  ingredient), BRIDGE, PRIVILEGED_BLIND. Gate list gains RelationsTest and WritesTest. **Queue 64** (one runner beside
  62): MR controls on the 9 controls. R resumed: census requested-vs-achieved (A's Request b). A's 2x2 screen (c, ~60
  CPU-h) after (a) and (b).

- **00:16, R's requested-vs-achieved census merged (track-R3 `4f0878dc`/`7d96ddef`, merge `2be85597`; gates pass, 11
  tests):** the R55 gene achieves about the base rate: LATE_BLIND_DECIDED 0.7-1.0% of non-void requests (off 1.3%),
  LATE_BLIND_ACCEPTED 4.0% (2.8%), EARLY_ABOVE_DEP 7.4% (6.5%); per run B1 +6%, B3 +28%, B4a +19% (focus runs +12/41/34%):
  far below the 3x mark. Losses: 44% void (no later conflicting transaction: workload), 16% TxnId order inverted, anchor
  reached 51%, 37% of non-void requests without a recovery quorum (R becomes an invalidation: its start node lacks X's
  PreAccept, which the compilation holds back), and L's deps combine its whole PreAccept quorum (at rf 5 at most two
  replicas outside X's reach). R's proposals (D.3): a cross-flow hold (X's requests to unreached replicas wait until L's
  PreAccept quorum replied), start R where X is known, a longer fallback for relation anchors, re-resolve partners by
  TxnId. **A's 2x2 screen (c) held** until the gene passes R's marks (D.4); A is building the hold now. R-relcheck run
  deferred to A's next compilation.

- **00:25, R56 merged (track-A `6a7a48a5`/`2e1a2123`, merge `1d973541`; features `7e1b61dd71d5eb57`, others identical;
  tests pass; BurnTest unchanged):** the hold across a recovery (`holdChance`, `holdAllChance` 0.3, `holdKindWeights`
  PA/AC/CM 0.2/0.6/0.2: a planned recovery R of X holds one kind of its holder's requests to recipients outside the cut,
  delivered stale when R's BeginRecovery/BeginInvalidation reaches them); the remaining relation values (two Z values via
  a generalised hold, BRIDGE, PRIVILEGED_BLIND): void ~85% at keys 1 (need 3 conflicting transactions on a key). Controls
  sanity clean. A resumed on R's D.3 fixes (cross-flow hold, start R where X is known, longer anchor fallback, partner by
  TxnId), then R's relcheck; (d) MRZ/MH controls and (e) wait. BC resumed: not-accept-precommitted with the hold and
  SPLIT (1 core, ~1.5 CPU-h).

- **01:03, R57 merged (track-A `6c404c87`/`e4d21a1d`, merge `46785016`; features `404a695efc04287d`, others identical;
  tests pass):** relation compilation 2 (`relVersion` 2 default; texts without it = 1): cross-flow hold (X's PreAccept
  held from all but X's node until L decides; L's held from replicas X reached), R started where X is known (quorum 63%
  -> 91%; invalidations 304 -> 47), anchors follow the partner's recovery, partner re-resolved by TxnId (rarely helps;
  inversions come from TxnIdSkew). Achieved: LATE_BLIND_DECIDED 6.9/10.6/11.6% (was ~1%), LATE_BLIND_ACCEPTED 14.5%
  (4.0%), EARLY_ABOVE_DEP 7.9%; per run B1 3.6x (passes 3x), B1-all 2.7x, B3 2.0x, **B4a 0.81x** (spill-over).
  Queue 65: relcheck (f). A resumed: trace misses, B4b, B4a spill-over, R56's values to version 2.

- **01:27, R58 merged (track-A `b4f68959`/`7db7739c`, merge `f8e5ef17`; features `32f6e4dffbc20b15`; tests pass):**
  traced misses: in 38% of "L decided witnessing X" L's coordinator was X's node (now no partner: void, 12.6% of runs;
  misses 222 -> 107); R56's four values at compilation 2. Achieved: LATE_BLIND_DECIDED 8.3/12.8/13.3%, LATE_BLIND_ACCEPTED
  19.6%, EARLY_ABOVE_DEP 8.5%; per run B1 3.4x, B3 2.0x, B4a 0.88x. Largest loss: R starts at quiescence (38% of SOME's
  non-void requests): L never decides, mostly its coordinator crashes under M's laws and no recovery commits L.
  **Coordinator's decision** (within the user's guidance: relationships defined by the oracle): anchor R on L's decision
  by any flow (oracle-defined) first; exempting the partner's coordinator from the crash draw for such genes as an
  option, measured. Queue 66: relcheck at R58 after queue 65's R57 run. Open for R: why E's accepted deps lack X (B4b).

- **02:01, R59 merged (track-A `bbe9eefc`/`2ef143ef`; features `62aaa59fe2399d21`; tests pass) and BC's hold funnel
  (`4a09f723`, merge `9962726d`):** compilation 3 (default): R anchored on L's Accept/decision by any flow; live relation
  holds released before a quiescence start; `relPartnerNoCrash` (off; arm MRC). Achieved ~unchanged (LATE_BLIND_DECIDED
  8.4/13.1/12.7%, MRC 9.5/15.5/14.7%; LATE_BLIND_ACCEPTED 20.6%; EARLY_ABOVE_DEP 10.1%); anchor reached 72% (passes),
  but releasing holds before quiescence let X reach L's voters (misses 107 -> 186). Queue 67: relcheck (g) after 66.
  **BC on not-accept-precommitted with the hold and SPLIT (1M runs, keys 2):** step 4 unchanged in every arm (~1.3e-4),
  step 5 0: a met hold delivers the NotAccept right after BeginRecovery reaches the replica (just promised: rejected);
  hold and SPLIT fates are independent per replica; 95% of holds are the original coordinator's. BC proposes a per-hold
  release after the target's fetch, coupling a recipient's lost SPLIT ballot fate with it, and invalidation holders.
  **Coordinator: not built** (too close to single-fault steering); for the user. BC's funnel probe bug fixed (a
  ClassCastException in its hook made two spurious failures; earlier counts unaffected).

- **02:41, R60 merged (track-A `48074d9a`/`9705c30c`, fast-forward; features `adcc8aa258e5375a`; tests pass):**
  compilation 4 (default): L's Accept also held from X's reach until L decides; `relQuiesceHolds` OWN_FIRST (default) /
  OLDEST (R59) / OWN_ONLY. Achieved LATE_BLIND_DECIDED 11.9/17.0/14.7% (v3 8.7/13.1/12.9%; CIs separate), others flat.
  Remaining witnessing: X's node votes in L's PreAccept (~25% of traced genes). Queue 68: relcheck (h). A: one last
  tuning step (hold L's PreAccept to X's node by node), then the gene goes to its controls and screen.

- **02:59, R61 (track-A `76441f66`/`e57522d7`, trace only; merged):** item 1 (L's PreAccept/Accept held to X's node by
  node) null (SOME 16.8 vs 17.1%), not kept; X's node votes for L almost only when L's own hold is released before
  quiescence (L short of a quorum). Gene frozen at v4 for the screen. **Queue 64 killed** (MR controls of gene v1,
  obsolete); **queue 69** (one runner): Request (d), MR/MRZ v4 controls on 9 controls, keys 1/2, ops 1-4. Request (c)
  (2x2 with SHARED, 1 chunk, ~30 CPU-h) after (d) clean and R's relcheck reading.

- **03:39, R's Part E merged (track-R3 `1664e683`/`1b7dc280`; gates pass):** the gene at v4 scored: per-request marks fail
  structurally (preconditions order+anchor+quorum hold in 32-74% of non-void requests; ~20% of orders inverted by
  TxnIdSkew; given preconditions 21-34% achieved for LATE values, 14% EARLY_ABOVE_DEP; largest loss L invalidated at Q,
  19%). **Marks revised (agreed):** per-request marks become diagnostics; the screen gate is per-run >= 3x among
  inferring recoveries + cost/recovery guards. Pass: B1 part 4.6x per run (8.9x inferring), B1 all 4.5x, B3 3.1x
  (inferring); CPU +3%. EARLY_ABOVE_DEP null (B4b: PreAccept deps are bounded by t0(E), so X enters E's deps only at
  Commit: re-anchor on E's Commit, after the screen). Spill-over favourable (C-rr-3a 1.43x, B6 2.2x, B9 1.54x; B4a 0.92x).
  R59's MRC arm was truncated from its file (600-line limit; now 3000).
  **Queue 70** (after 62 and 69 clean): the screen, CHUNKS=2, arms MR|MS|MRS (M reused from queue 62: same params,
  seeds k=0..1, identical runs with the gene off), ~46 CPU-h. **Queue 60 now after 70** (its wait on queue 62 used a
  'done:' pattern queue 62 never prints; fixed), then 63.

- **04:34, R62 merged (track-A `088e23ed`/`529c5973`, fast-forward; Fingerprints identical):** relVersion 5 (EARLY_ABOVE_DEP
  anchored on E's Commit; off): B4a at inferring recoveries 1.35x off, below the gate (B4a is common: 11.5% of runs).
  track-A-gen6 (`2a0d7929`) merged with track-A; ELECTORATE fix (`electorateEdit` READ for gen 6: 18/90 children change
  vs 1/90); switches GEN6_FATE_MODE_LAWS (MF|MS), GEN6_RELATION_LAWS (MR|MRZ), GEN6_HOLDS, GEN6_ELECTORATE_EDIT (on),
  BENCH_OPS/KEYS/BLIND_WRITES; gen-6 schedule `851b5b51ea80e2be`, features `893ce7e5ba35810d` (switches off). Waiting for
  queues 62 (~12:00), 69, 70 to choose the switches.

- **06:35, queue timing:** queue 62's 4-arm chunks at ops 1-4 take ~3.2 h each (contention with queue 69 and agents);
  dropped the keys-2 probes (not-accept-precommitted, privileged-multi-key) from queue 62's job file and from queue 70
  (BC: nap's funnel unchanged under holds/SPLIT; 0 in 14.6M; low value per CPU). Queue 62 now ~14:00, then 70 (~12 h).

- **09:32, queue 69 done: MR/MRZ v4 controls CLEAN** (200k x 9 controls x keys 1/2, ops 1-4: 36 lines, 0 failed). Queue 70
  will start after queue 62 (~14:00).

- **12:36, queue 62 done (failing runs per 3M matched runs, ops 1-4, keys 1; per CPU-hour):**
  | fault | M | MB | MF | MFS |
  |---|---|---|---|---|
  | discard-preaccept-deps | 75 / 39.7 | 75 / 40.7 | 68 / 36.5 | 58 / 31.3 |
  | recover-accept-skip-wait | 21 / 11.6 | 21 / 11.9 | 10 / 5.6 | 16 / 9.0 |
  | privileged-skip-earlier-wait | 22 / 12.2 | 22 / 12.5 | 13 / 7.3 | 23 / 13.0 |
  | privileged-coord-wp | 21 / 11.7 | 21 / 12.0 | 22 / 12.4 | 18 / 10.2 |
  | medium-path-quorum | 16 / 9.4 | 16 / 9.7 | 11 / 6.6 | 19 / 11.5 |
  **MB = M exactly** (the same failing seeds: blind writes do not touch these faults' paths at keys 1); replica-execution
  under MB at keys 2 activates 5.5% of runs but 0 failures in 3M (its -fixed twin 0 activations, 0 failures).
  **MF pooled 123 vs 155 (-20%, p 0.07), MFS 133 (-14%, p 0.22)**; fate modes change every run (no shared failing seeds,
  so unpaired); no fault below M at p < 0.05 (MF on recover-accept-skip-wait 10 vs 21, p 0.07). By A's pre-registered
  rule both "do not lose"; the trend is negative on the known faults. Adoption of fate modes decided with queue 70
  (MS = SHARED only; MR, MRS). Blind writes: adopt (neutral here, enables replica-execution activation).

- **13:23, R63 (track-A `92dc7123`/`07cf97e6`, merge `e92c75a1`; Fingerprints identical; tests pass):** a fix: a run with the
  relation gene replayed from its materialised schedule took other decisions (drawn runs unaffected; queue 70's counts
  stand). track-A-gen6 (`7575cc71`/`6b682aca`): flipped -ops 1-4, blind writes 0/0.2/0.5 (keys 1-2 mix and ELECTORATE
  READ already in); FeatureCoverage re-fit ahead of the pending switches; would-be schedule Fingerprints: MS
  `14cc2a7642c2aaef`, MR `b149a0bb8d1feb7e`, MS+MR `0e94702cd5b4de5b`, neither `851b5b51ea80e2be`. To re-record after the
  last switches: KnownDetections SCHEDULE_DEFAULTS 14 lines (12 detections + 2 passed), CONFORMANCE 2, HARD 2; U/E's
  held-out lines; then gen-6 controls on all 9 controls. Replica-execution (A's reading): its first site's window may
  never open with instant data-store operations. **BC fresh:** a funnel to settle that (1 core).

- **14:05, BC's replica-execution funnel merged (track-BC `5d972024`, merge `16988f6f`; gates pass):** 330k runs, 0
  failures. Site 1 harmless by construction (a blind write's read reads no key: the fault only turns OK into Redundant;
  423/426 activations still got an OK elsewhere, 3 resolved by polling). Site 2 (replica skipping the future-write check)
  only in replica-execution-detects: the check never found a future write (0 in 150k): data operations are tasks on the
  store's FIFO queue, later conflicting writes wait locally, and the one bypassing path goes only to replicas reporting
  all deps applied. **Proposal 20 (approved): a timed data store** (data reads/writes with simulated latency, not bound
  to the store's FIFO order), off by default; BC building it, then controls and the replica-execution-detects pair.
  Sighting: an H2_22 switch name on a CommandsForKey line (Decision 20).

- **14:44, BC's timed data store merged (track-BC `5d07fb92`/`b0b64d99`; features `f1f395c758d0d96a`, others identical;
  tests pass; BurnTest unchanged):** `-data-latency` (law: a genome's chance per data-store operation of a delay) and
  `-data-latency-ms` (max delay, law; default 100): delayed operations run on the node's scheduler outside the store's
  FIFO; bootstrap fetches not delayed. Opens replica-execution's site 2 (a replica's read sees a future write in 7.6e-2
  of runs; replica-execution-detects fails on a ListUpdate.apply invariant, -detects-fixed passes). **Control finding:
  replica-execution-fixed fails 37% of runs with the timed store** (keys 1; 379 at keys 2 before stop): the replica's slow
  apply computes writes from its own delayed read, which already contains its write: exactly the race Configure.validate
  forbids ("the read may race with its own write"); it is an invalid configuration, not an Accord bug. The other 8
  controls clean at keys 1 (2,500 runs each). **Decision (Request 21):** remove replica-execution-fixed from @control
  (replica-execution-detects-fixed is the valid control); whether to redefine the TUNED fault on the valid configuration
  is for the user. Queue 71: Request 22 (the rest of the check), one JVM.

- **14:57, BC merged (`b4545d5d`; gates pass; BurnTest unchanged):** replica-execution-fixed out of @control (ungrouped,
  documented); a main-code hook change in `Commands.replicaExecute` (the future-write check always evaluated; under the
  fault a failing check counts a REPLICA_EXECUTION activation; fault-off semantics unchanged): with -data-latency 0.5/1,
  72/72 failing MB runs attributed; -detects-fixed 0/300; KnownDetections SCHEDULE_PINNED gains replica-execution-detects
  (-data-latency 0.5/1, genome 1592590344, invariant). PLAN section 5 CONTROL list updated.

- **15:37, queue 71 read (BC notes `c9a9d5fc`):** the timed store's check clean: 8 @control configs, 40k schedule runs (keys
  1/2) + ~0.6M Scenario runs, 0 failures; replica-execution-detects 7.3e-2 failing runs per run (attributed at
  `b4545d5d`), -detects-fixed 0. **TUNED replica-execution and its -fixed twin fail identically (743 each in 10k) under
  the timed store**: the failures come from the shared forbidden configuration, so attribution can never credit the TUNED
  fault (supports redefining it on the valid pair; for the user). **Queue 72** (after 63): Request 23 (false positives
  with the timed store, @control 2 x 300 s, both directors, keys 1/2; time to detection and rates for the detects pair).

- **18:26, queue 70 done: the relation-gene screen** (failing runs per 2M matched runs, ops 1-4, keys 1; M, MF, MFS from
  queue 62's chunks 0-1):
  | fault | M | MF | MFS | MS | MR | MRS |
  |---|---|---|---|---|---|---|
  | discard-preaccept-deps | 50 | 49 | 30 | 45 | 73 | 79 |
  | medium-path-quorum | 11 | 9 | 10 | 6 | 7 | 7 |
  | privileged-coord-wp | 14 | 13 | 13 | 13 | 4 | 10 |
  | privileged-skip-earlier-wait | 15 | 10 | 11 | 16 | 15 | 12 |
  | recover-accept-skip-wait | 16 | 8 | 8 | 9 | 12 | 9 |
  | pooled | 106 | 89 | 72 | 89 | 111 | 117 |
  MR trades: discard +46% (p 0.05), privileged-coord-wp -71% (p 0.03): fails A's rule. **MRS** (gene + SHARED): discard
  +58% (p 0.01), no fault below M at p < 0.05, pooled +10%: passes; **MRS vs MS +31% (p 0.06): the gene compounds with
  SHARED** (R's prediction). MS: pooled -16% (n.s.), passes. MF/MFS trend negative (MFS discard 30 vs 50, p 0.03 on this
  subset). **Decision (A's pre-registered rule): generation 6 takes MRS** = relation laws MR + fate modes SHARED only
  (MS's law); FINAL/SPLIT stay options (off); holds off (not screened for failures); blind writes on. Counts are small:
  the post-rebaselining hard set, powered @unseen and failing-run checks are the guard.

- **18:47, A R64: generation 6 = MRS on track-A-gen6 `b1cf8e4d`** (merged with directed-burntest; residual re-fits; all
  tests, BurnTest unchanged). Would-be Fingerprints: Scenario `3b97ed3b913d544d`, **schedule `0e94702cd5b4de5b`**,
  known-schedule `89c18d243ec7d15d` (KnownDetections still pins generation 5), **features `abd6c24e006b3bc3`**.
  KnownDetections keeps its short workload (keys 1, ops 1-2; agreed). **Queue 73**: (1) re-recording searches now
  (2 jobs, beside queue 60), (2) gen-6 controls after queue 60, (3) quick, hard 8 x 600 s, @unseen 16 x 600 s per config,
  @heldout2 12 x 120 s per config if (2) clean. Queues 63 and 72 now follow 73.

- **19:30-20:40:** queue 73 (1) done (`bench/A-g6-rerecord`: 20 reproducers replay at generation 6 on the short workload;
  fast-quorum-medium-path not found). Queue 60 gate: Request 17's schedule lines clean (NP5, keys 1 and 2); Request 18
  running. A resumed: re-record KnownDetections at generation 6.

- **21:23, A R65: KnownDetections re-recorded at generation 6** (track-A-gen6 `9fdaa3c6`, notes `f933f0ca`; all tests,
  BurnTest unchanged): 11 schedule detections from the re-record candidates, CONFORMANCE/HARD lines from genome
  5031658210138652144; fast-quorum-medium-path, the privileged-multi-key passed checks and the pinned-parameter lines stay
  at generation 5. **Final generation-6 Fingerprints:** Scenario `3b97ed3b913d544d`, schedule `0e94702cd5b4de5b`,
  known-schedule `3cf06791e5f60584`, features `abd6af3a4f6268c0`. Merge into directed-burntest after queue 73's controls.

- **22:54, queue 60 Request 18 (NP5 value; @tuned,@heldout2 4 x 120 s, schedule director):** detections new 91, base 62,
  prev (oracle without NP5) 86; keys 2 on the three keys-2 faults: new 4, prev 0 (propose-no-mark-unstable). Request
  17's Scenario lines next.

- **00:54, queue 60 done:** Request 17 Scenario lines: 7 "bad" = 5 over-budget trials on the epoch controls and 2
  invariant detections "Topology 3 is not ready. Current topology 2" (control-epochs, privileged-epochs-fixed, keys 2):
  the known pre-existing control-epochs finding (the user's fix is on the fixes branch), not NP5 (BC confirming).
  Queue 73 (2) gen-6 controls started.

- **00:58, BC read Requests 17/18 (notes `93eeac2e`/`4efbeb9e`, merged): NP5_DEPS_PLUS clean** (39.5M runs; the 2 Scenario
  invariants replay with -conformance false: the pre-existing control-epochs finding). Value (4 x 120 s): TUNED 19 (no
  oracle) / 31 (oracle without NP5) / **36** (with NP5) of 64, mean P@120s 0.30 / 0.48 / 0.56; HELDOUT2 (group) 43 / 55 /
  55, P 0.67 / 0.86 / 0.86 (no change from NP5). Gains: propose-no-mark-unstable 0/4 -> 4/4 (keys 1 and 2; in sample),
  discard-preaccept-deps MTTD 77 s -> 0.6 s (same deviation: an Accept-only earlier write carried as stable). Tag stays
  FAULT.

- **01:40-02:10, generation 6 merged** (`f18ad29e`) after queue 73's gen-6 controls came back clean (keys 1 and 2,
  directed + guided, liveness on). Gates: Scenario `3b97ed3b913d544d`, schedule `0e94702cd5b4de5b`, known-schedule
  `3cf06791e5f60584`, features `abd6af3a4f6268c0`; 11 suites pass; BurnTest -s 1 956/0/41/2/1; held-out lines unchanged
  (pinned at gen 5). Queue 73 (3) benchmarks running (quick, hard, @unseen 16 x 600 s, @heldout2 12 x 120 s). U and E fresh
  (Gemini): re-establish the held-out material at generation 6; E also proposes a discriminating HELDOUT2.

- **02:15, E: HELDOUT2 gate at generation 6:** `heldout2 matched 22/22 (defaults6 16/16, scenario 6/6) combined
  29f6d08dcdca5c50` (verified on the main tree; `--defaults5` keeps `76f4fe8d50a3b2b8`). Ceiling anatomy (group level):
  half the configs are detected within ~40 s and pin P@600s; recommendation: 12-16 x 120 s scored at P@60s/P@120s (span
  2.8x wider). E resumed: multi-horizon group score line and -compare test, plus an @heldout2-hard subgroup.

- **02:28, E merged (track-E `cb68ac10`, merge `ad53c702`; gates pass):** ParallelBench group-only score lines now print
  detected trials k/N and mean P@15s/60s/120s; -compare adds a Mantel-Haenszel stratified rate ratio with an exact
  conditional p-value; new `@heldout2-hard` (8 non-fast configs; group-only `score HELDOUT2-HARD` line). E.g.
  BC-measure7 base -> new: HELDOUT2 43/64 -> 55/64, ratio 4.14, p < 0.001 (the conformance oracle).

- **02:50, U merged (notes `3e22395d`):** the sealed UNSEEN material re-established at generation 6: gate `heldout-unseen
  matched=4/4 (current=4/4) combined=559629dd5073fdd8` (verified on the main tree; `--gen5` keeps `f53cf6b2fea46480`);
  the 3 reachable faults' gen-6 schedule reproducers replay 30/30 seeds, controls 0/30; the 3 unreachable stay so. U's
  aggregate achievability relaxations rose at generation 6 (not used for any choice). Sighting: H2_22's enum name on a
  shared line (as BC's).

- **03:40, queue 73 gen-6 quick and hard** (new workload: ops 1-4, keys 1-2 mix, blind writes; only roughly comparable):
  quick 15/16 (instability 3/4); **hard 35/72** (discard 8, medium-path-quorum 7, privileged-coord-wp 5,
  privileged-skip-earlier-wait 5, recover-accept-skip-wait 4, committed-no-wait 3, fast-quorum-medium-path 2,
  recover-await-committed 1, propose-no-mark-unstable 0 of 8). Previous: TJ 41/72, S4bO 43/72 at ops 1-2 keys 1 (p ~0.3).
  Note: the keys 1-2 mix was not part of the failing-run screens (keys 1 only); half the runs at keys 2 may dilute the
  keys-1 faults per CPU. To check: a failing-run comparison of keys 1 vs keys 1-2 on the five faults at generation 6.

- **05:24, A R66 diagnosis (notes `ba6abb44`, merged):** the hard-set drop is mostly the **keys 1-2 mix**: keys-2 runs
  activate these faults ~0.4-0.6x as often per CPU-second (smoke), so the 50/50 mix gets ~0.7-0.75x the activations;
  predicted P@600s for the mix (recover-accept-skip-wait ~0.47, privileged-skip-earlier-wait ~0.59) match the observed
  4/8, 5/8. A second, smaller factor: **generation 6 (MRS) is weaker than M at keys 1 on 4 of 5 faults** (queue 70 vs
  62, per 2M: recover-accept-skip-wait 9 vs 16, privileged-skip-earlier-wait 12 vs 15, privileged-coord-wp 10 vs 14,
  medium-path-quorum 7 vs 11; pooled 38 vs 56, p 0.08); discard (79 vs 50) carried MRS's pooled +10%. **Queue 74**
  (after 73): keys 1 vs keys 2 (and keys 1 ops 1-2) failing-run rates at generation 6, ~21 CPU-h, thresholds fixed
  (K2/K1 < 0.75 at p < 0.05 costs a fault; the mix a net loss if its mean ratio < 0.9). Queue 63 then 72 follow 74.

- **08:47, queue 73 done (generation 6, new workload; held-out as group scores):** **@unseen 2/96 trials** (16 x 600 s per
  config; 1 of 6 configs detected; mean P@600s 0.02) vs queue 53's P 9/96 and S4bO 6/96 at gen 5, ops 1-2, keys 1 (Fisher
  vs 9/96 p ~0.06, vs 6/96 p ~0.3). **@heldout2 160/192** at 12 x 120 s (14 of 16 configs; mean P@120s 0.83, P@15/60/120
  0.62/0.78/0.83; HELDOUT2-HARD 64/96, P@120s 0.66); the nearest earlier figure, BC-measure7-base (gen 5, 4 x 120 s, no
  oracle) P@120s 0.67. Mixed: HELDOUT2 up, UNSEEN and the hard set down; the keys mix is the prime suspect (queue 74).

- **12-07 14:23 (VM clock jumped: host slept), queue 74 done (generation 6, failing runs | per CPU-hour; 2M runs, 4M for
  the two slow faults; one interleaved process):**
  | fault | K1 (ops 1-4) | K1o2 (ops 1-2) | K2 (ops 1-4) | K2/K1 (p) |
  |---|---|---|---|---|
  | discard-preaccept-deps | 78 / 69.2 | 44 / 68.2 | 72 / 56.8 | 0.82 (0.25) |
  | medium-path-quorum | 3 / 2.2 | 7 / 8.8 | 0 / 0 | 0 (0.10) |
  | privileged-coord-wp | 7 / 6.3 | 8 / 12.6 | 3 / 2.4 | 0.38 (0.21) |
  | privileged-skip-earlier-wait | 22 / 10.0 (4M) | 3 / 4.7 | 4 / 1.6 (4M) | **0.16 (1e-4)** |
  | recover-accept-skip-wait | 15 / 5.8 (4M) | 3 / 4.7 | 3 / 1.0 (4M) | **0.18 (0.003)** |
  **By the thresholds fixed before running: keys 2 costs two faults (K2/K1 < 0.75 at p < 0.05) and the 50/50 mix is a
  net loss (mean ratio ~0.64 < 0.9).** ops 1-2 vs 1-4 at keys 1: equal on three faults, medium-path-quorum 4x at ops 1-2
  (p 0.04), privileged-coord-wp 2x (n.s.). Decision: the main benchmark set returns to keys 1; keys 2 becomes a separate
  set for the keys-2 faults (and multi-key coverage). Next (agreed with the user: understand before deciding more): the
  2x2 generator x workload on TUNED failing-run rates (TJ on the new workload; gen 6 on the old), plus keys-3 arms (a key
  space of 3; and up to 3 keys per transaction, which needs the hard-coded cap of 2 lifted), held-out as a guard only.

- **14:39, R67 merged (track-A `9ffc1ac9`/`a56d42f5`; features `df5d89b621b8416c`, others identical; tests pass):**
  BENCH_OPTIONS back to `-keys 1` (ops 1-4, blind writes); a keys-2 bench set `@keys2` / `ParallelBench -workload keys2`
  (not-accept-precommitted, privileged-multi-key, discard-preaccept-deps, replica-execution-detects pair; the -fixed one
  its control); option `-txn-keys n` (max keys per transaction; default 2 = the old cap). **Queue 75** (after 63): the 2x2
  (TJo, G6o, TJn, G6n) + K3 (-keys 3) and K3x (-keys 3 -txn-keys 3) on the five faults, controls at K3/K3x (Part C),
  ~29 CPU-h; thresholds fixed (an effect holds if pooled-without-discard p < 0.05; a fault costed if < 0.75 at p < 0.05).
  Queue 72 after 75. Needed later: a keys-1 gen-6 baseline for the main set; a first @keys2 baseline (8 x 600 s, ~6.7
  CPU-h). Sighting (A): one heldout2 config's options line (-keys 2) and the HELDOUT2 name list.

- **15:17, queue 63 done (BC Request 19, replica-execution-detects without the timed store):** the one "bad" trial is an
  over-budget run (Scenario, -fixed, trial 1), not a detection: the false-positive lines are clean. The value part was
  skipped by the gate; not re-run (BC expected nothing without the timed store; queue 72's Request 23 measures detection
  with it).

- **12-08 00:38, queue 75 done: the 2x2 (failing runs | per CPU-hour ratio; keys 1):** **the generation-6 generator is worse
  than TJ on the three slow faults**: G6o/TJo pooled-without-discard 0.48 (p 0.007), G6n/TJn 0.56 (p 0.014) (meets the
  pre-set threshold); recover-accept-skip-wait 0.28 at the new workload (p 0.011); discard better under G6 (1.4-1.6x,
  n.s.). The workload (ops 1-4 + blind writes vs ops 1-2) has no significant effect under either generator (pooled
  0.81, 1.05). **K3 / K3x cost heavily** on these keys-1 faults (pooled-without-discard 0.22, 0.17; p < 1e-4); K3x vs K3
  n.s.; K3/K3x controls clean (100k x 8 each). **Unattributed failures: 6.** Genome 0x5F4016C6 under G6o fails agreement
  with no fault activated; replayed: it **fails on the control configs medium-path-quorum-fixed and
  privileged-multi-key-fixed** (control passes): a control failure at generation 6, ops 1-2, keys 1 (a possible finding,
  or a harness artefact). 3 K3x failures look like nondeterminism. BC fresh: diagnose both (urgent).

- **01:00, FINDING (BC, notes `31486add`, merged; `directedburn/bench/findings/2026-12-08-privileged-deps-no-medium-path.md`):
  genome 0x5F4016C6 is a real strict-serialisability violation in fault-free Accord.** Reproducer: `DirectedBurn -config
  medium-path-quorum-fixed -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -director schedule
  -schedule-defaults 6 -genome 1598035654` (deterministic; also privileged-multi-key-fixed; `control` passes).
  ReplicaAgreement: read R misses write W's dependency. Combination: PrivilegedCoordinatorWithDeps fast path WITHOUT the
  medium path: R's coordinator commits R locally at t0 with deps {} (its Commits lost); a recovery of R proposes t0 with
  deps {} and commits at t0 with the AcceptOK deps {W} merged into the stable deps (Propose.onAccepted); node 1
  executes R with {}; W's recovery then finds no rejecting reply (R stable there with W in its deps) and commits W at t0
  = 100 < 200. The paper (N l.117-125, R l.28-31) keeps AcceptOK deps in dep^+, which recovery ignores, so W would be
  invalidated; forcing TrackStable on the same genome passes with W invalidated. The stock burn test's random protocol
  config can draw this combination. K3x cases: not nondeterminism, misattribution (medium-path-quorum's switch counts as
  FAST_QUORUM_MEDIUM_PATH; mergeDeps counts activations by dep count, which multi-key deps hide). Sighting: a
  ProtocolModifiers comment (l.745-770) showed 11 fault switches' descriptions (UNSEEN status unknown; unused).
  **For the user:** Request 24 (report to the Accord authors; extend NP5 to this combination; or a test-side workaround).

- **01:43, BC merged (`e7ee1b3b`, `a7572526`, notes `793f888a`; merge `0619f498`; gates pass, BurnTest unchanged):**
  Request 25 attribution fixes (medium-path-quorum's fault set gains FAST_QUORUM_MEDIUM_PATH; `Propose.mergeDeps` counts
  a lost dep on any key: main code, counting only): known-schedule `3cf0678e96851ea3` (run lines identical; corpus
  activation tally only). **NP6_DEPS_PLUS_NO_MEDIUM_PATH** (option `-deps-plus-no-medium-path`, off; tagged GENERAL): fires
  at the finding's recovery commit; on controls 0 off vs 2.3-4.5e-3 per run on (the paper deviation is common, harm
  rare; all 8 replayed hits NP6, with-deps and without-deps paths). Request 26 (approved): narrow NP6 to the with-deps
  path; search for harm on the without-deps path. Sighting: a FaultBench line (recover-rejects-for-non-elector's name and
  description; four epoch config names).

- **01:56, A R68 (notes, merged):** leave-one-out Request from G6 (arms G6, TJ, noCrash, noG6, noElect, noRel,
  noShared; four slow faults 1.5M per arm, discard 1M; noCrash's new combination on the 8 controls; thresholds fixed:
  the gap must reproduce; a mechanism costs if its removal gives >= 1.33x G6 at p < 0.05, carries the loss if it also
  recovers >= half the gap). **Queue 76** after 72, ~34 CPU-h (~9 h). Caveat: medium-path-quorum's activation shares
  before/after BC's e7ee1b3b are not comparable (failure counts are).

- **02:35, BC NP6 narrowed (`371fd0ce`, notes `69a4cf06`, merged; Fingerprints identical):** `-deps-plus-no-medium-path`
  false | with-deps | without-deps | true. On controls (40k runs): with-deps 6.8e-4-1.7e-3 per run, without-deps
  1.6-2.8e-3 (both deviate from the paper; without-deps more often). Harm search with the combination forced (NP6 off):
  0 failures in 500k/150k (without-deps, keys 1/2) and 0 in 300k (with-deps, the positive control): harm < ~1e-5 per
  run even forced; the finding's genome fails with with-deps forced and passes with without-deps (fast quorum 5 vs its
  4 local votes). Only with-deps is shown to cause harm.

- **02:51, queue 72 done (BC Request 23, timed data store): false positives NOT clean, Scenario director only:** keys 2 +
  blind writes: 4 agreement Disagreements on control-epochs and privileged-epochs-fixed (replicas hold different values
  for a key); keys 1: privileged-epochs-fixed invariant IllegalStateException (and one over-budget). Schedule-director
  lines clean. BC diagnosing (timed-store artefact with epochs/bootstrap, or a real bug). Queue 76 (LOO) started.

- **02:59, BC diagnosis of queue 72 (notes `de8f9bb3`, merged; `bench/BC-r23diag/DIAGNOSIS.md`): no new Accord bug.** The
  4 agreement Disagreements are a harness artefact of blind writes with epoch changes (Scenario director): a joining
  replica applies a blind write before it holds an earlier write's fetched value, and `ListWrite.applySync` appends to
  the replica's local latest value; the fetched value then loses the timestamp merge. Accord may apply writes after a
  bootstrap point without the fetched data (only reads wait); real stores' writes don't depend on prior state. Needs no
  timed store; passes with -blind-writes 0 or -epoch-changes 0. The invariant failure is the known control-epochs setDone
  finding. Value: replica-execution-detects 4/4 (MTTD ~0.3 s) both directors, -fixed 0/4; with the timed store 18.4%
  failing runs (keys 1, ops 1-2), 8.0% (keys 2, blind writes), -fixed 0. TUNED replica-execution pair: both 18.7%, never
  credited. **Request 27 (A):** blind-written keys as timestamped elements merged by union (or blind writes off for epoch
  configs).

- **03:52, A R69 merged (`4d6ef1e2`/`f50b6a2e`; Fingerprints identical; tests incl. new ListStoreBlindTest pass; BurnTest
  unchanged):** blind writes as timestamped appends merged by union (`ListStore.BlindValue`); ReplicaAgreement checks a
  blind-appended value at a replica not yet bootstrapped for the key more weakly (contiguous run of the longest
  replica's value; full values unchanged). BC's reproducers pass; Scenario epoch controls with blind writes clean of
  agreement failures (~47k runs). New for BC: privileged-epochs-fixed genome 5467270987498213525 fails ListUpdate.apply's
  prev.timestamp < executeAt only with -data-latency. BC: review the oracle change; diagnose that.

- **04:06, BC (notes `86d28cb4`, merged): (1) R69's weakened agreement check can mask lost writes** (lost first/last
  appends, extra later appends, wrong base, misplaced runs, unreadable keys, stuck bootstraps): A to strengthen (base as
  prefix; appends between the replica's bootstrap point and the reference equal exactly the key's writes; count deferred
  comparisons). **(2) POSSIBLE FINDING: a read with an empty slice** (`directedburn/bench/findings/2026-12-08-stablethenread-empty-slice.md`;
  genome 5467270987498213525, privileged-epochs-fixed, Scenario, keys 2, -data-latency; deterministic; fault-free):
  a recovering coordinator sends a `StableThenRead` (StableFastPath) carrying the transaction sliced to the ranges the
  recipient newly owns (non-null, no keys, since the recipient owned the key since epoch 1); `ReadData.read` uses the
  message's partial txn in place of the replica's own (`partialTxn != null ? partialTxn : command.partialTxn()`), reads
  nothing and replies an empty ReadOk, which the coordinator accepts. The timed store only shifts the schedule. Harness
  hazard: the timed store's delayed ListRead uses the SafeCommandStore after its task. Approved: BC's fault-free search
  without -data-latency (~1 CPU-h) and the timed-store fix; A the stronger check.

- **04:51, A R70 merged (`6a7bde7a`/`38a8c1c9`; Fingerprints identical; tests pass; BurnTest unchanged):** the deferred
  data check strengthened per BC: base always a prefix; every append a write some replica applied by a transaction
  decided at that executeAt (`ListStore.applied`); no lost writes since the replica's ownership epoch and bootstrap
  point; deferred comparisons counted (OracleStats, Inventory: 4.1% of control-epochs runs, mostly replicas that left the
  key, where only the first two rules apply). Mutation test: clearing appends makes BC's reproducers fail. Control check
  clean of agreement failures; one more empty-read invariant (control-epochs 4539422836728735246, with -data-latency):
  BC's StableThenRead class.

- **05:52, BC merged (`2da8878f`, notes `9b768272`):** the timed store's delayed ListRead now computes unavailable ranges
  inside its task (the hazard); the 5467270987498213525 reproducer still fails identically: not the cause. Fault-free
  search without -data-latency (Scenario epoch configs, ~443k runs): 0 failures, bound < 2.1e-5 per run (with the timed
  store ~1e-5): inconclusive. Request 29 approved: a report-only precondition counter, with and without -data-latency.

- **06:53, BC Request 29 merged (`97f979c6` ReadSliceObserver, report-only under -conformance; notes `201a5a7a`):** on the
  reproducer the harm count fires as diagnosed; on the Scenario epoch configs (142k runs) 0 preconditions and 0 harms with
  or without the timed store (bounds 4.8e-5 / 3.8e-5): the rare step is a StableFastPath read carrying a slice at all
  (txnId's epoch older than the coordinator's, the replica having gained ranges). Request 30 (b) approved: read the
  coordinator's StableFastPath-across-ownership-change path and build the case directly (a hand-built schedule or an
  in-JVM test), to show the bug without the timed store.

- **07:22, BC Request 30 (b) (notes `3e820d41`, merged):** the StableFastPath route: a node that just recovered a
  single-key transaction backlog-executes the next stable one on the key, reads itself first (full txn), and contacts
  other replicas only if its own read is slow/incomplete; a contacted replica that gained ranges since the txn's epoch
  gets a slice, and an empty slice replaces its own definition. The timed store supplies the slow self-read (realistic:
  a slow local read stage), so it is not an artefact here. No fault-free reproducer without it yet (probe of forced
  drops and progress-log runs: passed). **Decision (Request 31 (c)): accept the mechanism** with the -data-latency
  reproducer and the reading; report to the user. (a) the bootstrapping route (B newly owns the key and has not
  finished fetching) approved as a bounded probe.

- **08:29, BC Request 31 (a) (notes `e5d202c2`, merged):** the bootstrapping route is not available on the reproducer
  genome; a fault-free search found the remote StableFastPath read step without the timed store (~1 in 10-30k runs:
  control-epochs genome 7915832320130336927) but not the cross-epoch combination. The -data-latency reproducer stands.
  BC idle.

- **12-08 13:21, queue 76 done (leave-one-out from G6; keys 1, ops 1-4, blind writes; fresh seeds):** **the G6-vs-TJ gap on
  the slow faults did not reproduce** (TJ/G6 pooled-without-discard 1.12, p 0.72: no verdict by the pre-set rule;
  queue 75's 0.48-0.56 now looks partly noise; counts 5-13 per arm and fault). Discard: TJ/G6 0.56 (p 0.01). Removals vs
  G6: noRel pooled 0.63 (p 0.008; discard 0.34, p 1e-5): **the relation gene helps discard**; noCrash 0.70 (p 0.04,
  discard 0.56): **the crash laws help discard**; **noShared without discard 0.53 (p 0.044)**, and noShared/TJ 0.48 (p
  0.013): **SHARED helps the slow faults** (without it G6 is below TJ there); noG6, noElect neutral. noCrash controls
  clean (8 x 100k). Reading: generation 6's mechanisms help or are neutral; it stands. 0 unattributed failures.

- **14:00, the user's decisions** (PLAN section 2 12-08 14:00). BC fresh: the upstream branch `upstream-directed-fixes`
  (worktree wt-UP, from e7b0ec92c) with standalone tests and proposed fixes for both findings. R fresh: invariant
  workloads (bank transfers / audits), design + build, off by default. A (running: the LOO reading) then: TUNED
  replica-execution redefined; a privileged control variant + the two random-setup gaps behind a flag; the
  not-accept-precommitted general proposals; the timed store as a law for the next generation.

- **13:29, A R71 (notes `a373ec38`, merged):** corrected reading: noG6/noElect/noRel on the slow faults "no verdict"
  (intervals wide); the relation gene and the crash laws are each needed for G6's discard gain. Pooled queues 75+76 (best
  estimate, selection-inflated): slow 4 TJ/G6 1.43 (p 0.033; queue 76 alone 1.12); privileged-coord-wp TJ ahead in both
  (2.54, p 0.02, unexplained); discard G6 ahead (0.60, p 0.003); all five 0.94 (par). **Queue 77**: SHARED dose-response
  (G6 0.1/0.35/0.6, Sp 0.35/0.6/0.85, S1 = 1; 2.5M per slow fault, controls for Sp/S1), JOBS 3, ~20 CPU-h. A resumed on
  the user's decisions (2)-(5).

- **12-08 14:18, VM restart** (session unresponsive; agents and queue 77 terminated). setup.sh; main rebuilt
  (--rerun-tasks); Fingerprints as before; billing OK; watchdog restarted. Queue 77 (SHARED dose-response) to be re-run.
  BC, A, R resumed with their interrupted state (BC's bug-1 fix and test uncommitted in wt-UP; a stray heap dump removed).
- **14:40, A R72/R73 merged (`3143c600`, `4604a4ff`, notes; merge `873d9d46`; gates pass; Fingerprints identical):** TUNED
  replica-execution -> replica-execution-detects (the old pair ungrouped; no -data-latency on the TUNED config, so it
  scores ~0 until the timed store is meta-randomised); the random protocol setup's two gaps fixed behind
  `-full-random-setup` (off), `control-privileged` in @control, RandomSetupTest. R's bank workload (`58ea04bf`) merged
  and reverted: FeatureCoverageTest fails (S.bank, bankAudits, bankBlind, transferKeys unaccounted); R to add claims.

- **14:50, A R74 merged (`a2f291e9`/`1aeb2345`, merge `1ff68862`; features `3012606ce0482dce`, others identical; tests
  pass):** the hold's AFTER_FETCH release (`holdReleaseWeights`) and invalidation holders (`holdInvalidationChance`), off;
  timed store law proposed for generation 7 (`-data-latency -0.6/0.3/1 -data-latency-ms 5/200`, off in ~25% of genomes).
  **Queue 78** (JOBS 3): R71 (SHARED dose), R73 (privileged controls), R74 (screen), R75 (timed-store controls), ~76 CPU-h.

- **15:33, BC: upstream branch `upstream-directed-fixes` (wt-UP; from e7b0ec92c):** `857406a33` bug 1 (Propose.mergeNewDeps:
  a privileged-coordinator commit at txnId keeps Accept-round-only deps UNSTABLE, the paper's dep^+; test
  `accord.coordinate.RecoverPrivilegedAcceptDepsTest`, a scripted 8-node run), `feed031c0` bug 2 (ReadData reads the
  command's own definition merged with the message's slice; test `accord.messages.StableFastPathReadSliceTest`). **Verified
  by me: both tests fail without their fixes and pass with them.** BurnTest -s 1 at that base 932/0/62/3/3 before and
  after (seeds 2-4 identical). On the user's latest `local/fixes-121126` (e85a201a): bug 1's fix cherry-picks cleanly;
  **bug 2 is already fixed there** (aff658a3f, `definition(command)` prefers the command's own definition); both tests
  hit an NPE in topology setup on that branch. BC now adapting on `upstream-directed-fixes-121126` (wt-UP2).

- **15:45, R's bank workload merged (track-R3 `31b00f9e`..`4406c725`, merge `a5a53fc7`; features `7e25aaeb415875ef`, others
  identical; all gate tests pass, BankOracleTest and RandomSetupTest added to the gate list):** `-bank` (transfers among
  2-3 accounts with deltas summing to zero, blind or read-modify-write; audits of every account) and a final audit;
  controls clean (588k runs). Under the schedule director audits often run before any transfer applied (its genes hit
  the audit too; a benign-flow flag would be A's). **Queue 79**: R-bank2 (controls with the final audit; a sense check
  on three TUNED faults), one JVM.

- **15:50, upstream branches ready for the user (BC; verified by me):**
  - **`upstream-directed-fixes-121126`** (on the user's latest `local/fixes-121126` e85a201a; worktree wt-UP2):
    `df8d60a33` PendingEpochs.ifExists returns null when empty (9c93509c3 made it read atIndex(0) on an empty queue: every
    MockCluster test and every BurnTest seed failed at startup: the recorded e85a201a BurnTest failure); `a6452386d` bug 1
    fix + `RecoverPrivilegedAcceptDepsTest` (**fails without the fix on this branch, passes with it: the bug is present on
    the latest fixes**); `addc8dba0` bug 2 regression test only (`StableFastPathReadSliceTest`, 3 cases; the branch's own
    `ReadData.definition` (aff658a3f) already fixes it and covers a command whose own definition lacks the slice's keys:
    such a replica replies InsufficientAndWaiting). BurnTest -s 1 with the PendingEpochs fix 946/0/49/2/3, identical with
    bug 1's fix (seeds 2-4 identical too). Suites: only two shared-JVM artefacts (pass alone).
  - **`upstream-directed-fixes`** (on e7b0ec92c, our fixes stack; wt-UP): `857406a33` bug 1, `feed031c0` bug 2 (BC's merge
    variant; superseded by the user's definition() on the latest branch).

## Next
- Tuning notes for the meta-randomisation work: topology (R48: rf mix 3 0.05 / 5 0.30 / 6 0.05 / 7 0.40 / 9 0.20
  or the cheaper 5 0.40 / 7 0.35 / 9 0.15; larger rf cost per CPU-hour at 1-2 transactions); workload distribution.
- Good-prefix yardstick (PLAN.md 6.5, Track F).
- After Track A lands: one large run of the new defaults.
