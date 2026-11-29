# Track D: literature review, and one prototype recommendation

Owner: Track D agent (worktree `../wt-D`, branch `track-D`). This track is reading and writing only, with no code
changes. Citations are marked **[certain]**, **[likely]** or **[unsure]** for authors, venue and year. The container
is offline, so none of them was checked against a source. Where I am unsure what a paper claims, I say so.

## Status

**2026-11-19, step 0 (the go/no-go of 6.3) built and validated; the full run is a request.** See "Step 0" at the end
of this file: what was built (`DecisionMargins`, margins in `ActivationState` and `PrefixContrast`), the validation,
the request script and the decision rule, stated before the run. The review below is unchanged since `dd5bd065`.

Review (2026-11-18):

- **Done:** the review (sections 1-4), the TLA+ assessment with small TLC runs (section 5), the recommendation and
  its runner-up (section 6).
- **Recommendation:** a prototype of **lineage-driven counterfactual siblings** ("support-margin descent"): LDFI
  adapted to safety under asynchrony. It starts with a cheap go/no-go diagnosis (step 0, about 1 CPU-hour) that can
  rule it out before anything is built.
- **Main finding of the review:** by our own numbers, the largest lever is on the oracle side (Track B), not the
  generator side. No technique in the literature beats independent sampling on conjunctions of *moderately* likely
  conditions without a signal that correlates with harm. Section 2 gives the arithmetic. The recommendation is a
  bet with a modest expected gain (estimated 2-5x on the mechanism measures), and step 0 is there to make it a cheap
  bet.
- **Model-guided testing with the TLA+ spec:** exhaustive exploration is intractable at the scope where our faults
  live (measured in section 5). The spec's best use is as the executable reference for Track B's rules, plus
  sampled offline trace validation.

## Decisions

1. **Siblings are cheap to specify, not cheap in CPU.** I read "exact replay plus redraw make sibling runs cheap"
   this way. A sibling re-executes its prefix: Go-Explore's returns cost about 1.3x a fresh run. So a
   sibling-based method gains only if its siblings are more likely to be good than fresh runs, not by amortising
   prefixes. All the arithmetic below uses that.
2. **Generic objectives only (principle 1).** The recommended objective, a decision's support margin, comes from the
   quorum-intersection and witness arguments of the proofs, never from fault sites. Good-prefix conditions from
   `PrefixContrast` appear only in evaluation (step 0 and the yardstick), never in the search.
3. **TLC budget.** I ran TLC only in `/tmp/D-tlc` (outside the repository), under `nice`, with 1 worker: about 7
   CPU-minutes in all, a little over the brief's ~5. I did not run N=5: N=3 already settles the question.
4. **The spec copy lags the notes.** `AccordSpec.tla` in `protocol/imdea-accord/tla+` still has the older
   `largestFastQuorum` (the fast path unions only the agreeing subset's deps), and `W` still excludes `Nop`. Yet
   `notes/conformance-plan.md` §5-6 records both as fixed. I read the spec as it is, and I note the lag wherever it
   matters.

---

## 1. What any technique has to beat (our observations, numbered for reference)

- **O1 (conjunctions).** A good prefix (one whose harm follows) is a conjunction of ~6-12 conditions. Each condition
  is passed by 25-90% of the bad prefixes remaining at that point. P(good) is about 10^-4 to 10^-5 per activated run
  (PLAN 6.5, [R "PrefixContrast"]). The conditions come in several kinds:
  - configuration: a full electorate (92-100% of good prefixes, ~25% of bad);
  - counts of support: a coordination that reached a minority, e.g. exactly 2 fast votes; the other transaction
    missing from deps at 1-2 nodes;
  - orders of votes between the two transactions;
  - structure: which recovery rounds were begun.
- **O2 (activation is cheap).** Faults fire 10^3-10^6 times per detection. The faulty branches are reached all the
  time, mostly in states where they are harmless. No latent harm is left at the end of runs.
- **O3 (depth).** In order terms, a route is a conjunction of d = 3-8 pairwise orders, each with P(gen) 0.05-0.3.
  There are many alternative routes. 38-39% of the needed pairs share no node.
  - A naive PCT-like model scored worse than uniform positions.
  - Sampling d random constraints from pools of 18-122 pairs gains only 1-5x: a specific pair is picked with
    probability ~d/2M, below the 0.05-0.3 the generator already gives it (`bench/depth-analysis.md`).
- **O4 (state at activation decides).** From good prefixes, continuations redrawn after the first activation detect
  20-60% of the time; from the others, never. The "start" arm (order redrawn from the beginning, structure kept)
  does no better than fresh runs.
- **O5 (search so far).** The results are:
  - guided novelty search: modest at 120s, nothing at 600s;
  - pairwise arrival features: dilute (17% admission);
  - swarm: hurt at 600s (windows; each optional feature present in half the runs costs ~2^-k);
  - relations (MINIMAL intersections): neutral, activations unchanged;
  - Go-Explore: negative. The archive fills, and cells that are novel are not harmful.
- **O6 (dilution).** 58% of planned slots never begin, and ~30% of deliveries are unscheduled (Track A addresses
  this).
- **O7 (power).** About 4 detections per CPU-hour on the hard faults, so 2x at the detection level needs ~4
  CPU-hours per configuration per arm. Mechanism-level counts are in the hundreds to thousands.

## 2. Three pieces of arithmetic that decide most of the review

**(a) Enumeration against sampling.** Suppose a condition holds with probability p under the generator, and a
systematic method enumerates a pool of s candidate perturbations to find the one that sets it. Enumeration wins only
if p < 1/s. For K conditions at once, the gain is roughly Π p_i^-1 / C(s, K).
- Our conditions have p of about 0.05-0.9 and pools of about 10-300.
- So exhaustive and guarantee-based methods (PCT, d-hitting families, DPOR, LDFI's hitting-set enumeration) are
  near break-even or worse for us, condition by condition.
- This is the depth analysis's result (O3) in general form.
- The exception is a condition stated as a **count** ("at most k of these n facts"), which any of several
  perturbations sets. There the pool shrinks to "any of the right kind", and the gain can be large. Several
  good-prefix conditions are counts (O1). This is the opening for the recommendation.

**(b) Splitting needs a level function.** Splitting from a base keeps the base's conditions and redraws the rest.
- If bases are chosen without a signal that correlates with harm, the expected P(good) per sibling equals a fresh
  run's. Any gain comes only from choosing bases that already hold some of the conditions.
- Go-Explore's novelty is not such a signal (O5).
- Any splitting or return-based method therefore stands or falls on its level function. In rare-event terms, this is
  the importance function.

**(c) Oracles shorten the conjunction.** A harm-based oracle needs every condition that makes a wrong inference
*observable* downstream. A local conformance oracle needs only the conditions that make the faulty branch's output
*differ* from the correct output.
- If that removes even 2-3 factors of 0.25-0.5, it is worth 4-60x, more than any generator change has measured
  (1.1-2x).
- It also removes the post-activation factor (0.2-0.6, O4).
- With 10^3-10^6 activations per detection (O2), it only has to detect a small fraction of activations.
- This is Track B. It is also why trace validation (section 4.6) is the runner-up.

---

## 3. Summary table

| technique | exploits | fits our bottleneck? | cost here | verdict |
|---|---|---|---|---|
| LDFI (Molly), adapted as support-margin descent | O1 (counts of support), O4 (state at activation), replay | partly: count-type conditions only | medium (~1-1.5k lines; hooks in `ScheduleDirector`) | **recommended prototype** |
| trace validation against the spec (CCF, Cirstea et al., MongoDB) | O2, 2(c) | yes, on the oracle side | medium-high; divergences | **runner-up**; best folded into Track B |
| model-guided testing (Mocket, SandTable, ModelFuzz) | would bypass O1 by enumeration | no at our scope (section 5) | high | not now; the spec serves Track B |
| PCT / PCTCP / trace-aware PCT / d-hitting families | rare orders | no: orders are moderately likely (O3, 2(a)) | low | no (already measured worse) |
| ByzzFuzz (round-based small-scope faults) | faults at round granularity | already ours (cuts, fates per slot) | - | nothing new |
| Mallory (Lamport-timeline coverage + RL) | causal features for O3's 38% | weak (O5) | medium | possibly later, as causal features |
| SAMC / FlyMC / DPOR / POS | redundancy of equivalent interleavings | weak (2(a)); exhaustive intractable | high | ideas only (symmetry) |
| rare-event splitting / cross-entropy / importance splitting | O4 | only with a level function (2(b)) | low-medium (Go-Explore exists) | depends on Tracks C/F |
| swarm, Go-Explore | | measured: negative or neutral | built | done |
| combinatorial (covering arrays) | t-way interactions | no: conditions are emergent, not parameters | - | no |
| targeted / directed greybox fuzzing (AFLGo, TPBT) | distance to target sites | fault-specific unless the targets are generic | low | only with Track C targets |

---

## 4. Techniques

### 4.1 Lineage-driven fault injection (LDFI)

- **Papers.**
  - P. Alvaro, J. Rosen, J. M. Hellerstein, "Lineage-driven Fault Injection", SIGMOD 2015 **[certain]**. The tool
    is Molly.
  - P. Alvaro, K. Andrus, C. Sanden, C. Rosenthal, A. Basiri, L. Hochstein, "Automating Failure Testing Research
    at Internet Scale", SoCC 2016 **[likely]**: LDFI at Netflix, with lineage from request tracing.
  - P. Alvaro and S. Tymon, "Abstracting the Geniuses Away from Failure Testing", ACM Queue 2017 **[likely]**
    (an essay).
- **Core idea.** Run the system without faults. Take the *lineage* (data provenance) of a good outcome: the set of
  alternative derivations that support it, each a set of message deliveries and states. Encode "every derivation is
  broken" as a boolean formula over fault events (message omissions, crashes) within a failure budget. Solve for
  minimal hitting sets with a SAT solver, inject one, and repeat with the new run's lineage. Either a run violates
  the property, or the hitting sets run out, which means the program tolerates every fault combination in the
  budget.
- **Claimed guarantees and evidence.** Completeness relative to a bounded failure model: crash and omission budgets
  up to an "end of finite failures" time, for programs written in Dedalus or traced. The search is pruned
  dramatically compared with enumerating all fault combinations. The paper found known bugs, e.g. in Kafka-style
  replication and in protocol models (2PC variants, I believe), with few executions. I am **unsure** of the exact
  case studies and figures. The setting is *fault tolerance* (an outcome survives omissions), not safety under
  asynchrony and competing coordinators.
- **Mapping onto our machinery.**
  - **The good outcome** is each protocol decision in a run, not the run's result:
    - a coordinator choosing the fast, medium or slow path and its deps;
    - an Accept or Commit quorum;
    - a recovery's decision from its BeginRecovery replies;
    - a wait being satisfied.
  - **Its support** is the replies the decider used, plus, for each reply, the earlier deliveries at that replica
    that shaped its content. For example, "T_L's PreAccept reached r before T_E's", which put T_L in T_E's deps at
    r or made r's vote slow; or "T_E's Accept reached r before the recovery's BeginRecovery", which made r report
    Accepted.
  - These facts are all observable from `DirectedNetwork.Listener` (`onSend`/`onDeliver`, with the call index),
    `ProtocolModel` (phase per message) and `LocalCommands` (state at the replica when it replied).
  - **A fault** is a *deferral*: deliver that request or reply only after the decision. In schedule terms it is a
    late part for one recipient, or a reordering at one replica. A plain drop is a special case.
  - **Replay:** the sibling is the parent's genome plus one keyed flip gene. Its prefix replays exactly up to the
    deferred delivery, and *the rest of the schedule keeps its genes*. Unlike `redraw` or Go-Explore's explore step,
    this keeps the conditions the parent already had after the flip point.
- **Why it might work here.**
  - It acts on the decision's *actual* support, not on planned footprints. Relations (the planned analogue,
    neutral, O5) were diluted by dead slots (O6) and could not see which nodes actually voted.
  - It moves monotonically towards *minimal knowledge*: fewer witnesses in the intersection, deps missing the other
    transaction, minorities reached. This is the paper's stated stress point and §1's goal.
  - It keeps the rest of the run. That fits O4: harm is decided by the state at activation, and a flip changes that
    state by one fact.
- **Why it might not.**
  - By 2(a), enumerating single flips over a support of s ≈ 10-20 facts beats the generator only for conditions
    rarer than 1/s, or for count-type conditions.
  - Order conditions with P(gen) ≈ 0.3 gain nothing.
  - Configuration conditions (a full electorate) are untouched.
  - In the implementation, a coordinator waits for its threshold. Deferring one reply often just *substitutes*
    another (the next reply to arrive) rather than lowering the margin, unless the round's other recipients are also
    late. Section 6.2 handles this by descending until a margin actually drops, and by counting void flips.
- **Cost.** Medium; see section 6. The search loop resembles `GoExplore`. The new parts are lineage extraction and a
  "hold until decision" mechanism in the director.

### 4.2 Model-guided testing (Mocket, SandTable, ModelFuzz; related: MongoDB's model-based test generation, Modelator)

- **Papers.**
  - **Mocket:** D. Wang, W. Dou, Y. Gao, C. Wu, J. Wei, T. Huang, "Model Checking Guided Testing for Distributed
    Systems", EuroSys 2023 **[likely]**.
    - TLC explores the TLA+ spec's state graph, and test cases are paths chosen to cover edges.
    - Annotations map spec actions and variables to code.
    - At run time the system is driven along a path by intercepting the corresponding events, and the
      implementation's variables are checked against the spec's states at each step.
    - It found new bugs in Raft implementations and ZooKeeper, I believe **[unsure about which systems]**.
  - **SandTable:** R. Tang, X. Sun, Y. Huang, Y. Wei, L. Ouyang, X. Ma, "SandTable: Scalable Distributed System
    Model Checking with Specification-Level State Exploration", EuroSys 2024 **[likely]**.
    - It explores at the specification level, where checking is cheap, then replays the interesting spec traces on
      the implementation in a controlled environment, with conformance checking.
    - It reported bugs in several Raft-family systems **[unsure about the details]**.
  - **ModelFuzz:** "Model-guided fuzzing of distributed systems", arXiv 2024 **[unsure about authors and venue; I
    believe B. K. Ozkan and R. Majumdar's groups]**.
    - It greybox-fuzzes the implementation's schedules.
    - Coverage feedback is the set of *abstract TLA+ states* reached, computed by mapping implementation traces to
      spec states.
  - A. J. J. Davis, M. Hirschhorn, J. Schvimer, "eXtreme Modelling in Practice", VLDB 2020 **[likely]**. MongoDB
    tried two things:
    - trace-checking the server against TLA+ specs, abandoned as too costly to map;
    - generating test cases from a spec for a small, well-defined component (operational transformation in the
      mobile SDK), which succeeded.
  - Modelator (Informal Systems, TLA+/Apalache model-based testing for Tendermint) **[unsure; a tool, not a paper]**.
- **Core idea.** The spec is small and exhaustively checkable. Enumerate its behaviours, or a coverage-driven subset,
  and force the implementation through them. Each test is then a *witness* of an abstract scenario, including rare
  conjunctions, and the implementation's state can be checked against the spec at every step.
- **Guarantees and evidence.** The papers claim coverage of the spec's state graph, or of its edges. Bugs are found
  where the implementation diverges from the spec or where the spec's scenario exposes an implementation fault.
  The approach depends on a spec at roughly the implementation's granularity, and on small scope.
- **Mapping onto our machinery.** The schedule director with explicit waves (`Schedule.Wave`: per-node requests,
  replies, timeouts, slow marks, at positions of their own) is the right target for abstract traces. Section 5.2
  lists what the mapping needs.
- **Why it would address the bottleneck.** It replaces sampling of a product (O1) by enumeration of abstract
  scenarios. If the harmful states were among ~10^5 enumerable abstract decision states, each run once at ~1 ms,
  this would beat 10^-5 per run.
- **Why it does not, now.**
  - Measured (section 5.3): at N=3, with two conflicting transactions, one shard and fixed coordinators, the spec
    without recovery has 2.7e5 states. With at most one recovery per (process, transaction) it passes 6.5e5 states
    by depth 14 after a minute, with the queue growing.
  - Our faults need N=5: full electorates, and fast quorum ≠ quorum. At N=3 with E=F=1 the fast and slow quorums are
    both 2, so the medium-path and "exactly k fast votes" distinctions collapse.
  - Random simulation of the spec (~250 traces/s) is *slower* than our implementation runs (~1,000/s).
  - Apalache (symbolic, target-directed) is not installed.
  - The impl ⊃ model divergences (section 5.1) would make many traces non-enactable or silently off-trace.
- **Cost.** High: the trace-to-schedule mapping, director-initiated recoveries (Track A2), handling of unmodelled
  messages, and conformance at every step.

### 4.3 Guarantee-based randomised ordering (PCT family, ByzzFuzz)

- **Papers.**
  - S. Burckhardt, P. Kothari, M. Musuvathi, S. Nagarakatte, "A Randomized Scheduler with Probabilistic Guarantees
    of Finding Bugs" (PCT), ASPLOS 2010 **[certain]**. A bug of depth d is found with probability at least
    1/(n·k^(d-1)), for n threads and k steps.
  - B. K. Ozkan, R. Majumdar, F. Niksic, M. T. Befrouei, G. Weissenbacher, "Randomized Testing of Distributed
    Systems with Probabilistic Guarantees" (PCTCP), OOPSLA 2018 **[likely]**. This adapts PCT to message passing
    via chain partitions of the happens-before order. The bound depends on the number of chains and on depth.
  - B. K. Ozkan, R. Majumdar, S. Oraee, "Trace Aware Random Testing for Distributed Systems", OOPSLA 2019
    **[likely]**. It samples only orders between communicating (dependent) events, for a better bound and better
    empirical results. I am unsure of the exact construction.
  - D. Chistikov, R. Majumdar, F. Niksic, "Hitting Families of Schedules for Asynchronous Programs", CAV 2016
    **[likely]**.
  - L. N. Winter, F. Buse, D. de Graaf, K. von Gleissenthall, B. K. Ozkan, "Randomized Testing of Byzantine Fault
    Tolerant Algorithms" (ByzzFuzz), OOPSLA 2023 **[likely]**. It injects round-based network partitions and
    small-scope message corruptions; bugs needed few faulty rounds.
- **Mapping.** Our priorities and windows are PCT-like; the depth analysis built a "naive PCT-like model". ByzzFuzz's
  round-based faults are our per-slot cuts and fates.
- **Verdict.** These are worst-case guarantees for *rare* orders. Ours are moderately likely (O3), and uniform
  positions already give each needed order 0.05-0.3, far above 1/k^(d-1) for k ≈ 100.
  - Measured: PCT-like scored worse than uniform, and windows (bursty orders) hurt at 600s.
  - Trace-aware sampling's idea (sample only orders between interacting events) is already approximated by our
    per-flow chains. It cannot see the 38% of pairs that share no node.
  - No prototype.

### 4.4 Coverage-guided fuzzing of distributed systems (Mallory; also stateful greybox fuzzing)

- **Papers.**
  - R. Meng, G. Pîrlea, A. Roychoudhury, I. Sergey, "Greybox Fuzzing of Distributed Systems" (Mallory), CCS 2023
    **[likely]**.
    - Its coverage is Lamport-timeline abstractions: happens-before summaries of events across nodes.
    - It chooses fault actions (crashes, partitions, at Jepsen granularity) by reinforcement learning
      (Q-learning).
    - It reported new bugs in Raft-family and other systems, against Jepsen-style random testing **[unsure about
      the figures]**.
  - J. Ba, M. Böhme, Z. Mirzamomen, A. Roychoudhury, "Stateful Greybox Fuzzing" (SGFuzz), USENIX Security 2022
    **[likely]**. It uses state-variable coverage.
  - Controlled concurrency testing with learning: S. Mukherjee, P. Deligiannis, A. Biswas, A. Lal, "Learning-Based
    Controlled Concurrency Testing", OOPSLA 2020 **[likely]**. A Q-learning scheduler over state abstractions.
- **Mapping.** `GuidedSearch` with `ArrivalFeatures` is the same design with per-node features. Mallory's timelines
  are *causal* features, which our handover proposed (next step 2) and never built.
- **Verdict.** Per-node features diluted, and state features were neutral (O5). Causal features could see the 38% of
  pairs that share no node.
  - But novelty is the wrong signal for a conjunction of common conditions: by 2(b), every partial conjunction is
    "novel" with many unrelated ones.
  - Worth a cheap admission-rate check later, not a prototype.

### 4.5 Semantics-aware model checking and state reduction (SAMC, FlyMC, DPOR, POS)

- **Papers.**
  - T. Leesatapornwongsa, M. Hao, P. Joshi, J. F. Lukman, H. S. Gunawi, "SAMC: Semantic-Aware Model Checking for
    Fast Discovery of Deep Bugs in Cloud Systems", OSDI 2014 **[certain]**.
    - White-box reductions: local message independence, crash and reboot symmetry, message-type independence.
    - It reached deep bugs involving several crashes and reboots in ZooKeeper, Hadoop and Cassandra, orders of
      magnitude faster than DPOR baselines.
  - J. F. Lukman et al. (Gunawi's group), "FlyMC: Highly Scalable Testing of Complex Interleavings in Distributed
    Systems", EuroSys 2019 **[likely]**. State symmetry, event independence, and parallel flips.
  - C. Flanagan, P. Godefroid, "Dynamic Partial-Order Reduction for Model Checking Software", POPL 2005
    **[certain]**.
  - P. Abdulla, S. Aronis, B. Jonsson, K. Sagonas, "Optimal Dynamic Partial Order Reduction", POPL 2014
    **[certain]**.
  - X. Yuan, J. Yang, R. Gu, "Partial Order Aware Concurrency Sampling", CAV 2018 **[likely]**: random sampling
    closer to uniform over partial orders.
  - M. Emmi, S. Qadeer, Z. Rakamarić, "Delay-Bounded Scheduling", POPL 2011 **[certain]**.
  - Also of the same family:
    - MoDist (J. Yang et al., NSDI 2009) **[likely]**;
    - CrystalBall (M. Yabandeh, N. Knežević, D. Kostić, V. Kunčak, NSDI 2009) **[likely]**, which explores
      consequences from live states;
    - FATE/DESTINI (H. S. Gunawi et al., NSDI 2011) **[likely]**;
    - PreFail (P. Joshi, H. S. Gunawi, K. Sen, OOPSLA 2011) **[likely]**.
- **Mapping.**
  - Our simulation is deterministic and single-threaded, so a stateless model checker over `DirectedSimulation`'s
    choices is possible in principle.
  - DPOR's dependency relation: deliveries at different nodes commute unless causally linked.
  - Node symmetry: relabel by role, as `ActivationState` and `Contrast` already do.
- **Verdict.**
  - Exhaustive exploration of the implementation at N=5, 2 transactions and recoveries is far larger than the spec's
    state space, which TLC already cannot exhaust at N=3.
  - Bounded variants (delay bounding) enumerate products, and per 2(a) lose to sampling for moderately likely
    conditions.
  - The one transferable idea is **redundancy removal**. If many of our runs are equivalent up to commuting
    deliveries or node symmetry, sampling partial orders rather than positions (POS) would raise distinct
    scenarios per CPU-second. That is unmeasured: one could count distinct `ActivationState`s under relabelling per
    1,000 runs.
  - No prototype.

### 4.6 Trace validation against a specification (CCF; Cirstea et al.; MongoDB)

- **Papers.**
  - H. Howard, M. A. Kuppe, E. Ashton, A. Chamayou, N. Crooks, "Smart Casual Verification of CCF's Distributed
    Consensus and Consistency Protocols", NSDI 2025 **[likely]**.
    - TLA+ specs of CCF's consensus and client consistency.
    - Implementation traces from tests are validated by TLC as behaviours of the spec, with the spec's
      nondeterminism resolved by search.
    - It found real bugs, and divergences between spec and code.
  - H. Cirstea, M. A. Kuppe, B. Loillier, S. Merz, "Validating Traces of Distributed Programs Against TLA+
    Specifications", 2024 **[unsure about venue: arXiv, possibly a 2024 conference]**. A general method for
    partial traces: missing variables are inferred by TLC.
  - Davis et al., VLDB 2020, above: trace checking was too costly for the MongoDB server.
  - Runtime verification generally (Havelund, Roşu, et al.) **[certain that the field exists; no specific claim
    cited]**.
- **Core idea.** Log the implementation's events at the spec's granularity, map them to spec actions, and check
  that each step is allowed by the spec from the current abstract state. A deviation is reported when it happens,
  whether or not it is harmful.
- **Mapping.**
  - `ProtocolModel` already reconstructs per-(TxnId, ballot, phase) state from packets.
  - `LocalCommands` gives replica state.
  - The spec's operators are executable definitions of the replica computations: `PreAcceptComputations`,
    `RecoverComputations` (S, W, WP, rejects), and the case split of `HandleRecoverOK` / `HandlePostWaiting`.
- **Why it addresses the bottleneck.** It acts on O2 and 2(c) directly. This is the largest lever our data shows.
- **Why it is the runner-up and not the prototype.** See section 6.5.

### 4.7 Rare-event simulation: splitting, cross-entropy, importance splitting

- **Papers.**
  - H. Kahn, T. E. Harris, "Estimation of particle transmission by random sampling", 1951 **[likely]**.
  - M. Villén-Altamirano, J. Villén-Altamirano, RESTART, 1991 **[likely]**.
  - P. Glasserman, P. Heidelberger, P. Shahabuddin, T. Zajic, "Multilevel Splitting for Estimating Rare Event
    Probabilities", Operations Research 1999 **[likely]**.
  - F. Cérou, A. Guyader, "Adaptive Multilevel Splitting for Rare Event Analysis", Stochastic Analysis and
    Applications 2007 **[likely]**.
  - R. Y. Rubinstein, the cross-entropy method (EJOR 1997; book with D. Kroese, 2004) **[likely]**.
  - C. Jégourel, A. Legay, S. Sedwards, importance splitting and cross-entropy importance sampling for statistical
    model checking, CAV 2012 and CAV 2013 **[likely, but unsure which title is which]**.
  - Go-Explore: A. Ecoffet, J. Huizinga, J. Lehman, K. O. Stanley, J. Clune, "First return, then explore", Nature
    2021 **[certain]**.
- **Core idea.** Multiply trajectories that reach intermediate levels of an importance function. Or, in
  cross-entropy, tilt the sampling distribution towards the elite fraction under a score, iterating levels.
  Efficiency depends almost entirely on the importance function. The optimal one is P(reach target | state).
- **Mapping.** `GoExplore`, `Genome.redraw` and `Cells` exist. The generator's parameters are a natural
  cross-entropy family.
- **Verdict.** Per 2(b), this is the right framework, and the only question is the level function. A fault-agnostic
  level function has to come from the protocol's arguments:
  - Track C's proof cases at their boundaries;
  - the support margins of section 6, which are such a function.

  The recommendation can be read as a rare-event method with a protocol-derived importance function, using local
  moves (flips) rather than redraws.

### 4.8 Others considered briefly

- **Swarm testing** (A. Groce, C. Zhang, E. Eide, Y. Chen, J. Regehr, ISSTA 2012 **[certain]**): measured, not
  adopted (O5).
- **Combinatorial interaction testing** (D. R. Kuhn, D. R. Wallace, A. M. Gallo, "Software Fault Interactions and
  Implications for Software Testing", IEEE TSE 2004 **[certain]**: faults involve ≤6-way interactions).
  - Covering arrays guarantee all t-way combinations of *input parameters*.
  - Our conditions are emergent run states, and only the configuration ones are parameters.
  - Random sampling is within a log factor of covering arrays anyway.
  - Possibly useful for configuration factors (electorate × rf × TxnId order × privilege). Small gain.
- **Targeted property-based testing** (A. Löscher, K. Sagonas, ISSTA 2017 **[likely]**) and **directed greybox
  fuzzing** (M. Böhme et al., AFLGo, CCS 2017 **[certain]**). Both need a utility or distance function. Aimed at
  fault sites, that is steering; aimed at generic proof-case targets (Track C), it is section 4.7 again.
- **Jepsen / Elle** (K. Kingsbury, P. Alvaro, "Elle: Inferring Isolation Anomalies from Experimental Observations",
  VLDB 2021 **[likely]**) and **FoundationDB's simulation** (J. Zhou et al., SIGMOD 2021 **[certain]**). These are
  history-based oracles and deterministic simulation: what we already do. Elle-style anomaly inference is a
  harm-based oracle, so it does not touch O2.
- **CrashTuner** (J. Lu et al., SOSP 2019 **[likely]**): crash points at accesses to meta-information. For us, the
  analogue is crash or slow points adjacent to the state updates a decision reads. LDFI subsumes it for our setting.
- **Twins** (S. Bano et al., BFT robustness testing, ~2021-2022 **[unsure about venue]**): Byzantine
  equivocation. Out of scope.

---

## 5. The TLA+ spec: granularity, mapping, tractable scope

### 5.1 Granularity against the implementation's messages

The spec (`AccordSpec.tla`, about 1,000 lines, by A. Siret) is an asynchronous message-set model. `msgs` is a set:
messages are removed on receipt, never duplicated, and may stay forever, which stands for loss. There are no crash
actions (a process just stops stepping) and no timeouts.

| spec action | implementation | match |
|---|---|---|
| `Submit`, `HandleSubmit` (coordinator self-PreAccept) | client request, coordinator's `PreAccept` to itself | close (self-messages bypass `DirectedNetwork`, as noted in `ProtocolModel`) |
| `HandlePreAccept` → `PreAcceptOK(tq, Dq)` | `PreAccept` / `PreAcceptOk` | close. Spec: `t = max(conflict ts)+1`; impl: HLC-based. Only relative orders map |
| `HandlePreAcceptOK(s,p,id)`: consumes **all** replies present; fast if a fast quorum agrees on t0, else Accept at ballot 0 | coordinator's decision once its tracker reaches a threshold, or a slow mark | the quorum is "whatever has arrived when the action fires". Our director gets this by delaying and marking replies slow, not by choosing the moment |
| `FastAccept` / `FastAcceptOK` (shard coordinators' pre-commit) | none: one coordinator coordinates all shards | unmapped; a self-step in single-shard scope |
| `HandleAccept` / `HandleAcceptOK`: medium path (`ts = t0` → `Commit`+`Stable` with `DPlus`) or slow (`Commit`, `CommitOK` quorum, then `Stable`) | `Accept` / `AcceptReply`; medium path; `Commit` / `Stable` | close in structure. The impl merges Commit+Stable; the spec has a `CommitOK` round on the slow path that the impl may not |
| `StartRecover(s,p,id)`: any process that has seen id, capped per (process, id) | recovery via the progress log (Home) only today | needs director-initiated starts (Track A2) |
| `HandleRecover` → `RecoverOK(abal, txq, tq, depq, DPlus, phase, reject, W, WP)` | `BeginRecovery` / `RecoverOk` (rejects, earlier/later wait sets) | close in content. The spec's `RecoverComputations` is the reference for Track B's reply rules |
| `HandleRecoverOK` (cases: stable, committed, accepted, init coordinator in quorum → Nop, the fast-quorum test on PreAccepted reports, rejects / WP → Nop, else wait) | recovery coordinator's decision tree | close; the case split is Track C's enumeration |
| `HandlePostWaiting` (cases 1-3, reading **the recovering process's own local state** of W's transactions) | `RecoverAwait` fan-out to replicas, waits, re-recovery | **coarser**: the impl waits by messages (aux rounds); the spec by local inspection |
| `StartExecute`, `HandleRead`, `HandleReadOk`, `HandleApply` | Read/Stable-then-read, Apply | a sketch (conformance-plan item 10) |
| (absent) | Waiting fetches (CheckStatus, FetchData), Inform/durability, client polls, invalidation (`BeginInvalidation`), progress log, epochs | unmodelled |

**Divergences that matter for using the spec** (`notes/conformance-plan.md`, items 1-10):
- impl ⊃ model, so these would show up as off-trace steps or false positives:
  - conflicts derived from payload keys (1);
  - the recovery restart rule (2);
  - a Commit applied above `bal` (4);
  - partial replication (3b);
  - per-key deps (8);
  - epochs (9).
- model ⊃ impl: phase-trumps-ballot (3). The impl refuses Accepts after Commit, which the spec allows.
- Not modelled: TrackStable (unstable dep flags), fast-path electorates smaller than the shard, and privileged
  coordination as an *option*. The spec's `InitPartitionCoordsSubsetQ` always requires the coordinator's own reply
  in the PreAccept quorum, and recovery's "init coordinator in quorum" case always applies. Several `TUNED` faults
  live in exactly these features.
- The local copy also lags the notes (Decision 4).

### 5.2 What an abstract trace would need in order to be mapped onto our schedules

1. **Bindings.**
   - `Proc` to node ids, with roles.
   - `Id` to TxnIds. `initTimestamp` order becomes TxnId order, and `ConflictPairs` must be realised by keys.
   - `initCoord` to the coordinators.
   - `E`/`F` to the shard's electorate and rf. Our `-electorates` shrink electorates, which the spec cannot
     express.
2. **Each `Handle<Request>(m)` step** maps to delivering the corresponding request to one node: a `Schedule.Wave`
   with `requests={node}` at the step's index.
3. **Each coordinator aggregate step** (`HandlePreAcceptOK`, `HandleAcceptOK`, `HandleRecoverOK`, ...) maps to: the
   spec's reply set delivered, every other reply of the round deferred (`Wave.replies` / late), and, if the
   implementation would otherwise keep waiting, a slow mark (`Wave.slow`) or timeout (`Wave.timeouts`). Whether
   the implementation decides *exactly then* has to be checked. It may already have decided on fewer replies
   (e.g. a fast quorum reached earlier).
4. **`StartRecover(s,p,id)`** maps to a recovery begun at node p at that position (Track A2), and its ballot order
   to the implementation's ballots.
5. **Unmodelled implementation messages** (RecoverAwait, CheckStatus, Inform, polls, Waiting fetches) need a neutral
   policy, e.g. delivered at once when they are a prerequisite, otherwise deferred. They also need a stopping rule.
   These are the same "unscheduled" flows Track A3 removes.
6. **A per-step conformance check** (the implementation's reply contents and decision against the spec's) is
   required, or a divergent run silently leaves the trace. That check *is* trace validation (section 4.6). The
   scheme is therefore at least as costly as the runner-up, plus the driver.
7. **Timestamps.** The spec's integer `t` and the implementation's HLCs differ. Only comparisons with the other
   transactions' t0 and executeAt can be mapped, so the spec state must be abstracted to those orders before
   comparison.

### 5.3 Tractable scope (TLC runs; scratch in `/tmp/D-tlc`, `nice`, 1 worker)

Configuration: one shard, `Proc={1,2,3}`, `F=E=1`, two conflicting transactions (t0 = 0, 1). I wrapped the spec
without modifying it: `Core.tla` drops the four execution actions and constrains each transaction's coordinator to a
fixed process.

| run | result | CPU |
|---|---|---|
| full spec (with execution), no recovery, coordinators free, BFS | >2.1M distinct states at depth 21 when stopped; queue 0.77M and growing | 200 s |
| `Core`, no recovery (`NumberOfRecoveryAttempts = 0`), BFS | **complete: 267,947 distinct states, depth 27**, no violation | 30 s |
| `Core`, ≤1 recovery per (process, id) (up to 6 recoveries), BFS | 650k distinct states at depth 14 after 60 s, queue 467k and growing; not finished. Probably ≥10^8 | 66 s + 45 s |
| `Core` with recovery, `-simulate` (random traces, depth ≤80) | 3,000 traces, mean length 40, in ~12 s: **~250 traces/s** | 12 s |

Reading:
- **Exhaustive exploration is feasible only without recovery, or with recovery capped to one or two in total, at
  N=3.** That is exactly where our faults do *not* live: they need recoveries of both transactions, N=5, full
  electorates, and the medium path, which at N=3 with E=F=1 coincides with the fast quorum.
- N=5 (F=2, E=1, or F=E=1) multiplies the per-message branching. I did not run it: N=3 already settles the question.
- **Target-directed search** (BFS for the shortest trace to a proof-boundary predicate, stated as a violated
  invariant) would work for shallow targets (depth ≤15 within minutes). Our harmful states are at depth ~25-40
  (two coordinations, a partial PreAccept, recoveries, a decision).
- **Random simulation of the spec is 4x slower per trace than our implementation runs.** So the spec is not a cheaper
  sampler either.
- A symbolic checker (Apalache, bounded SMT) could make target-directed trace synthesis feasible. It is not installed,
  and mapping costs (5.2) would remain.

**Conclusion on model-guided testing.** Not as a generator, at our scope and with our tools. The spec's value now
is as an **executable reference** for Track B's local rules: `PreAcceptComputations`, `RecoverComputations`'s S, W
and WP, `HandleRecoverOK`'s case split and `HandlePostWaiting`'s cases. Transcribed, these are Java predicates over
`ProtocolModel` / `LocalCommands` state. It is also an **enumeration of proof cases** for Track C (the
`HandleRecoverOK` / `HandlePostWaiting` branches). Trace validation of sampled runs with TLC is the runner-up use
(section 6.5).

---

## 6. Recommendation: lineage-driven counterfactual siblings ("support-margin descent")

### 6.1 Idea

For each decision a run takes, compute its *support*: the replies it used, and the facts at those replicas that
shaped them. Its *margins* are how far the support is above what the protocol's correctness argument needs:
- replies above the threshold;
- fast votes above the fast quorum;
- witnesses of a conflicting transaction in the intersection with the deciding quorum (e.g. replicas in the
  recovery quorum that saw the other transaction's PreAccept or Accept first).

A sibling run is the parent's genome plus **one flip**: one support fact of one decision with a positive margin is
deferred until after that decision. The prefix replays exactly, and every other gene keeps its meaning.

Siblings whose margins dropped become parents in turn, up to a depth limit. The descent therefore walks each
decision towards minimal knowledge: the intersection at its minimum, a minority reached, the other transaction absent
from deps. That is the stress point named in PLAN §1, and the shape of several good-prefix conditions (O1: counts of
votes, deps missing the other transaction at 1-2 nodes, a recovery meeting a minority-reached coordination).

Why this might pass where relations and stances did not:
1. It acts on what happened, not on planned slots, so there are no dead genes (O6).
2. It keeps the parent's other conditions instead of redrawing them (O4, 2(b)). The margin is a generic level
   function.
3. Count-type conditions are hit by *any* flip of the right kind, so the pool argument of 2(a) does not apply to
   them.

Expected gain, honestly: if 2-3 of a fault's conditions are count-type, with pass rates of about 0.25-0.5 under the
generator, and descent sets them with probability near 1 in ~3-6 siblings, the good-prefix rate per CPU-second gains
about 2-5x. Order conditions (p ≈ 0.3) and configuration conditions gain nothing. This is a modest bet. Step 0
decides whether it is worth building.

### 6.2 Design sketch (classes and hooks)

- **`Lineage`** (new, package `directed`; a `DirectedNetwork.Listener`, also registered as a `ProtocolModel` client):
  - Records each request's and reply's delivery with its call index, flow label (from `Parts` / `ScheduleContext`),
    round kind, recipient and nth.
  - Identifies **decisions**: for a flow's round, the first `onSend` of its next phase (or of a recovery's Accept /
    Commit, or of a wait's completion) from the flow's node. Its support is the replies of the round delivered
    before that call.
  - For each supporting reply from replica r, records the **shaping facts**: deliveries at r, before r's request,
    of rounds of any conflicting transaction (same keys) and of the same transaction's other flows. `LocalCommands`
    gives r's status and deps when it replied, so a fact is kept only if it changed what r reported (e.g. the other
    TxnId is in deps, or the status was Accepted).
  - Computes margins per decision: `|support| − threshold` (quorum, fast quorum or electorate, from the shard), and
    per conflicting transaction `|witnesses in support| − 0`. All are generic protocol quantities.
  - Cost: per-delivery bookkeeping, as `ArrivalFeatures` has (~5-10%).
- **A flip gene** (`Genome`, lineage element `l<flowLabel>/<roundKind>/<nth>/<node>:<kind>`, keyed per principle 4,
  not positional). Kind `DEFER_REPLY` defers r's reply to the decider. Kind `DEFER_AT(<otherFlow>/<round>)` delivers
  the other round's request at r only after this round's request at r.
  - Applied by the schedule director as a **hold**: a predicate consulted in `ScheduleDirector.decide` before a
    message proceeds. A held message waits until its release event: the decider's next round sent, or the named
    request delivered.
  - It is work-conserving: if nothing else can proceed, the hold is released and counted as `void`.
  - The text form and `DirectedBurnTest`'s reproducibility checks are extended as for `r<call>:<seed>`.
  - This touches the schedule package, which Track A owns: build it after A1-A3 land, or as a narrow hook agreed with
    Track A (one `holds` set and one check in `decide`).
- **`LineageSearch implements Search`** (beside `GoExplore`, mode `lineage` in FaultBench and ParallelBench):
  - fresh runs with chance `-lineage-fresh P` (default 0.3);
  - otherwise take a parent from a queue of runs with positive-margin decisions. Selection weights:
    - fewer siblings already tried;
    - smaller remaining minimum margin (closer to the boundary);
    - depth ≤ `-lineage-depth` (default 4).
  - From the parent, pick one decision and one flip, uniformly over positive-margin decisions and then over that
    decision's facts. Enumeration is not used, by 2(a).
  - A sibling joins the queue if some margin dropped. If its flip was void or substituted (the decider used another
    reply instead), that is counted, and the sibling is not queued unless the margin dropped.
  - Every run is checked by the oracles as usual, and attribution is unchanged.
- **Diagnostics:** `Inventory`-style counts of flips drawn, enacted, void and substituted, and margin-0 decisions
  reached per CPU-second, broken down by decision kind.

### 6.3 Step 0: go/no-go before building the search (about 1 CPU-hour; uses existing tools plus `Lineage` only)

Add the margins at all decisions before the first activation to `ActivationState`, as `at:` features such as
`margin:TE.r1.BEGIN_RECOVERY/witness(TL)=0`. Then re-run `PrefixContrast` on `bench/prefix2`'s configurations
(100k runs per configuration, 1 job) and compare good with bad prefixes.

- **Go** if, for at least two hard faults, good prefixes are markedly enriched for some margin being 0 or 1 (e.g.
  ≥80% of good prefixes against ≤30% of bad ones), *and* that margin is a count that descent can set.
- **No-go** if margins are already minimal in most bad prefixes (the generator's cuts by shape may already produce
  them), or if good prefixes are not enriched. Then the gain is ≤1.5x and the prototype should not be built.
- This uses known faults for evaluation only, never in the search.

### 6.4 Measurement plan (adoption rule, PLAN §5)

Mechanism level (screening). Siblings of one parent are correlated: count **distinct root lineages** (clusters), not
runs, and report both.

1. **Track F's good-prefix yardstick:** per CPU-second, the rate of runs reaching k of each fault's good-prefix
   conditions. The comparison is `lineage` against `directed` (fresh runs). The configurations are the 9 hard
   `TUNED` ones plus `@unseen`, at 0.1 CPU-hour per configuration per arm, so ~1 CPU-hour per arm and ~2 in all.
   At the counts `PrefixContrast` sees (hundreds of runs at k = 4-6 of ~10 conditions per 100k), this resolves 1.5x.
2. **`Contrast` target links per CPU-second** (the rule's measure): ≥1.5x on ≥2 faults, clustered by root. There are
   50k runs' worth of CPU per configuration per arm, as before (~0.02 CPU-hour each), so ~0.5 CPU-hour per arm with
   repeats.
3. **Activation rates:** no fault below 0.8x (from the same runs).
4. **Controls:** all 8, `lineage` mode, 2 x 120s, `-liveness-detects true`, clean with no inconclusive runs (~0.5
   CPU-hour). Holds can stall flows, so this matters.
5. **Quick no-regression run:** the four quick `TUNED` faults, 4 x 120s (~0.5 CPU-hour).

Detection level (only if 1-2 pass), for the stacked run: FaultBench 8 x 600s, `lineage` against base2 (exists) on
the hard configurations, `@unseen` and Track E's `@heldout2`.
- That is ~1.33 CPU-hours per configuration, ~20-25 CPU-hours for the arm.
- Power: at ~4 detections per CPU-hour, it resolves ~2x pooled over faults, not per fault (O7).

Total before the large run: ~4-5 CPU-hours.

### 6.5 Risks

- **Null result.** If good prefixes' count conditions are already near their minimum under cuts by shape, step 0
  says so. Most generator mechanisms so far measured 1.1-2x (O5).
- **Substitution.** Because implementation coordinators wait for thresholds, many flips just bring in the next reply
  instead of lowering the margin. Mitigations: count substitutions; prefer flips at rounds whose other recipients
  are late or dropped; or pair the flip with the round's slow mark (as `Wave.slow` does).
- **Correlated siblings inflate counts.** Cluster by root (above).
- **Holds versus work conservation.** A hold whose release event never happens has to be released, which yields void
  flips. This needs a liveness check on controls.
- **Interference with Track A.** It changes the schedule package. Sequence it after A1-A3, or agree the hook first.
  After A, lineage over fully scheduled flows is cleaner (no unscheduled recoveries).
- **Generality.** Margins are protocol-generic, but the decision catalogue (which rounds count as decisions, which
  thresholds) is protocol knowledge. Judge on `@unseen` and `@heldout2` with nothing rewarded at their sites (there
  are no rewards at all here).
- **It does not touch configuration conditions** (a full electorate) or order conditions with p ≈ 0.3. Those stay
  multiplicative.

### 6.6 Runner-up: trace validation against the spec (CCF-style), and why it lost

It attacks the largest gap (O2, 2(c)). A prototype would export each run's packet-level trace (via `ProtocolModel`)
as a TLA+ trace module and let TLC check that it is a behaviour of `AccordSpec`, with refinements for the known
divergences. It lost for three reasons:
1. **It duplicates Track B**, which is building the same check as local rules from the pseudocode, with permitted
   divergences.
2. **The spec diverges from the implementation** on exactly the features where several `TUNED` faults live:
   privilege as an option, electorates, TrackStable, medium-path details, phase-trumps-ballot, Commit above `bal`,
   the restart rule, message-based waits. The local copy also lags its own notes, so false positives would dominate
   at first.
3. **TLC per trace costs seconds**, against 1 ms per run, so it works only on samples.

Recommended instead, as inputs to Track B (no new prototype):
- transcribe the spec's operators (5.3) as the reference for B's rules;
- later, run TLC trace validation on ~1 in 10^4 runs (activated runs first) as an independent completeness check of
  B's rule set. Every disagreement is either a missing rule or a divergence to record.

Third place: **model-guided testing** is ruled out by the measured state space (5.3). **Causal-feature guided
search** (Mallory) would cost little, but novelty is the wrong signal (2(b)).

---

## Results

- TLC state-space measurements: section 5.3. Scratch files in `/tmp/D-tlc/{a,b}` (outside the repository): the
  wrapper `Core.tla`/`CoreRec.tla` and configurations. No bench directories were created, and no code was changed.
- No Fingerprint change (no code changed).

## Requests

- **R1 (2026-11-19): the full step-0 run.** See "Step 0, request R1" at the end: script, configurations, ~2 CPU-hours,
  and the decision rule.

## Open questions

1. Does the coordinator want step 0 done by this track (a small code change, outside the schedule package), or
   folded into Track F's yardstick work, which needs the same per-prefix conditions?
2. Should Track B transcribe `RecoverComputations` and `HandleRecoverOK`'s case split from the TLA+ spec (precise
   and executable, but lagging) or from the latest pseudocode (current)? I suggest the pseudocode, with the spec as a
   cross-check, after updating the spec submodule to the version the notes describe, if the authors have it.
3. Redundancy (4.5): what fraction of runs are equivalent up to node relabelling and commuting deliveries? It is
   cheap to measure from `ActivationState`, and it would bound what POS-style sampling could gain.

---

## Step 0 (2026-11-19): decision margins at the first activation, and the go/no-go

### What was built (package `directed`, nothing in `schedule`)

- **`DecisionMargins`** (new) is a passive `DirectedNetwork.Listener`, registered right after `ProtocolModel`, which it
  consults.
  - **Rounds and decisions.** A round is one phase of one transaction at one ballot, sent by one node. It is opened
    for PreAccept, Accept, NotAccept, BeginRecovery and BeginInvalidation. Its decision is taken when the same node
    next sends a request of that transaction for another (ballot, phase). A BeginRecovery round is also closed by an
    await (a request of phase `OTHER`).
  - **Support.** The ok replies delivered before the decision, plus the sender itself if it is a replica. The
    sender's own processing is unseen by the network, so it is assumed ok, and for PreAccept a fast vote if the
    sender is in the electorate.
  - **Witnesses.** Per support replica, what it had received of each transaction when the round's request reached
    it. A node also "knows" what it sends. The levels are saw (any round), accepted (an Accept) and committed (a
    Commit, Read or Apply).
  - **Margins per decision.** For a transaction with several shards, each is the least over its shards:
    - `q`: support minus the quorum (the recovery quorum for BeginRecovery);
    - `fast`: fast votes minus the fast quorum;
    - `saw(o)`, `acc(o)`, `com(o)`: witnesses of each other transaction, at each level;
    - `sawx(o)`: the witnesses minus the least intersection the sizes force;
    - for recoveries: `ownfast` / `ownfastx` (support replicas that cast a fast vote for the transaction itself, and
      that count's excess over the least intersection), and `ownacc`.
  - **Open rounds** (in flight, or abandoned by a crashed or preempted coordinator): `reached` and `reachx` (reached
    minus the quorum, so below 0 means a minority was reached).
  - **API.** `decisions()` gives `Decision` records. `features(label, model)` gives feature strings:
    - `m:<txn>.<ballot>:<PHASE>[-><NEXT>] <quantity>=<bucket>` per decision, also with `decided` as its presence;
    - `o:<txn>.<ballot>:<PHASE> reached=, reachx=` per open round, also with `open`;
    - `M:<kind> ...` summaries.

    Margins are bucketed `<0, 0, 1, 2+`; counts `0, 1, 2, 3+`.
- **`ActivationState.snapshot`** adds these features to the state at the first activation. They become `at:m:`,
  `at:o:` and `at:M:` in `PrefixContrast`. Its labelling (`labels`, `withIds`) is now shared.
- **`PrefixContrast`** has a new report section, "decision margins before the first activation":
  - For each margin feature: its frequency g among good prefixes, b among bad ones, the lift g/b, and the
    **conditional lift** c = (g/g_d)/(b/b_d), where g_d and b_d are the frequencies of the decision itself (its
    `decided` / `open` feature).
  - c is the measure: descent can lower the margins of decisions that occur, but cannot make them occur.
  - It ends with a machine-readable `MARGIN-VERDICT <config> GO|WEAK|NO|TOO-FEW-GOOD ...` line, which is also printed
    to stdout.
- **Reuse (Track F's yardstick).** With `-Daccord.directed.margins=true` (implied by `-Daccord.directed.activationState=true`),
  every run records its margins. `DirectedBurn.Result.decisionMargins` has the records, and `marginFeatures` has the
  features at the end of the run, labelled TE/TL as `ActivationState` labels them. Without either property nothing is
  registered.
- **No hook in the schedule package is needed** for step 0. The prototype's hook (a set of holds consulted in
  `ScheduleDirector.decide`) is described in 6.2 and is not built.
- **Checks:**
  - Fingerprints identical: `combined 0eb4d766afcbc06c actions 6744641f57e447ee`; schedule `combined
    c1b7f81ac28e7e05 actions 25381d1710aca87e`.
  - `KnownDetectionsTest` (1), `DirectedHarnessTest` (9) and `DirectedBurnTest` (4, run twice) pass.
  - No main code was changed, so `BurnTest -s 1` is unaffected and was not run.

### Validation (about 2.5 CPU-minutes, `nice`, 1 JVM; `bench/D-step0-validation/`)

These were 3,000 fresh runs and 2 branches per activated run, plus replayed bench detections, with the narrow options
of `bench/run-prefix.sh`.

| config | good (own replays) | bad | most enriched low knowledge margin (g, b, c) | verdict at the final thresholds |
|---|---|---|---|---|
| privileged-skip-earlier-wait | 18 (18) | 596 | `m:TL.b0:PRE_ACCEPT saw(TE)=0` (0.56, 0.18, c 3.1): TL's PreAccept decided with no support replica having seen TE | WEAK |
| discard-preaccept-deps | 37 (37) | 397 | `o:TE.b0:PRE_ACCEPT reachx=<0` (0.65, 0.12, c 2.7): TE's PreAccept left open having reached a minority; `m:TL.b0:PRE_ACCEPT saw(TE)=1` (0.65, 0.25, c 2.5) | WEAK |

Reading:
- The mechanics work. The enriched features are the ones `PrefixContrast` already showed in another vocabulary
  (`at:TE.b0:PRE_ACCEPT ok=1` for discard), now as margins of specific decisions.
- Several per-decision features have large unconditional lifts (e.g. `m:TL.b0:PRE_ACCEPT->APPLY saw(TE)=0`, g/b 41).
  But their conditional lift is 1.2-1.8. The enrichment is in the decision occurring (TL's fast path straight to
  Apply), not in its margin. Hence the conditional lift in the rule.
- **Honesty about the thresholds.** I revised them after seeing these two configurations: first g ≥ 0.8 with g/b; then
  conditional lift, and c ≥ 4 from the gain argument below. The full run's verdicts for these two configurations are
  therefore not independent of the rule. The other seven are.

### The decision rule (stated before the full run)

- **Per configuration** (`PrefixContrast.margins`): GO if some per-decision (`m:`) or open-round (`o:`) feature that
  is a *low knowledge margin* has g ≥ 0.5 and c ≥ 4, with at least 10 good prefixes.
  - Low knowledge margins are `saw/acc/com/sawx/ownfast/ownfastx/ownacc/reached/reachx` at `<0`, `0` or `1`: the
    conditions descent can set by deferring deliveries.
  - WEAK if some has g ≥ 0.3 and c ≥ 2.5. NO otherwise. TOO-FEW-GOOD under 10 good prefixes.
  - Why c ≥ 4: the adoption rule wants ≥1.5x on a mechanism measure. If descent sets the margin in about half its
    siblings, and a sibling costs about 1.3x a fresh run, it needs c ≈ 1.5 × 1.3 / 0.5 ≈ 4.
  - g ≥ 0.5 means the margin covers at least half the good routes.
- **Overall**, over the 9 hard `TUNED` configurations of R1 (privileged-skip-earlier-wait and recover-accept-skip-wait
  count once, being coupled):
  - **GO (build the prototype of section 6):** at least 2 independent configurations are GO.
  - **Marginal:** exactly 1 GO plus at least 2 WEAK. Report it, and do not build now: the expected gain is near the
    adoption threshold. Reconsider once Track B's oracle shortens the conjunctions, since a margin then matters more.
  - **NO-GO:** anything else. Record it as a negative result, and the recommendation falls back to the runner-up
    (section 6.6, via Track B).
- **Expect TOO-FEW-GOOD where the bench has few or no detections:** fast-quorum-medium-path,
  recover-await-committed and propose-no-mark-unstable have none from the schedule director, and fresh runs rarely
  detect them. So in practice the verdict rests on discard-preaccept-deps, the coupled pair, privileged-coord-wp,
  medium-path-quorum and committed-no-wait (about 4-5 independent faults).
- **What GO does not establish:** that descent actually sets these margins at the assumed rate, or at the assumed
  cost. The prototype's own first measurement (6.4 item 1) checks that.
- **No `UNSEEN` configuration** is in R1. `PrefixContrast` prints the states of good prefixes, which for held-out
  faults would expose their harm conditions to this track. The prototype is judged on `@unseen` and `@heldout2` by
  FaultBench only.

### Step 0, request R1 (the full run)

From a clean worktree of this track's commit (the one that adds this section; `git log -1 track-D`). It is about **2
CPU-hours**: 9 configurations × 50k fresh runs × (1 + ~0.2 × 5 branches) at ~5-6 ms per run with arrival features
and the activation state, plus replays. It runs as 3 JVMs (3 configurations each), about 40 minutes of wall time on 3
cores, or as 1 JVM for about 2 hours.

```bash
#!/bin/bash
# run-D-step0.sh: Track D step 0 (plans/tracks/D-literature.md, "Step 0"); PrefixContrast with decision margins
set -e
C=$(git -C /home/agent/projects/wt-D rev-parse track-D)
B=/home/agent/projects/bench
W=/home/agent/projects/wt-D-step0
git -C /home/agent/projects/cage-accord worktree add --detach $W $C
sed "s#/home/agent/projects/cage-accord#$W#g" /tmp/cp-main.txt > /tmp/cp-wt-D-step0.txt
(cd $W && ./gradlew --offline --no-watch-fs -x rat :accord-core:testClasses -q)
cd $W/accord-core
CP="$(cat /tmp/cp-wt-D-step0.txt)"
BENCH=$(ls -d $B/{sched-*,meta-*,rel-*,base-long4,xrec-*,stack1-*,base2-*}/ 2>/dev/null | sed 's#/$##' | tr '\n' ',')
OUT=$B/D-step0; mkdir -p $OUT
run() { nice -n 10 java -Xmx3g -cp "$CP" -Dlogback.configurationFile=directed-bench-logback.xml \
          -Daccord.directed.activationState=true accord.test.impl.directed.PrefixContrast \
          -configs $1 -runs 50000 -branches 5 -out $OUT -bench "${BENCH%,}" \
          -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 > $OUT/$2.out 2>&1; }
run discard-preaccept-deps,medium-path-quorum,fast-quorum-medium-path a &
run privileged-coord-wp,recover-await-committed,committed-no-wait b &
run propose-no-mark-unstable,privileged-skip-earlier-wait,recover-accept-skip-wait c &
wait
grep -h MARGIN-VERDICT $OUT/*.out | sort
```

The result is the 9 `MARGIN-VERDICT` lines (also in `bench/D-step0/<config>.txt`, each with its margins section), to
be read with the rule above. Please resume this session with the directory name, and I will write up the verdict and
what follows from it.

### Open questions (step 0)

1. **Approximations in `DecisionMargins`:**
   - a node's own reply is assumed ok, and a fast vote;
   - knowledge comes from requests received, not from deps carried by other messages;
   - a round may be closed by a request that is not its decision (e.g. a coordinator beginning a recovery of its own
     transaction). The `->NEXT` label keeps these apart.

   If Track B's local rules settle what each reply reports, they could replace the knowledge levels with
   `LocalCommands` state.
2. **Track F could use** `M:` and `o:` margins at the end of the run (`Result.marginFeatures`) as yardstick
   conditions alongside `PrefixContrast`'s. They are generic, so they can be measured for every mode.
