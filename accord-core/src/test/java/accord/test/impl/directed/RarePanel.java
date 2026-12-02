/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package accord.test.impl.directed;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import accord.local.Node;
import accord.local.Node.Id;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.test.impl.directed.schedule.Flow;
import accord.test.impl.directed.schedule.Levels;
import accord.test.impl.directed.schedule.Roles;
import accord.test.impl.directed.schedule.Round;
import accord.test.impl.directed.schedule.ScheduleContext;
import accord.topology.Shard;

/**
 * A panel of rare-situation rates on control configurations, for comparing generator arms (Track B+C, B-rules.md
 * "RarePanel"; measurement only). Each arm is a -schedule-params string; every arm runs the same genome seeds,
 * interleaved (seed i in every arm, then seed i+1), so the arms are matched and share warm-up. Per situation: the
 * instances, the runs with one, per run (Wilson 95%) and per CPU-hour of runs (Poisson 95%).
 * <p>
 * Situations: (1) Open question 3's situation {@code wp-unreported-coordinator-outside-q-t0-proposed} and its harm
 * continuation, with a funnel of the later transaction T's fate per instance (-details writes one line per instance);
 * (2) Track C's C-stbl-c-bc boundary; (3) recovery and invalidation quorums holding neither original coordinator
 * (Track A's QuorumParticipation counts); (4) the later steps of Track U's recover-await-committed funnel (U R6
 * F2, F5-F8), which need no fault: a recovery of T_L awaiting an earlier T_E, T_E's Commit at b0 unstabilised and
 * narrow, a later recovery's Accept(b1) of T_E, and a quorum of its replies unwitnessed by T_L.
 * <p>
 * Usage: {@code RarePanel [-configs @control|name,name...] [-runs N | -seconds S] [-seed s] [-arms "name=params|name=params"]
 * [-details file] [shared options]}; shared options default to Request 14's ({@code -keys 1 -ops 1-2 -rf 5,5,5,7
 * -electorates 0.7 -votes 0.5 -gates 0.3}); {@code -conformance true} and {@code -director schedule} are always set.
 * {@code -seconds} bounds each arm's run CPU time (the arms stop together, at the first to reach it).
 * <p>
 * An arm may override shared options after a {@code ;} ({@code name=params;-rf 9 -electorates 0.5}: Track A R48,
 * topology arms; then the arms share seeds, not genomes). {@code -runlog file} writes one line per run: arm,
 * configuration, seed, run CPU nanoseconds, the run's shards (per distinct shard of its transactions: rf, electorate
 * size, its excess over the smallest allowed electorate, the original coordinators among its replicas), and the
 * nonzero rows as {@code index:count} (counts as {@link #matched}), for breakdowns by topology. {@code -route-rows true}
 * appends {@link #ROUTE_ROWS} (Track C cases on the hard faults' routes).
 */
public final class RarePanel
{
    private RarePanel() {}

    /** whether each run with a Q3 instance is replayed with T's coordinator kept alive and its PreAccept's genes changed ({@link #counterfactuals}) */
    static boolean counterfactuals = true;

    static final String Q3 = "wp-unreported-coordinator-outside-q-t0-proposed", Q3_HARM = "wp-unreported-then-fast-commit-without-dep";

    /** the panel's rows: label, then how a run's count is found (observation name, or a part-count matcher) */
    static String[][] ROWS = {
        { "Q3 situation", "obs:" + Q3 },
        { "Q3 harm (fast commit without dep)", "obs:" + Q3_HARM },
        { "Q3 T fast votes without X >= qf", "q3:fast-eligible" },
        { "Q3 T fast-committed", "q3:fast-committed" },
        { "WP not reported after later vote", "obs:wp-not-reported-after-later-vote" },
        { "C-stbl-c", "obs:case:C-stbl-c" },
        { "C-stbl-c-bc (boundary)", "obs:case:C-stbl-c-bc" },
        { "rec Q NEITHER coord", "part:part rec Q per pair: NEITHER" },
        { "inv Q NEITHER coord", "part:part inv Q per pair: NEITHER" },
        { "rec Q NEITHER, minimal overlap with X's decision quorum", "partsuffix:part rec Q NEITHER: vs X's heard decision quorum| excess 0" },
        { "rec Q NEITHER, straddles X's decision", "part:part rec Q NEITHER: after X's decision was sent, Q straddles" },
        { "RA F2 REC(T_L) awaits T_E", "ra:F2" },
        { "RA F5 + Commit(b0,T_E) unstabilised", "ra:F5" },
        { "RA F6 + narrow C0", "ra:F6" },
        { "RA F7 + later Accept(b1,T_E)", "ra:F7" },
        { "RA F8 + Accept(b1) quorum unwitnessed by T_L", "ra:F8" },
        { "C-rec-8c", "obs:case:C-rec-8c" },
        { "C-rec-9", "obs:case:C-rec-9" },
        { "C-rr-4a", "obs:case:C-rr-4a" },
    };

    /**
     * -route-rows true appends these (B-rules.md "Proxy validation", step 3): Track C cases on the routes of the hard
     * TUNED faults, as candidate route-step rows, appended so that the indices of {@link #ROWS} in -runlog are unchanged
     */
    static final String[][] ROUTE_ROWS = {
        { "C-rec-8a (waited, Accept(t0))", "obs:case:C-rec-8a" },
        { "C-rec-8b (waited, invalidate)", "obs:case:C-rec-8b" },
        { "C-rec-8-invalidated", "obs:case:C-rec-8-invalidated" },
        { "C-stbl-c-b", "obs:case:C-stbl-c-b" },
        { "C-rr-7", "obs:case:C-rr-7" },
        { "C-rec-4", "obs:case:C-rec-4" },
        { "C-rec-6a", "obs:case:C-rec-6a" },
        { "C-rec-6b", "obs:case:C-rec-6b" },
        { "C-rec-7", "obs:case:C-rec-7" },
        { "C-np-2 (medium path)", "obs:case:C-np-2" },
        { "C-np-3 (slow path)", "obs:case:C-np-3" },
        { "C-qi-1", "obs:case:C-qi-1" },
        { "C-qi-4", "obs:case:C-qi-4" },
    };

    static final class Arm
    {
        final String name, params;
        /** per configuration (in the order of {@link #main}'s list), the arm's options */
        final List<ScenarioOptions> options;
        long runs, cpuNanos;
        final Map<String, Long> counts = new TreeMap<>(), runsWith = new TreeMap<>();
        /** the Q3 funnel: per instance, its classes */
        final Map<String, Long> funnel = new TreeMap<>();
        final Map<String, Long> outcomes = new TreeMap<>();

        Arm(String name, String params, List<ScenarioOptions> options)
        {
            this.name = name;
            this.params = params;
            this.options = options;
        }
    }

    public static void main(String[] args) throws Exception
    {
        String configs = "@control", details = null, runLogFile = null;
        long runs = Long.MAX_VALUE, seed = 0x2A7E0000L;
        double seconds = Double.POSITIVE_INFINITY;
        String armsText = "g5=";
        StringBuilder shared = new StringBuilder();
        Map<String, String> sharedArgs = new LinkedHashMap<>();
        sharedArgs.put("-keys", "1"); sharedArgs.put("-ops", "1-2"); sharedArgs.put("-rf", "5,5,5,7");
        sharedArgs.put("-electorates", "0.7"); sharedArgs.put("-votes", "0.5"); sharedArgs.put("-gates", "0.3");
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": case "-configs": configs = args[i + 1]; break;
                case "-runs": runs = Long.parseLong(args[i + 1]); break;
                case "-seconds": seconds = Double.parseDouble(args[i + 1]); break;
                case "-seed": seed = Long.decode(args[i + 1]); break;
                case "-arms": armsText = args[i + 1]; break;
                case "-details": details = args[i + 1]; break;
                case "-runlog": runLogFile = args[i + 1]; break;
                case "-counterfactuals": counterfactuals = Boolean.parseBoolean(args[i + 1]); break;
                case "-route-rows":
                    if (Boolean.parseBoolean(args[i + 1]))
                    {
                        String[][] rows = java.util.Arrays.copyOf(ROWS, ROWS.length + ROUTE_ROWS.length);
                        System.arraycopy(ROUTE_ROWS, 0, rows, ROWS.length, ROUTE_ROWS.length);
                        ROWS = rows;
                    }
                    break;
                default: sharedArgs.put(args[i], args[i + 1]);
            }
        }
        for (Map.Entry<String, String> e : sharedArgs.entrySet()) shared.append(' ').append(e.getKey()).append(' ').append(e.getValue());
        List<FaultBench.Config> cfgs = new ArrayList<>();
        for (String name : configs.split(","))
        {
            if (name.equals("@control")) { for (FaultBench.Config cfg : FaultBench.CONFIGS.values()) if (cfg.group == FaultBench.Group.CONTROL) cfgs.add(cfg); }
            else cfgs.add(FaultBench.config(name));
        }
        for (FaultBench.Config cfg : cfgs)
            if (cfg.group != FaultBench.Group.CONTROL || !cfg.faults.isEmpty())
                throw new IllegalArgumentException("RarePanel runs control configurations only: " + cfg.name);
        List<Arm> arms = new ArrayList<>();
        for (String spec : armsText.split("\\|"))
        {
            int eq = spec.indexOf('=');
            String name = eq < 0 ? spec : spec.substring(0, eq), params = eq < 0 ? "" : spec.substring(eq + 1).trim();
            String armShared = "";
            int semi = params.indexOf(';');
            if (semi >= 0) { armShared = " " + params.substring(semi + 1).trim(); params = params.substring(0, semi).trim(); }
            List<ScenarioOptions> options = new ArrayList<>();
            for (FaultBench.Config cfg : cfgs)
                options.add(ScenarioOptions.fromArgs(shared + armShared + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule -conformance true" + (params.isEmpty() ? "" : " -schedule-params " + params)));
            arms.add(new Arm(name, params + armShared, options));
        }
        PrintStream detailOut = details == null ? null : new PrintStream(new java.io.FileOutputStream(details), true);
        runLog = runLogFile == null ? null : new PrintStream(new java.io.BufferedOutputStream(new java.io.FileOutputStream(runLogFile), 1 << 16), false);
        StringBuilder names = new StringBuilder();
        for (FaultBench.Config cfg : cfgs) names.append(names.length() == 0 ? "" : ",").append(cfg.name);
        System.out.printf("RARE-PANEL configs %s (run i: configuration i mod %d), shared%s, seed 0x%X, %d arm(s)%n", names, cfgs.size(), shared, seed, arms.size());
        long nextReport = System.nanoTime() + 600_000_000_000L;
        for (long i = 0 ; i < runs ; ++i)
        {
            boolean done = false;
            for (Arm arm : arms) done |= arm.cpuNanos / 1e9 >= seconds;
            if (done) break;
            int ci = (int) (i % cfgs.size());
            cfgs.get(ci).apply();
            for (Arm arm : arms) run(arm, ci, cfgs.get(ci).name, seed + i, detailOut);
            if (System.nanoTime() > nextReport)
            {
                nextReport = System.nanoTime() + 600_000_000_000L;
                print(arms, false);
            }
        }
        print(arms, true);
        if (detailOut != null) detailOut.close();
        if (runLog != null) runLog.close();
    }

    /** -runlog's stream, or null */
    static PrintStream runLog;

    /** a run's shards for -runlog: per distinct shard of its transactions, rf, electorate size, excess over the smallest allowed, coordinators among its replicas */
    static String topologyOf(DirectedBurn.Result r)
    {
        if (r.director == null) return "-";
        ScheduleContext context = r.director.context();
        boolean hasPrivileged = accord.burn.BurnTestBase.protocolConfig.hasPrivilegedCoordinator();
        Map<String, Shard> shards = new TreeMap<>();
        for (int op = 0 ; op < context.txnCount() ; ++op)
            for (Shard s : context.shards(op)) shards.putIfAbsent(s.range.toString(), s);
        StringBuilder sb = new StringBuilder();
        for (Shard s : shards.values())
        {
            java.util.Set<Id> coords = new java.util.TreeSet<>();
            for (int op = 0 ; op < context.txnCount() ; ++op)
            {
                Id c = context.coordinator(op);
                if (c != null && s.nodes.contains(c)) coords.add(c);
            }
            int min = EpochChanges.minElectorateSize(s, hasPrivileged);
            sb.append(sb.length() == 0 ? "" : "+").append("rf").append(s.rf).append("e").append(s.fastPathElectorateSize)
              .append(s.fastPathElectorateSize >= s.nodes.size() ? "F" : "x" + (s.fastPathElectorateSize - min)).append("c").append(coords.size());
        }
        return sb.length() == 0 ? "-" : sb.toString();
    }

    static void run(Arm arm, int ci, String config, long seed, PrintStream detailOut)
    {
        Genome genome = Genome.random(seed, arm.options.get(ci));
        DirectedBurn.Result r = new DirectedBurn.Result();
        r.hashDecisions = false;
        r.recordParts = true;
        List<Object[]> instances = new ArrayList<>();
        Object[] held = new Object[2];
        java.util.function.BiConsumer<DirectedSimulation, DirectedBurn.Result> prior = r.onAttach;
        r.onAttach = (simulation, result) -> {
            if (prior != null) prior.accept(simulation, result);
            for (Oracle o : simulation.oracles)
            {
                if (!(o instanceof RecoveryConformance)) continue;
                RecoveryConformance c = (RecoveryConformance) o;
                held[0] = c;
                c.onUnreportedWp = instance -> {
                    Object[] withCall = java.util.Arrays.copyOf(instance, instance.length + 1);
                    withCall[instance.length] = simulation.calls();
                    instances.add(withCall);
                };
            }
        };
        Map<String, Long> before = new HashMap<>(RecoveryConformance.OBSERVED);
        String outcome = FaultBench.outcome(genome, r);
        arm.outcomes.merge(outcome, 1L, Long::sum);
        arm.runs++;
        arm.cpuNanos += r.cpuNanos;
        Map<String, Long> run = new TreeMap<>();
        for (Map.Entry<String, Long> e : RecoveryConformance.OBSERVED.entrySet())
        {
            long d = e.getValue() - before.getOrDefault(e.getKey(), 0L);
            if (d > 0) run.put("obs:" + e.getKey(), d);
        }
        if (r.parts != null && r.director != null)
        {
            Map<String, Integer> part = new TreeMap<>();
            QuorumAudit.Audit audit = new QuorumAudit.Audit(r.parts.rounds, r.parts.flows, r.director.context(), part);
            audit.crashedAt = r.director::coordinatorCrashedAt;
            try { audit.audit(); }
            catch (RuntimeException e) { run.merge("panel:audit-error", 1L, Long::sum); }
            for (Map.Entry<String, Integer> e : part.entrySet())
                run.put("part:" + e.getKey(), (long) e.getValue());
            recoverAwaitSteps(r, run);
            RecoveryConformance c = (RecoveryConformance) held[0];
            for (Object[] instance : instances)
                q3Instance(arm, config, seed, outcome, r, c, instance, run, detailOut);
            if (counterfactuals && !instances.isEmpty())
            {
                java.util.Set<Integer> ops = new java.util.TreeSet<>();
                for (Object[] instance : instances) ops.add(opOf(r.director.context(), (TxnId) instance[2]));
                for (int op : ops) if (op >= 0) counterfactuals(arm, ci, seed, op, detailOut);
            }
        }
        for (Map.Entry<String, Long> e : run.entrySet())
        {
            arm.counts.merge(e.getKey(), e.getValue(), Long::sum);
            arm.runsWith.merge(e.getKey(), 1L, Long::sum);
        }
        if (runLog != null)
        {
            StringBuilder line = new StringBuilder();
            line.append(arm.name).append('\t').append(config).append('\t').append(Long.toHexString(seed)).append('\t').append(r.cpuNanos).append('\t').append(topologyOf(r)).append('\t');
            for (int k = 0 ; k < ROWS.length ; ++k)
            {
                long n = matched(run, ROWS[k][1]);
                if (n > 0) line.append(k).append(':').append(n).append(' ');
            }
            runLog.println(line);
        }
    }

    /** a node's first sight of op's transaction (any request round of it reaching the node, or the node sending one), or Long.MAX_VALUE */
    static long witnessedAt(List<Round> rounds, String label, Id node)
    {
        long first = Long.MAX_VALUE;
        for (Round round : rounds)
        {
            if (!label.equals(Roles.labelOf(round)) || Levels.RoundKind.of(round.kind) == Levels.RoundKind.AUX) continue;
            first = Math.min(first, Roles.witnessedAt(round, node));
        }
        return first;
    }

    static int opOf(ScheduleContext context, TxnId txnId)
    {
        for (int op = 0 ; op < context.txnCount() ; ++op)
            if (txnId.equals(context.txnId(op))) return op;
        return -1;
    }

    /** Open question 3's instance: the later transaction T's fate, as funnel classes and a detail line */
    static void q3Instance(Arm arm, String config, long seed, String outcome, DirectedBurn.Result r, RecoveryConformance c, Object[] instance, Map<String, Long> run, PrintStream detailOut)
    {
        TxnId x = (TxnId) instance[0], t = (TxnId) instance[2];
        Set<Id> omitters = (Set<Id>) instance[3];
        List<Id> quorum = (List<Id>) instance[4];
        long call = (Long) instance[5];
        ScheduleContext context = r.director.context();
        int opT = opOf(context, t), opX = opOf(context, x);
        List<String> classes = new ArrayList<>();
        StringBuilder d = new StringBuilder();
        d.append(arm.name).append(' ').append(config).append(" seed=0x").append(Long.toHexString(seed)).append(' ').append(outcome).append(" X=").append(x).append(" T=").append(t)
         .append(" at=").append(instance[1]).append(" call=").append(call).append(" Q=").append(quorum).append(" omit=").append(omitters);
        if (opT < 0 || opX < 0)
        {
            classes.add("T or X unplanned");
            finish(arm, classes, d, detailOut);
            return;
        }
        String lt = "T" + opT, lx = "T" + opX;
        Shard shard = null;
        for (Shard s : context.shards(opT)) if (s.contains(omitters.iterator().next())) shard = s;
        if (shard == null) { classes.add("no shard"); finish(arm, classes, d, detailOut); return; }
        int qf = shard.fastQuorumSize(t.fastPath());
        Id coordT = context.coordinator(opT);
        d.append(" rf=").append(shard.rf).append(" e=").append(shard.fastPathElectorateSize).append(" qf=").append(qf).append(" path=").append(t.fastPath())
         .append(" coordT=").append(coordT).append(" coordX=").append(context.coordinator(opX));
        // T's original coordinator's rounds
        Round pa = null;
        List<Round> coordRounds = new ArrayList<>(), recoveries = new ArrayList<>();
        for (Round round : r.parts.rounds)
        {
            if (!lt.equals(Roles.labelOf(round))) continue;
            if (round.flow.kind == Flow.Kind.COORD && round.flow.ballot() == 0 && round.txn == null)
            {
                coordRounds.add(round);
                if (pa == null && round.kind.equals("PRE_ACCEPT")) pa = round;
            }
            else if (round.ballot > 0 && Levels.RoundKind.of(round.kind) == Levels.RoundKind.RECOVER && round.txn == null)
                recoveries.add(round);
        }
        long firstCommit = Long.MAX_VALUE;
        for (Round round : r.parts.rounds)
            if (lt.equals(Roles.labelOf(round)) && round.txn == null && Levels.RoundKind.of(round.kind) == Levels.RoundKind.COMMIT) firstCommit = Math.min(firstCommit, round.sentAt);
        classes.add("T first Commit sent " + (firstCommit == Long.MAX_VALUE ? "never" : firstCommit < call ? "before the instance" : "after the instance"));
        d.append(" firstCommit=").append(firstCommit == Long.MAX_VALUE ? "never" : Long.toString(firstCommit));
        long crashedAt = r.director.coordinatorCrashedAt(opT);
        String crash = r.director.coordinatorCrashNote(t);
        d.append(" crash=[").append(crash).append(crashedAt < 0 ? "" : crashedAt < call ? ", before the instance" : ", after the instance").append(']');
        classes.add("T coord " + (crashedAt < 0 ? "not crashed" : crashedAt < call ? "crashed before the instance" : "crashed after the instance"));
        if (pa == null)
        {
            classes.add("T no PreAccept round");
            finish(arm, classes, d, detailOut);
            return;
        }
        // per replica of T's shard: in Q, X witnessed before T's PreAccept reached it, its vote, its reply heard
        int fastNoX = 0, fastNoXHeard = 0, fastHeard = 0, couldStill = 0, fastNoXInQ = 0, slowVotes = 0, paLost = 0, replyLost = 0;
        StringBuilder reps = new StringBuilder();
        for (Id node : shard.nodes)
        {
            boolean elector = shard.isInFastPath(node), inQ = quorum.contains(node);
            long paAt = Roles.witnessedAt(pa, node), xAt = witnessedAt(r.parts.rounds, lx, node);
            Boolean fast = pa.fastVote.get(node), rejected = pa.rejectedVote.get(node);
            if (fast == null && node.equals(pa.flow.node) && t.fastPath() != TxnId.FastPath.Unoptimised) fast = true; // (a privileged coordinator votes its own t0)
            boolean heard = pa.replyDelivered.containsKey(node) || node.equals(pa.flow.node);
            String vote = paAt == Long.MAX_VALUE ? "-" : fast == null ? "?" : Boolean.TRUE.equals(rejected) ? "R" : fast ? "F" : "S";
            boolean noX = xAt > paAt;
            if (elector && "F".equals(vote) && noX) { ++fastNoX; if (heard) ++fastNoXHeard; if (inQ) ++fastNoXInQ; }
            if (elector && "F".equals(vote) && heard) ++fastHeard;
            if (elector && paAt > call && xAt > call) ++couldStill;
            if ("S".equals(vote) || "R".equals(vote)) ++slowVotes;
            if (paAt == Long.MAX_VALUE && !node.equals(pa.flow.node)) ++paLost;
            if (paAt != Long.MAX_VALUE && !heard) ++replyLost;
            reps.append(' ').append(node).append(':').append(inQ ? 'Q' : '.').append(elector ? 'E' : '.').append(paAt == Long.MAX_VALUE ? "" : noX ? "<" : "x").append(vote).append(heard ? "h" : "")
                .append(paAt == Long.MAX_VALUE ? "" : paAt > call ? "@after" : "");
        }
        d.append(" reps=[").append(reps.toString().trim()).append("] fastNoX=").append(fastNoX).append(" heard=").append(fastNoXHeard).append(" couldStill=").append(couldStill);
        classes.add("fast votes without X: " + (fastNoX >= qf ? ">= qf" : "qf-" + (qf - fastNoX)));
        classes.add("fast votes without X heard: " + (fastNoXHeard >= qf ? ">= qf" : "qf-" + (qf - fastNoXHeard)));
        classes.add("fast votes without X in Q: " + fastNoXInQ);
        classes.add("qf vs replicas outside Q (n - |Q|): " + (qf > shard.rf - quorum.size() ? "qf > n - |Q|" : "qf <= n - |Q|"));
        classes.add("fast votes heard (any deps): " + (fastHeard >= qf ? ">= qf" : "qf-" + (qf - fastHeard)));
        classes.add("upper bound (fast without X + electors untouched at the instance): " + (fastNoX + couldStill >= qf ? ">= qf" : "qf-" + (qf - fastNoX - couldStill)));
        classes.add("T PreAccept sent " + (pa.sentAt < call ? "before" : "after") + " the instance");
        classes.add("T PreAccept requests lost " + paLost + ", replies unheard " + replyLost + ", slow/reject votes " + slowVotes);
        if (fastNoX >= qf) run.merge("q3:fast-eligible", 1L, Long::sum);
        // the coordinator's progress
        String furthest = "PreAccept";
        for (Round round : coordRounds)
        {
            if (round.kind.equals("ACCEPT") && !furthest.startsWith("Commit")) furthest = "Accept" + (round.acceptKind == null ? "" : " " + round.acceptKind);
            if (Levels.RoundKind.of(round.kind) == Levels.RoundKind.COMMIT) furthest = "Commit";
        }
        classes.add("T coord furthest " + furthest);
        StringBuilder cr = new StringBuilder();
        for (Round round : coordRounds)
            cr.append(' ').append(round.kind).append(round.acceptKind == null ? "" : "/" + round.acceptKind).append('@').append(round.sentAt).append('{').append(String.join(";", round.notes)).append('}');
        d.append(" coord=[").append(cr.toString().trim()).append(']');
        // T's recoveries
        StringBuilder rec = new StringBuilder();
        boolean recByX = false;
        for (Round round : recoveries)
        {
            rec.append(' ').append(round.kind).append(" b").append(round.ballot).append(" by ").append(round.flow.node).append('@').append(round.sentAt);
            recByX |= round.flow.node != null && round.flow.node.equals(context.coordinator(opX));
        }
        classes.add("T recoveries " + (recoveries.isEmpty() ? "none" : recoveries.size() + (recByX ? " (one by X's coordinator)" : "")));
        d.append(" recs=[").append(rec.toString().trim()).append(']');
        // final fates
        Iterable<Node> nodes = c.nodes.values();
        Timestamp executeAt = LocalCommands.decidedExecuteAt(nodes, t);
        boolean invalidated = LocalCommands.isInvalidated(nodes, t), fastCommitted = c.fastCommitted.contains(t);
        String fate = invalidated ? "invalidated" : fastCommitted ? "fast-committed" + (LocalCommands.hasCommittedDep(nodes, t, x) ? " with X" : " WITHOUT X") : executeAt == null ? "undecided" : executeAt.equals(t) ? "committed at t0 (not fast)" : "committed later";
        if (fastCommitted) run.merge("q3:fast-committed", 1L, Long::sum);
        classes.add("T final " + fate);
        Timestamp xAt = LocalCommands.decidedExecuteAt(nodes, x);
        classes.add("X final " + (LocalCommands.isInvalidated(nodes, x) ? "invalidated" : xAt == null ? "undecided" : xAt.equals(x) ? "at t0" : "later"));
        d.append(" Tfinal=").append(fate).append(" Xfinal=").append(xAt);
        finish(arm, classes, d, detailOut);
    }

    /**
     * Replays a run with a Q3 instance, T (op) continuing: V1 T's original coordinator never crashes; V2 as V1, and
     * T's PreAccept's rest (outside its cut) is delivered later, its replies all heard; V3 as V1, T's PreAccept to
     * every replica at once (cut ALL), its replies all heard. Per variant: whether the situation recurs, whether T
     * fast-commits, and the harm observation.
     */
    static void counterfactuals(Arm arm, int ci, long seed, int op, PrintStream detailOut)
    {
        for (String variant : new String[] { "V1", "V2", "V3" })
        {
            Genome genome = Genome.random(seed, arm.options.get(ci));
            accord.test.impl.directed.schedule.Schedule schedule = genome.schedule();
            String label = null;
            for (accord.test.impl.directed.schedule.Schedule.FlowGenes fg : schedule.flows)
            {
                if (fg.op != op || fg.type != accord.test.impl.directed.schedule.Schedule.FlowType.COORD) continue;
                fg.crashAfter = -1;
                fg.crashNode = false;
                label = fg.label();
            }
            if (label == null) { arm.funnel.merge("cf " + variant + ": no coordinator flow", 1L, Long::sum); continue; }
            if (!variant.equals("V1"))
            {
                String key = label + "/PA#0";
                accord.test.impl.directed.schedule.Schedule.RoundGenes drawn = schedule.roundGenes.containsKey(key) ? schedule.roundGenes.get(key) : schedule.drawnRoundGenes(key, Levels.RoundKind.PRE_ACCEPT);
                accord.test.impl.directed.schedule.Schedule.RoundGenes genes = new accord.test.impl.directed.schedule.Schedule.RoundGenes(drawn.cut, drawn.fraction, drawn.cutSeed, drawn.fate, drawn.ordSeed, drawn.mode, drawn.modeSeed, drawn.reply);
                genes.shards = drawn.shards; genes.cu = drawn.cu; genes.slow = drawn.slow; genes.timeoutEvents = drawn.timeoutEvents;
                genes.fate = accord.test.impl.directed.schedule.Schedule.Fate.DELIVER;
                genes.reply = Levels.Level.ALL;
                genes.rfate = accord.test.impl.directed.schedule.Schedule.Fate.DELIVER;
                if (genes.seq != null) genes.seq = null;
                if (variant.equals("V3")) genes.cut = Levels.Level.ALL;
                schedule.roundGenes.put(key, genes);
            }
            DirectedBurn.Result r = new DirectedBurn.Result();
            r.hashDecisions = false;
            r.recordParts = true;
            r.schedule = schedule;
            int[] situations = { 0 };
            Object[] held = new Object[1];
            r.onAttach = (simulation, result) -> {
                for (Oracle o : simulation.oracles)
                    if (o instanceof RecoveryConformance) { held[0] = o; ((RecoveryConformance) o).onUnreportedWp = instance -> situations[0]++; }
            };
            long harmBefore = RecoveryConformance.OBSERVED.getOrDefault(Q3_HARM, 0L);
            String outcome = FaultBench.outcome(genome, r);
            long harm = RecoveryConformance.OBSERVED.getOrDefault(Q3_HARM, 0L) - harmBefore;
            String fate = "?";
            if (held[0] != null && r.director != null)
            {
                RecoveryConformance c = (RecoveryConformance) held[0];
                TxnId t = r.director.context().txnId(op);
                Iterable<Node> nodes = c.nodes.values();
                Timestamp at = t == null ? null : LocalCommands.decidedExecuteAt(nodes, t);
                fate = t == null ? "no TxnId" : LocalCommands.isInvalidated(nodes, t) ? "invalidated" : c.fastCommitted.contains(t) ? "fast-committed" : at == null ? "undecided" : at.equals(t) ? "committed at t0 (not fast)" : "committed later";
                if (r.parts != null)
                {
                    // T's coordinator's furthest round and its fast votes heard
                    String furthest = "none";
                    for (Round round : r.parts.rounds)
                    {
                        if (!("T" + op).equals(Roles.labelOf(round)) || round.flow.kind != Flow.Kind.COORD || round.flow.ballot() != 0 || round.txn != null) continue;
                        if (round.kind.equals("PRE_ACCEPT") && furthest.equals("none"))
                        {
                            int fast = 0;
                            for (Map.Entry<Id, Boolean> e : round.fastVote.entrySet()) if (e.getValue() && round.replyDelivered.containsKey(e.getKey())) ++fast;
                            furthest = "PreAccept(fast heard " + fast + ")";
                        }
                        if (round.kind.equals("ACCEPT") && !furthest.startsWith("Commit")) furthest = "Accept";
                        if (Levels.RoundKind.of(round.kind) == Levels.RoundKind.COMMIT) furthest = "Commit";
                    }
                    fate += ", coordinator furthest " + furthest;
                }
            }
            arm.funnel.merge("cf " + variant + ": situation " + (situations[0] > 0 ? "recurs" : "gone") + ", T " + fate.replaceAll("\\(fast heard \\d+\\)", "") + (harm > 0 ? ", HARM" : ""), 1L, Long::sum);
            if (harm > 0) System.out.println("RARE-PANEL HARM in counterfactual " + variant + " of seed 0x" + Long.toHexString(seed) + " op " + op + " arm " + arm.name);
            if (detailOut != null) detailOut.println("  cf " + variant + " seed=0x" + Long.toHexString(seed) + " op=" + op + " " + outcome + " situations=" + situations[0] + " T " + fate + " harm=" + harm);
        }
    }

    static void finish(Arm arm, List<String> classes, StringBuilder detail, PrintStream detailOut)
    {
        arm.funnel.merge("instances", 1L, Long::sum);
        for (String c : classes) arm.funnel.merge(c, 1L, Long::sum);
        if (detailOut != null) detailOut.println(detail + " classes=" + classes);
    }

    /**
     * Track U's recover-await-committed funnel after F2 (U-achievability.md R6), on any configuration: per pair of an
     * awaiting T_L and an earlier T_E, the furthest of F2 (REC(T_L) awaits, RECOVER_AWAIT_SIMPLE), F5 (T_E's
     * Commit at some ballot b0 without its Stable), F6 (that commit narrow: 1 <= |C0| <= r - qs), F7 (a later
     * Accept(b1 > b0) of T_E after it), F8 (qs or more of its replies unwitnessed by T_L); counted once per run at the
     * furthest step any pair reaches (F3/F4 are the fault's own branches and are skipped)
     */
    static void recoverAwaitSteps(DirectedBurn.Result r, Map<String, Long> run)
    {
        ScheduleContext context = r.director.context();
        int best = 0;
        for (int l = 0 ; l < context.txnCount() ; ++l)
        {
            if (!r.features.containsKey("T" + l + ":RECOVER_AWAIT_SIMPLE")) continue;
            TxnId tl = context.txnId(l);
            for (int e = 0 ; e < context.txnCount() ; ++e)
            {
                TxnId te = context.txnId(e);
                if (e == l || tl == null || te == null || te.compareTo(tl) >= 0 || context.shards(e).isEmpty()) continue;
                best = Math.max(best, 2);
                Shard shard = context.shards(e).get(0);
                String labelE = "T" + e, labelL = "T" + l;
                List<Round> commits = new ArrayList<>(), stables = new ArrayList<>(), accepts = new ArrayList<>(), recovers = new ArrayList<>(), tlAll = new ArrayList<>();
                for (Round round : r.parts.rounds)
                {
                    if (round.kind.equals("RECOVER_AWAIT")) continue;
                    String tx = Roles.labelOf(round);
                    if (labelE.equals(tx))
                    {
                        if (round.kind.equals("ACCEPT")) accepts.add(round);
                        else if (round.kind.equals("COMMIT") && round.occurrence == 1) commits.add(round);
                        else if (round.kind.equals("COMMIT") && round.occurrence == 2) stables.add(round);
                        else if (round.kind.equals("BEGIN_RECOVER")) recovers.add(round);
                    }
                    else if (labelL.equals(tx)) tlAll.add(round);
                }
                for (Round cm : commits)
                {
                    boolean stable = false;
                    for (Round st : stables) if (st.flow == cm.flow && st.ballot == cm.ballot) stable = true;
                    if (stable) continue;
                    best = Math.max(best, 5);
                    int c0 = RecoverAwaitDiagnosis.countEffectiveC0(shard, cm, recovers);
                    if (c0 < 1 || c0 > shard.rf - shard.slowQuorumSize) continue;
                    best = Math.max(best, 6);
                    for (Round acc : accepts)
                    {
                        if (acc.ballot <= cm.ballot || acc.sentAt <= cm.sentAt) continue;
                        best = Math.max(best, 7);
                        if (RecoverAwaitDiagnosis.countUnwitnessedAcceptReplies(shard, acc, tlAll) >= shard.slowQuorumSize)
                            best = Math.max(best, 8);
                    }
                }
            }
        }
        for (int step : new int[] { 2, 5, 6, 7, 8 })
            if (best >= step) run.put("ra:F" + step, 1L);
    }

    static long matched(Map<String, Long> counts, String how)
    {
        if (how.startsWith("partsuffix:"))
        {
            String[] f = how.substring("partsuffix:".length()).split("\\|");
            long n = 0;
            for (Map.Entry<String, Long> e : counts.entrySet())
                if (e.getKey().startsWith("part:" + f[0]) && e.getKey().endsWith(f[1])) n += e.getValue();
            return n;
        }
        if (how.startsWith("part:")) return counts.getOrDefault(how, 0L);
        return counts.getOrDefault(how, 0L);
    }

    /** Wilson 95% interval of k in n */
    static double[] wilson(long k, long n)
    {
        if (n == 0) return new double[] { 0, 1 };
        double z = 1.96, p = (double) k / n, d = 1 + z * z / n, centre = (p + z * z / (2 * n)) / d;
        double half = z * Math.sqrt(p * (1 - p) / n + z * z / (4.0 * n * n)) / d;
        return new double[] { Math.max(0, centre - half), Math.min(1, centre + half) };
    }

    /** Poisson 95% interval of a count k (Wilson-Hilferty; exact enough for a panel) */
    static double[] poisson(long k)
    {
        double lo = k == 0 ? 0 : k * Math.pow(1 - 1.0 / (9 * k) - 1.96 / (3 * Math.sqrt(k)), 3);
        double hi = (k + 1) * Math.pow(1 - 1.0 / (9 * (k + 1)) + 1.96 / (3 * Math.sqrt(k + 1)), 3);
        return new double[] { lo, hi };
    }

    static void print(List<Arm> arms, boolean last)
    {
        System.out.printf("%n%s%n", last ? "RARE-PANEL final" : "RARE-PANEL progress");
        for (Arm arm : arms)
        {
            double hours = arm.cpuNanos / 3.6e12;
            System.out.printf("ARM %s [%s]: %d runs, %.3f CPU-h of runs, %.1f runs/s, outcomes %s%n", arm.name, arm.params, arm.runs, hours, arm.runs / (arm.cpuNanos / 1e9), arm.outcomes);
            System.out.printf("  %-58s %8s %7s %-24s %-24s%n", "situation", "count", "runs", "per run (95%)", "runs per CPU-h (95%)");
            for (String[] row : ROWS)
            {
                long count = matched(arm.counts, row[1]);
                long with = row[1].startsWith("partsuffix:") ? -1 : matched(arm.runsWith, row[1]);
                long k = with >= 0 ? with : count;
                double[] w = wilson(k, arm.runs), p = poisson(k);
                System.out.printf("  %-58s %8d %7s %.2e [%.1e,%.1e] %8.1f [%.1f,%.1f]%n", row[0], count, with >= 0 ? Long.toString(with) : "-",
                                  (double) k / Math.max(1, arm.runs), w[0], w[1], k / Math.max(hours, 1e-9), p[0] / Math.max(hours, 1e-9), p[1] / Math.max(hours, 1e-9));
            }
            if (last && !arm.funnel.isEmpty())
            {
                System.out.printf("  Q3 funnel (per instance):%n");
                for (Map.Entry<String, Long> e : arm.funnel.entrySet())
                    System.out.printf("    %6d  %s%n", e.getValue(), e.getKey());
            }
        }
    }
}
