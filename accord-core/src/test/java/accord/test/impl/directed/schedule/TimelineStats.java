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

package accord.test.impl.directed.schedule;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import accord.local.Node.Id;

/**
 * Aggregates the timelines ({@link Rounds}) of many runs, to measure the biases of a director in the ordering of macro
 * events (plans/archive/REFACTOR_PLAN.md, stage 0):
 * <ul>
 *   <li>how many decisions could be classified, and by which decision categories each kind of event was enacted
 *       (e.g. whether recoveries are begun by planned steering, by unstalling, or by random choice);</li>
 *   <li>per round key: how often it occurs, how many of its requests are delivered, dropped, failed, or left in flight;
 *       the spread of its deliveries (in decisions), whether other flows' rounds are delivered within that spread
 *       (blending), and whether its deliveries continue after its flow's next round was sent (late delivery);</li>
 *   <li>per pair of round keys of different flows: how often the first delivery of one precedes the other's (a
 *       uniformly random permutation would give 50%);</li>
 *   <li>per pair with at least two recipients in common: whether all common recipients receive them in the same order,
 *       or the order differs between recipients (mixed).</li>
 * </ul>
 * Each round key ({@link Round#key}, with indices above {@link #MAX_INDEX} aggregated) counts only its first
 * instance in each run.
 */
public class TimelineStats
{
    static final int MAX_INDEX = 3;

    static final class KeyStats
    {
        int runs, instances, sent, delivered, dropped, failed, unresolved;
        int spreads, interleaved, late, withNext;
        final List<Integer> spread = new ArrayList<>();
    }

    static final class PairStats
    {
        /** first deliveries: a before b, b before a (a < b lexicographically) */
        int aFirst, bFirst;
        /** with at least two common recipients: every common recipient received a first, every one b first, or mixed */
        int allA, allB, mixed;
        /** whether the two rounds' flows belong to different transactions */
        boolean crossTxn;
    }

    int runs;
    long decisions, unclassified;
    final Map<String, Integer> unclassifiedByKind = new TreeMap<>();
    /** per kind of decision (e.g. {@code RUN HOME}, {@code DELIVER request}), the number of decisions by category */
    final Map<String, Map<String, Integer>> categories = new TreeMap<>();
    final Map<String, KeyStats> keys = new HashMap<>();
    final Map<String, PairStats> pairs = new HashMap<>();

    public void add(Rounds parts)
    {
        ++runs;
        for (Rounds.DecisionRecord decision : parts.decisions)
        {
            if (decision.choiceKind == null)
            {
                categories.computeIfAbsent("ADVANCE", ignore -> new TreeMap<>()).merge(decision.category, 1, Integer::sum);
                continue;
            }
            ++decisions;
            if (decision.key == null || decision.flow.kind == Flow.Kind.UNKNOWN)
            {
                ++unclassified;
                unclassifiedByKind.merge(decision.choiceKind + " " + decision.verb, 1, Integer::sum);
            }
            categories.computeIfAbsent(decisionKind(decision), ignore -> new TreeMap<>()).merge(decision.category, 1, Integer::sum);
        }

        // first instance of each aggregated key, among rounds of requests
        Map<String, Round> first = new LinkedHashMap<>();
        Map<Flow, List<Round>> byFlow = new HashMap<>();
        for (Round round : parts.rounds)
        {
            byFlow.computeIfAbsent(round.flow, ignore -> new ArrayList<>()).add(round);
            String key = round.key(MAX_INDEX);
            KeyStats stats = keys.computeIfAbsent(key, ignore -> new KeyStats());
            ++stats.instances;
            if (first.putIfAbsent(key, round) == null)
                ++stats.runs;
        }

        for (Map.Entry<String, Round> e : first.entrySet())
        {
            Round round = e.getValue();
            KeyStats stats = keys.get(e.getKey());
            stats.sent += round.sent.size();
            stats.delivered += round.delivered.size();
            stats.dropped += round.dropped.size();
            stats.failed += round.failed.size();
            for (Id id : round.sent.keySet())
            {
                if (!round.delivered.containsKey(id) && !round.dropped.containsKey(id) && !round.failed.containsKey(id))
                    ++stats.unresolved;
            }
            if (round.delivered.size() >= 2)
            {
                long firstAt = round.firstDelivered(), lastAt = round.lastDelivered();
                ++stats.spreads;
                stats.spread.add((int) (lastAt - firstAt));
                for (Round other : first.values())
                {
                    if (other.flow == round.flow) continue;
                    long at = other.firstDelivered();
                    if (at > firstAt && at < lastAt) { ++stats.interleaved; break; }
                }
            }
            // late: delivered after the flow's next round was sent
            List<Round> flowRounds = byFlow.get(round.flow);
            int index = flowRounds.indexOf(round);
            Round next = null;
            for (int i = index + 1 ; i < flowRounds.size() && next == null ; ++i)
            {
                if (flowRounds.get(i).sentAt > round.sentAt)
                    next = flowRounds.get(i);
            }
            if (next != null && !round.delivered.isEmpty())
            {
                ++stats.withNext;
                if (round.lastDelivered() > next.sentAt)
                    ++stats.late;
            }
        }

        List<Map.Entry<String, Round>> delivered = new ArrayList<>();
        for (Map.Entry<String, Round> e : first.entrySet())
        {
            if (!e.getValue().delivered.isEmpty())
                delivered.add(e);
        }
        delivered.sort(Map.Entry.comparingByKey());
        for (int i = 0 ; i < delivered.size() ; ++i)
        {
            Round a = delivered.get(i).getValue();
            for (int j = i + 1 ; j < delivered.size() ; ++j)
            {
                Round b = delivered.get(j).getValue();
                if (a.flow == b.flow || !isProtocolFlow(a.flow) || !isProtocolFlow(b.flow))
                    continue;
                PairStats stats = pairs.computeIfAbsent(delivered.get(i).getKey() + " | " + delivered.get(j).getKey(), ignore -> new PairStats());
                stats.crossTxn = a.flow.txn != null && b.flow.txn != null && !a.flow.txn.equals(b.flow.txn);
                if (a.firstDelivered() < b.firstDelivered()) ++stats.aFirst;
                else ++stats.bFirst;

                Set<Id> common = new HashSet<>(a.delivered.keySet());
                common.retainAll(b.delivered.keySet());
                if (common.size() >= 2)
                {
                    int aBefore = 0;
                    for (Id id : common)
                        if (a.delivered.get(id) < b.delivered.get(id)) ++aBefore;
                    if (aBefore == common.size()) ++stats.allA;
                    else if (aBefore == 0) ++stats.allB;
                    else ++stats.mixed;
                }
            }
        }
    }

    /** flows of the protocol's coordination (excluding clients' polls, timed work and unattributed messages) */
    private static boolean isProtocolFlow(Flow flow)
    {
        switch (flow.kind)
        {
            default: return true;
            case CLIENT_POLL: case CLOCK: case UNKNOWN: case DIRECTOR: return false;
        }
    }

    private static String decisionKind(Rounds.DecisionRecord decision)
    {
        switch (decision.choiceKind)
        {
            default: throw new AssertionError();
            case MESSAGE:
                if (decision.key != null && decision.key.endsWith(".SUBMIT")) return decision.verb + " submit";
                return decision.verb + (decision.key != null && decision.key.endsWith("<") ? " reply" : " request");
            case AWAITING_REPLY: return decision.verb + " awaited reply";
            case LOCAL_TIMEOUT: return decision.verb + " " + (decision.flow.detail == null ? "local timeout" : decision.flow.detail);
            case PROGRESS_LOG: return decision.verb + " " + decision.flow.kind;
            case START: return decision.verb + " start " + decision.flow.kind;
        }
    }

    /**
     * @param minFraction report keys and pairs only if occurring in at least this fraction of runs
     * @param top the number of entries of each list to report
     */
    public void report(PrintStream out, double minFraction, int top)
    {
        int minRuns = Math.max(1, (int) Math.ceil(minFraction * runs));
        out.printf("runs %d, decisions %d (excluding clock advances), unclassified %d (%.2f%%)%n", runs, decisions, unclassified, 100.0 * unclassified / Math.max(1, decisions));
        if (!unclassifiedByKind.isEmpty())
            out.println("unclassified by kind: " + unclassifiedByKind);

        out.println();
        out.println("== decisions by kind, and the categories that enacted them");
        for (Map.Entry<String, Map<String, Integer>> e : categories.entrySet())
        {
            int total = e.getValue().values().stream().mapToInt(Integer::intValue).sum();
            StringBuilder sb = new StringBuilder();
            e.getValue().entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
             .forEach(c -> sb.append(String.format(" %s=%.1f%%", c.getKey(), 100.0 * c.getValue() / total)));
            out.printf("%-40s %9d:%s%n", e.getKey(), total, sb);
        }

        out.println();
        out.printf("== round keys in >= %d runs (%.1f%%): runs%%, instances/run, recipients, delivered%%, dropped%%, failed%%, in flight at end%%; " +
                   "spread of deliveries (median, p90, max decisions), %% blended with another flow's round, %% delivered after the flow's next round was sent%n", minRuns, 100.0 * minRuns / runs);
        List<Map.Entry<String, KeyStats>> sorted = new ArrayList<>(keys.entrySet());
        sorted.removeIf(e -> e.getValue().runs < minRuns);
        sorted.sort(Comparator.comparing((Map.Entry<String, KeyStats> e) -> -e.getValue().runs).thenComparing(Map.Entry::getKey));
        for (Map.Entry<String, KeyStats> e : sorted)
        {
            KeyStats s = e.getValue();
            int[] spread = s.spread.stream().mapToInt(Integer::intValue).sorted().toArray();
            out.printf("%-58s %5.1f%% %5.2f %4.1f %5.1f%% %5.1f%% %5.1f%% %5.1f%% | %s %5.1f%% %5.1f%%%n", e.getKey(),
                       100.0 * s.runs / runs, (double) s.instances / s.runs, (double) s.sent / s.runs,
                       pct(s.delivered, s.sent), pct(s.dropped, s.sent), pct(s.failed, s.sent), pct(s.unresolved, s.sent),
                       spread.length == 0 ? "      -" : String.format("%3d %4d %5d", percentile(spread, 0.5), percentile(spread, 0.9), spread[spread.length - 1]),
                       pct(s.interleaved, s.spreads), pct(s.late, s.withNext));
        }

        // overall distribution of spreads
        int[] buckets = new int[20];
        for (KeyStats s : keys.values())
            for (int spread : s.spread)
                ++buckets[Math.min(buckets.length - 1, 32 - Integer.numberOfLeadingZeros(spread))];
        out.println();
        out.println("== spread of a round's deliveries, in decisions (log2 buckets: [0], [1], [2-3], [4-7], ...): " + Arrays.toString(trim(buckets)));

        for (boolean crossTxn : new boolean[] { false, true })
            reportPairs(out, crossTxn, minRuns, top);
    }

    private void reportPairs(PrintStream out, boolean crossTxn, int minRuns, int top)
    {
        String which = crossTxn ? "flows of different transactions" : "different flows of the same transaction";
        List<Map.Entry<String, PairStats>> frequent = new ArrayList<>(pairs.entrySet());
        frequent.removeIf(e -> e.getValue().crossTxn != crossTxn || e.getValue().aFirst + e.getValue().bFirst < minRuns);
        out.println();
        out.printf("== %d pairs of round keys of %s (protocol flows only), both delivered in >= %d runs: distribution of P(the less frequent order of first deliveries)%n", frequent.size(), which, minRuns);
        double[] edges = { 0, 0.001, 0.01, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5000001 };
        int[] hist = new int[edges.length - 1];
        for (Map.Entry<String, PairStats> e : frequent)
        {
            PairStats s = e.getValue();
            double minority = (double) Math.min(s.aFirst, s.bFirst) / (s.aFirst + s.bFirst);
            for (int i = 0 ; i < hist.length ; ++i)
                if (minority >= edges[i] && minority < edges[i + 1]) { ++hist[i]; break; }
        }
        for (int i = 0 ; i < hist.length ; ++i)
            out.printf("  [%.3f, %.3f): %d%n", edges[i], Math.min(0.5, edges[i + 1]), hist[i]);

        out.println();
        out.printf("== the %d most frequent pairs of %s: runs with both, P(first before second); with >= 2 common recipients: all first / all second / mixed%n", top, which);
        frequent.sort(Comparator.comparing((Map.Entry<String, PairStats> e) -> -(e.getValue().aFirst + e.getValue().bFirst)).thenComparing(Map.Entry::getKey));
        for (Map.Entry<String, PairStats> e : frequent.subList(0, Math.min(top, frequent.size())))
            printPair(out, e);

        List<Map.Entry<String, PairStats>> mixedPairs = new ArrayList<>(frequent);
        mixedPairs.removeIf(e -> e.getValue().allA + e.getValue().allB + e.getValue().mixed < minRuns);
        int[] mixedHist = new int[11];
        for (Map.Entry<String, PairStats> e : mixedPairs)
        {
            PairStats s = e.getValue();
            ++mixedHist[(int) (10.0 * s.mixed / (s.allA + s.allB + s.mixed))];
        }
        out.println();
        out.printf("== %d pairs of %s with >= 2 common recipients in >= %d runs: distribution of the fraction of runs in which recipients disagree on their order (deciles): %s%n",
                   mixedPairs.size(), which, minRuns, Arrays.toString(mixedHist));
    }

    /**
     * Report every pair whose key matches {@code pattern} and that occurred in at least {@code minRuns} runs
     */
    public void reportMatching(PrintStream out, java.util.regex.Pattern pattern, int minRuns)
    {
        List<Map.Entry<String, PairStats>> matching = new ArrayList<>(pairs.entrySet());
        matching.removeIf(e -> e.getValue().aFirst + e.getValue().bFirst < minRuns || !pattern.matcher(e.getKey()).find());
        matching.sort(Comparator.comparing((Map.Entry<String, PairStats> e) -> -(e.getValue().aFirst + e.getValue().bFirst)).thenComparing(Map.Entry::getKey));
        out.println();
        out.printf("== %d pairs matching %s in >= %d runs: runs with both, P(first before second); with >= 2 common recipients: all first / all second / mixed%n", matching.size(), pattern, minRuns);
        for (Map.Entry<String, PairStats> e : matching)
            printPair(out, e);
    }

    private static void printPair(PrintStream out, Map.Entry<String, PairStats> e)
    {
        PairStats s = e.getValue();
        int both = s.aFirst + s.bFirst, common = s.allA + s.allB + s.mixed;
        out.printf("  %-100s %6d %5.1f%%", e.getKey(), both, pct(s.aFirst, both));
        if (common > 0) out.printf(" | %5.1f%% %5.1f%% %5.1f%% of %d", pct(s.allA, common), pct(s.allB, common), pct(s.mixed, common), common);
        out.println();
    }

    private static int[] trim(int[] buckets)
    {
        int last = buckets.length;
        while (last > 0 && buckets[last - 1] == 0) --last;
        return Arrays.copyOf(buckets, last);
    }

    private static double pct(long n, long of)
    {
        return of == 0 ? 0 : 100.0 * n / of;
    }

    private static int percentile(int[] sorted, double p)
    {
        return sorted[Math.min(sorted.length - 1, (int) (p * sorted.length))];
    }
}
