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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.local.Node.Id;

/**
 * The relation gene (Track A R55; R-coverage.md Part C; semantics in A-control.md "The relation gene"): per planned
 * recovery R of X and key index k of X shared with a conflicting planned transaction, a keyed value naming a
 * relationship between X and a partner at R's quorum, compiled into anchors (R's start, a coordinator's start) and
 * knowledge-relative cut heads (REACHED/UNREACHED of another transaction's phase). Off (no weight positive): nothing is
 * drawn or computed.
 */
public final class Relations
{
    public enum Value
    {
        NONE, LATE_BLIND_DECIDED, LATE_BLIND_ACCEPTED, EARLY_ABOVE_DEP;

        boolean late() { return this == LATE_BLIND_DECIDED || this == LATE_BLIND_ACCEPTED; }
    }

    /** the kinds a hold may hold (see {@link Schedule.Options#holdKindWeights}), in its weights' order */
    static final Levels.RoundKind[] HOLD_KIND_VALUES = { Levels.RoundKind.PRE_ACCEPT, Levels.RoundKind.ACCEPT, Levels.RoundKind.COMMIT };
    static final Schedule.Vocabulary HOLD_KINDS = new Schedule.Vocabulary()
    {
        public int size() { return 3; }
        public int indexOf(String token)
        {
            for (int i = 0 ; i < 3 ; ++i) if (RoundEngine.Anchor.KINDS[HOLD_KIND_VALUES[i].ordinal()].equals(token)) return i;
            throw new IllegalArgumentException(token + " is not a hold kind (PA, AC, CM)");
        }
    };

    /** a planned recovery's hold (A-control.md "The hold across a recovery"): A's rounds of the kind, held to each recipient until R's BeginRecovery reaches it */
    static final class Hold
    {
        final String recovery, holder;
        final int x;
        final Levels.RoundKind kind;
        /** whether every recipient is in scope (else the rest outside the cut) */
        final boolean all;

        Hold(String recovery, String holder, int x, Levels.RoundKind kind, boolean all)
        {
            this.recovery = recovery; this.holder = holder; this.x = x; this.kind = kind; this.all = all;
        }

        @Override
        public String toString()
        {
            return recovery + " holds " + holder + '/' + RoundEngine.Anchor.KINDS[kind.ordinal()] + (all ? " all" : " rest");
        }
    }

    /** @return the run's holds, keyed draws per planned recovery (empty unless {@link Schedule#holdChance} > 0) */
    static List<Hold> holds(Schedule schedule, Map<String, Integer> counts)
    {
        List<Hold> holds = new ArrayList<>();
        if (schedule.holdChance <= 0) return holds;
        for (Schedule.FlowGenes flow : schedule.flows)
        {
            if (flow.type != Schedule.FlowType.REC) continue;
            String label = flow.label();
            java.util.function.ToDoubleFunction<String> u = w -> RoundEngine.unitOf(RoundEngine.mixKey(schedule.levelsSeed ^ RoundEngine.mixKey(w.hashCode())));
            if (u.applyAsDouble("hold:" + label) >= schedule.holdChance) continue;
            String holder = flow.index > 1 && u.applyAsDouble("hold:" + label + ":prev") < 0.5 ? "T" + flow.op + '.' + Schedule.FlowType.REC + (flow.index - 1) : "T" + flow.op + '.' + Schedule.FlowType.COORD;
            Levels.RoundKind kind = HOLD_KIND_VALUES[RoundEngine.pickOf(schedule.holdKindWeights, u.applyAsDouble("hold:" + label + ":kind"))];
            boolean all = u.applyAsDouble("hold:" + label + ":all") < schedule.holdAllChance;
            Hold hold = new Hold(label, holder, flow.op, kind, all);
            holds.add(hold);
            counts.merge("hold drawn " + (holder.endsWith("COORD") ? "coordinator" : "previous recovery") + ' ' + RoundEngine.Anchor.KINDS[kind.ordinal()] + (all ? " all" : " rest"), 1, Integer::sum);
        }
        return holds;
    }

    /** LATE_BLIND_DECIDED's spread: how many of R's quorum know L's decision (ONE, SOME, ALL) */
    static final String[] SPREADS = { "ONE", "SOME", "ALL" };
    static final float[] SPREAD_WEIGHTS = { 0.4f, 0.3f, 0.3f };

    /** the relation gene's anchor points on the partner's coordinator rounds, beyond OTHER_COORD_ANCHORS (R-coverage.md C.4 A) */
    static final RoundEngine.AnchorSet RELATION_ANCHORS = new RoundEngine.AnchorSet("relation",
        RoundEngine.point(Levels.RoundKind.ACCEPT, 'd', Levels.Level.QUORUM), RoundEngine.point(Levels.RoundKind.COMMIT, 'd', Levels.Level.ONE),
        RoundEngine.point(Levels.RoundKind.COMMIT, 'd', Levels.Level.QUORUM_1), RoundEngine.point(Levels.RoundKind.COMMIT, 'd', Levels.Level.ALL),
        // (the existing points the gene also uses)
        RoundEngine.point(Levels.RoundKind.ACCEPT, 'd', Levels.Level.ONE), RoundEngine.point(Levels.RoundKind.PRE_ACCEPT, 's', Levels.Level.NONE),
        RoundEngine.point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.ONE));

    static final int AC_QUORUM = 0, CM_ONE = 1, CM_QUORUM_1 = 2, CM_ALL = 3, AC_ONE = 4, X_PA_SENT = 5, X_PA_ONE = 6;

    /** @return the anchor on op's rounds at RELATION_ANCHORS' point i (in some shard: levelMet's any-shard) */
    static RoundEngine.Anchor anchorAt(int op, int i)
    {
        RoundEngine.AnchorPoint a = RELATION_ANCHORS.at(i);
        return new RoundEngine.Anchor(op, a.kind, a.side, a.level, false);
    }

    /** one gene, as drawn and compiled (see {@link RoundEngine#relationRequests}) */
    public static final class Request
    {
        /** R's label, X's op, the key index (in X's plan keys) and the key */
        public final String label;
        public final int x, k, key;
        public final Value value;
        /** LATE_BLIND_DECIDED's spread, else null */
        public final @Nullable String spread;
        /** the partner's op, or -1 if void */
        public final int partner;
        /** why the gene is void (its value then NONE in effect), or null */
        public final @Nullable String voidReason;
        /** the anchors it set (R's and a coordinator's), as specs, or null if another gene had set them */
        public @Nullable String anchor, coordinatorAnchor;

        Request(String label, int x, int k, int key, Value value, @Nullable String spread, int partner, @Nullable String voidReason)
        {
            this.label = label; this.x = x; this.k = k; this.key = key; this.value = value; this.spread = spread; this.partner = partner; this.voidReason = voidReason;
        }

        @Override
        public String toString()
        {
            return label + ' ' + k + ' ' + value + (spread != null ? "/" + spread : "") + ' ' + (voidReason != null ? "void(" + voidReason + ')' : "T" + partner)
                   + (anchor != null ? " anchor " + anchor : "") + (coordinatorAnchor != null ? " coord " + coordinatorAnchor : "");
        }
    }

    /** a head: on the rounds of {@code op} of the kind (its coordinator's at ballot 0, or the flow {@code flowLabel}'s), in the shard holding {@code key} */
    static final class Head
    {
        final int op, key;
        final Levels.RoundKind kind;
        final @Nullable String flowLabel;
        final Value value;
        final String name;
        /** the predicates, given the round's shard members (for ONE's keyed member) */
        final java.util.function.Function<List<Id>, List<Predicate<Id>>> predicates;

        Head(int op, int key, Levels.RoundKind kind, @Nullable String flowLabel, Value value, String name, java.util.function.Function<List<Id>, List<Predicate<Id>>> predicates)
        {
            this.op = op; this.key = key; this.kind = kind; this.flowLabel = flowLabel; this.value = value; this.name = name; this.predicates = predicates;
        }
    }

    final Schedule schedule;
    final ScheduleContext context;
    final Map<String, Integer> counts;
    final List<Request> requests = new ArrayList<>();
    /** the anchors the genes set, by flow label */
    final Map<String, RoundEngine.Anchor> anchors = new HashMap<>();
    final List<Head> heads = new ArrayList<>();

    Relations(Schedule schedule, ScheduleContext context, Map<String, Integer> counts)
    {
        this.schedule = schedule;
        this.context = context;
        this.counts = counts;
    }

    static boolean on(Schedule schedule)
    {
        return schedule.relationWeights != null || !schedule.relationGenes.isEmpty();
    }

    private double u(String what)
    {
        return RoundEngine.unitOf(RoundEngine.mixKey(schedule.levelsSeed ^ RoundEngine.mixKey(what.hashCode())));
    }

    /** @return the run's value weights (NONE first): NONE at least 0.2; a focus run's one value 0.6, NONE 0.3, the rest 0.1 */
    float[] weights()
    {
        Value[] values = Value.values();
        float[] w = new float[values.length];
        float[] given = schedule.relationWeights;
        float sum = 0;
        for (int i = 1 ; i < w.length ; ++i) { w[i] = given == null || i - 1 >= given.length ? 0 : Math.max(0, given[i - 1]); sum += w[i]; }
        if (sum > 0.8f) { for (int i = 1 ; i < w.length ; ++i) w[i] *= 0.8f / sum; sum = 0.8f; }
        w[0] = 1 - sum;
        if (sum > 0 && schedule.relFocusChance > 0 && u("relation:focus") < schedule.relFocusChance)
        {
            float[] non = w.clone();
            non[0] = 0;
            int focus = RoundEngine.pickOf(non, u("relation:focus:value"));
            float rest = sum - w[focus];
            float[] f = new float[w.length];
            f[0] = 0.3f;
            f[focus] = rest > 0 ? 0.6f : 0.7f;
            for (int i = 1 ; i < w.length ; ++i) if (i != focus && rest > 0) f[i] = 0.1f * w[i] / rest;
            counts.merge("relation focus " + values[focus], 1, Integer::sum);
            return f;
        }
        return w;
    }

    /** draw and compile every gene of the run (once, in flow order and keys ascending) */
    void compute()
    {
        float[] w = weights();
        Value[] values = Value.values();
        for (Schedule.FlowGenes flow : schedule.flows)
        {
            if (flow.type != Schedule.FlowType.REC || flow.op >= context.txnCount()) continue;
            int x = flow.op;
            int[] keys = context.keys(x);
            if (keys == null) continue;
            String label = flow.label();
            List<Value> drawnHere = new ArrayList<>();
            for (int k = 0 ; k < keys.length ; ++k)
            {
                String gene = "relation:" + label + ':' + k;
                String explicit = schedule.relationGenes.get(label + ':' + k);
                Value value;
                String spread = null;
                int partner = Integer.MIN_VALUE;
                if (explicit != null)
                {
                    String[] t = explicit.split(" ");
                    String[] vs = t[0].split("/");
                    value = Value.valueOf(vs[0]);
                    if (vs.length > 1) spread = vs[1];
                    if (t.length > 1) partner = Integer.parseInt(t[1].startsWith("T") ? t[1].substring(1) : t[1]);
                }
                else
                {
                    double u = u(gene);
                    value = values[RoundEngine.pickOf(w, u)];
                    if (value != Value.NONE && drawnHere.contains(value) && schedule.relContrast > 0 && u(gene + ":contrast") < schedule.relContrast)
                    {
                        float[] without = w.clone();
                        without[value.ordinal()] = 0;
                        value = values[RoundEngine.pickOf(without, u)];
                        counts.merge("relation contrast redrawn", 1, Integer::sum);
                    }
                    if (value == Value.LATE_BLIND_DECIDED) spread = SPREADS[RoundEngine.pickOf(SPREAD_WEIGHTS, u(gene + ":spread"))];
                }
                if (value == Value.NONE) { counts.merge("relation NONE", 1, Integer::sum); continue; }
                drawnHere.add(value);
                counts.merge("relation request " + value + (spread != null ? "/" + spread : ""), 1, Integer::sum);
                // the partner: by order (later or earlier), key (X's key k), kind (a conflicting pair: either a write)
                List<Integer> pool = new ArrayList<>();
                for (int y = 0 ; y < context.txnCount() ; ++y)
                {
                    if (y == x || (value.late() ? y < x : y > x)) continue;
                    int[] ky = context.keys(y);
                    boolean shares = ky == null;
                    if (ky != null) for (int key : ky) shares |= key == keys[k];
                    if (shares && (context.isWrite(x) || context.isWrite(y))) pool.add(y);
                }
                String why = null;
                if (partner == Integer.MIN_VALUE)
                {
                    if (pool.isEmpty()) why = value.late() ? "no later conflicting on key" : "no earlier conflicting on key";
                    else partner = pool.get(Math.min(pool.size() - 1, (int) (u(gene + ":partner") * pool.size())));
                }
                if (why != null)
                {
                    counts.merge("relation void " + value + ' ' + why, 1, Integer::sum);
                    requests.add(new Request(label, x, k, keys[k], value, spread, -1, why));
                    continue;
                }
                Request request = new Request(label, x, k, keys[k], value, spread, partner, null);
                requests.add(request);
                compile(request, flow, gene);
            }
        }
    }

    private void compile(Request r, Schedule.FlowGenes flow, String gene)
    {
        int x = r.x, p = r.partner;
        String xl = "T" + x, pl = "T" + p;
        boolean coin = u(gene + ":anchor") < 0.5;
        RoundEngine.Anchor own, coord = null;
        String coordLabel = null;
        switch (r.value)
        {
            default: throw new AssertionError();
            case LATE_BLIND_DECIDED:
            case LATE_BLIND_ACCEPTED:
            {
                // (L = p: starts once X's PreAccept is sent or delivered to one, and its PreAccept reaches first those X's has not)
                coordLabel = pl + ".COORD";
                coord = anchorAt(x, coin ? X_PA_SENT : X_PA_ONE);
                heads.add(new Head(p, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "L/PA UNREACHED(X,PA)", m -> List.of(id -> !roles().voted(xl, id))));
                if (r.value == Value.LATE_BLIND_DECIDED)
                {
                    own = anchorAt(p, "ONE".equals(r.spread) ? CM_ONE : "ALL".equals(r.spread) ? CM_ALL : CM_QUORUM_1);
                    if ("ONE".equals(r.spread))
                    {
                        double unit = u(gene + ":one");
                        heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR ONE(REACHED(L,CM))", members -> {
                            List<Id> decided = new ArrayList<>();
                            for (Id id : members) if (roles().decided(pl, id)) decided.add(id);
                            if (decided.isEmpty()) return List.of(id -> false, id -> !roles().decided(pl, id));
                            Collections.sort(decided);
                            Id one = decided.get(Math.min(decided.size() - 1, (int) (unit * decided.size())));
                            return List.of(one::equals, id -> !roles().decided(pl, id));
                        }));
                    }
                    else heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(L,CM)", m -> List.of(id -> roles().decided(pl, id))));
                }
                else
                {
                    own = anchorAt(p, AC_QUORUM);
                    heads.add(new Head(p, r.key, Levels.RoundKind.COMMIT, null, r.value, "L/CM UNREACHED(X,BR)", m -> List.of(id -> !roles().promised(xl, -1, id))));
                    heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(L,AC)&UNREACHED(L,CM)", m -> List.of(id -> roles().acceptedLatest(pl, id) && !roles().decided(pl, id))));
                }
                break;
            }
            case EARLY_ABOVE_DEP:
            {
                // (X starts once E's PreAccept is sent; E's PreAccept reaches first those X's has: E above t0(X), witnessing X)
                coordLabel = xl + ".COORD";
                coord = anchorAt(p, X_PA_SENT);
                heads.add(new Head(p, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "E/PA REACHED(X,PA)", m -> List.of(id -> roles().voted(xl, id))));
                own = anchorAt(p, coin ? AC_ONE : AC_QUORUM);
                heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(E,AC)", m -> List.of(id -> roles().acceptedLatest(pl, id))));
                break;
            }
        }
        if (anchors.containsKey(r.label) || schedule.anchorGenes.containsKey(r.label)) counts.merge("relation anchor taken " + r.value + " R", 1, Integer::sum);
        else { anchors.put(r.label, own); r.anchor = own.spec(); }
        if (coord != null)
        {
            if (anchors.containsKey(coordLabel) || schedule.anchorGenes.containsKey(coordLabel)) counts.merge("relation anchor taken " + r.value + " coordinator", 1, Integer::sum);
            else { anchors.put(coordLabel, coord); r.coordinatorAnchor = coordLabel + '=' + coord.spec(); }
        }
    }

    /** the engine's roles, once it has them */
    java.util.function.Supplier<Roles> rolesSupplier;

    private Roles roles()
    {
        return rolesSupplier.get();
    }

    /**
     * @return for a round at its event, the relation heads by shard index ({@code -1}: every shard), or null if none
     *         applies; counts whether each head had a member
     */
    @Nullable Map<Integer, List<Predicate<Id>>> headsFor(Round round, @Nullable String flowLabel, int op, java.util.Collection<Id> recipients)
    {
        Map<Integer, List<Predicate<Id>>> result = null;
        for (Head h : heads)
        {
            if (h.op != op || h.kind != round.roundKind) continue;
            if (h.flowLabel == null ? (round.flow.kind != Flow.Kind.COORD || round.ballot != 0) : !h.flowLabel.equals(flowLabel)) continue;
            int ki = -1;
            int[] keys = context.keys(op);
            if (keys != null) for (int i = 0 ; i < keys.length ; ++i) if (keys[i] == h.key) ki = i;
            int si = ki < 0 ? -1 : context.shardOfKey(op, ki);
            List<accord.topology.Shard> shards = context.shards(op);
            List<Id> members = new ArrayList<>();
            for (Id id : recipients) if (si < 0 || shards.get(si).contains(id)) members.add(id);
            if (round.flow.node != null && !members.contains(round.flow.node) && (si < 0 || shards.get(si).contains(round.flow.node))) members.add(round.flow.node);
            List<Predicate<Id>> preds = h.predicates.apply(members);
            boolean any = false;
            for (Id id : members) any |= preds.get(0).test(id);
            counts.merge("relation head " + h.value + ' ' + h.name + (any ? " enacted" : " empty"), 1, Integer::sum);
            if (result == null) result = new LinkedHashMap<>();
            if (result.containsKey(si)) { counts.merge("relation head shard shared", 1, Integer::sum); continue; }
            result.put(si, preds);
        }
        return result;
    }
}
