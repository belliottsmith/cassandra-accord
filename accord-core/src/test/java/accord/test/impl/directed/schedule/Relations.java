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
        NONE, LATE_BLIND_DECIDED, LATE_BLIND_ACCEPTED, EARLY_ABOVE_DEP, EARLY_ABOVE_BLIND_DECIDES, EARLY_COMMITTED_BLIND, BRIDGE, PRIVILEGED_BLIND;

        /** whether the partner is later than X (else earlier) */
        boolean late() { return this == LATE_BLIND_DECIDED || this == LATE_BLIND_ACCEPTED || this == BRIDGE || this == PRIVILEGED_BLIND; }
        /** whether the value needs a third transaction Z (EARLY_*_BLIND: Z > X conflicting with E; BRIDGE: X < Z < L conflicting with both) */
        boolean needsThird() { return this == EARLY_ABOVE_BLIND_DECIDES || this == EARLY_COMMITTED_BLIND || this == BRIDGE; }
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
        /** the hold's name (the recovery's label, or the relation gene's), and the holder flow's label */
        final String name, holder;
        final Levels.RoundKind kind;
        /** whether every recipient is in scope (else the rest outside the cut) */
        final boolean all;
        /** the release: once the flow {@code releaseFlow} (of op {@code releaseOp}) has a round of {@code releaseKind} delivered to the recipient */
        final String releaseFlow;
        /** if non-null, the release is this anchor's being reached (a round-level condition, e.g. L's PreAccept replied by a quorum), not the per-recipient one */
        @Nullable RoundEngine.Anchor releaseAnchor;
        /** if non-null, only the recipients a PreAccept of this transaction (label) has reached at the event are in scope */
        @Nullable String onlyReachedBy;
        /** if non-null, only this recipient is in scope */
        @Nullable Id onlyNode;
        final int releaseOp;
        final Levels.RoundKind releaseKind;
        /** (R74) released after the recipient's next fetch of the transaction is answered, not on the release flow's round */
        boolean afterFetch;
        /** (R74) the holder is any flow of the transaction other than the release flow that has sent a BeginInvalidation ({@link #holder} names none) */
        boolean invalidation;

        Hold(String name, String holder, Levels.RoundKind kind, boolean all, String releaseFlow, int releaseOp, Levels.RoundKind releaseKind)
        {
            this.name = name; this.holder = holder; this.kind = kind; this.all = all;
            this.releaseFlow = releaseFlow; this.releaseOp = releaseOp; this.releaseKind = releaseKind;
        }

        @Override
        public String toString()
        {
            return name + " holds " + holder + '/' + RoundEngine.Anchor.KINDS[kind.ordinal()] + (all ? " all" : " rest") + " until " + (afterFetch ? "the recipient's fetch" : releaseFlow + "/" + releaseKind);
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
            boolean invalidation = schedule.holdInvalidationChance > 0 && u.applyAsDouble("hold:" + label + ":inv") < schedule.holdInvalidationChance;
            if (invalidation) holder = "T" + flow.op + ".INVALIDATION";
            Hold hold = new Hold(label, holder, kind, all, label, flow.op, Levels.RoundKind.RECOVER);
            hold.invalidation = invalidation;
            hold.afterFetch = schedule.holdReleaseWeights != null && RoundEngine.pickOf(schedule.holdReleaseWeights, u.applyAsDouble("hold:" + label + ":release")) == 1;
            holds.add(hold);
            counts.merge("hold drawn " + (invalidation ? "invalidation" : holder.endsWith("COORD") ? "coordinator" : "previous recovery") + ' ' + RoundEngine.Anchor.KINDS[kind.ordinal()] + (all ? " all" : " rest")
                         + (hold.afterFetch ? " release AFTER_FETCH" : ""), 1, Integer::sum);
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
        /** the third transaction Z (EARLY_*_BLIND, BRIDGE), or -1 */
        public int third = -1;
        /** if non-negative, the partner R's anchor and heads moved to (TxnId order inverted; the new request follows in the list) */
        public int reresolvedTo = -1;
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
            return label + ' ' + k + ' ' + value + (spread != null ? "/" + spread : "") + ' ' + (voidReason != null ? "void(" + voidReason + ')' : "T" + partner + (third >= 0 ? " T" + third : ""))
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
                int partner = Integer.MIN_VALUE, explicitThird = -1;
                if (explicit != null)
                {
                    String[] t = explicit.split(" ");
                    String[] vs = t[0].split("/");
                    value = Value.valueOf(vs[0]);
                    if (vs.length > 1) spread = vs[1];
                    if (t.length > 1) partner = Integer.parseInt(t[1].startsWith("T") ? t[1].substring(1) : t[1]);
                    if (t.length > 2) explicitThird = Integer.parseInt(t[2].startsWith("T") ? t[2].substring(1) : t[2]);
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
                boolean sameCoordinator = false;
                for (int y = 0 ; y < context.txnCount() ; ++y)
                {
                    if (y == x || (value.late() ? y < x : y > x)) continue;
                    int[] ky = context.keys(y);
                    boolean shares = ky == null;
                    if (ky != null) for (int key : ky) shares |= key == keys[k];
                    // (R58, compilation 2: a later L coordinated at X's node witnesses X by its own vote, so is no partner for a blind value)
                    boolean blindable = schedule.relVersion < 2 || !value.late() || !context.coordinator(y).equals(context.coordinator(x));
                    if (shares && (context.isWrite(x) || context.isWrite(y)) && (!value.needsThird() || !thirds(value, x, y, keys[k]).isEmpty()))
                    {
                        if (blindable) pool.add(y);
                        else sameCoordinator = true;
                    }
                }
                String why = null;
                if (partner == Integer.MIN_VALUE)
                {
                    if (pool.isEmpty() && sameCoordinator) why = "only later conflicting coordinated at X's node";
                    else if (pool.isEmpty()) why = (value.late() ? "no later conflicting on key" : "no earlier conflicting on key") + (value.needsThird() ? " with a third" : "");
                    else partner = pool.get(Math.min(pool.size() - 1, (int) (u(gene + ":partner") * pool.size())));
                }
                if (why != null)
                {
                    counts.merge("relation void " + value + ' ' + why, 1, Integer::sum);
                    requests.add(new Request(label, x, k, keys[k], value, spread, -1, why));
                    continue;
                }
                Request request = new Request(label, x, k, keys[k], value, spread, partner, null);
                if (value.needsThird())
                {
                    List<Integer> thirds = thirds(value, x, partner, keys[k]);
                    request.third = explicitThird >= 0 ? explicitThird : thirds.isEmpty() ? -1 : thirds.get(Math.min(thirds.size() - 1, (int) (u(gene + ":third") * thirds.size())));
                    if (request.third < 0)
                    {
                        counts.merge("relation void " + value + " no third on key", 1, Integer::sum);
                        requests.add(new Request(label, x, k, keys[k], value, spread, -1, "no third on key"));
                        continue;
                    }
                }
                requests.add(request);
                genes.put(request, gene);
                compile(request, flow, gene);
            }
        }
    }

    private boolean conflictOnKey(int a, int b, int key)
    {
        int[] kb = context.keys(b);
        boolean shares = kb == null;
        if (kb != null) for (int kk : kb) shares |= kk == key;
        return shares && (context.isWrite(a) || context.isWrite(b));
    }

    /** @return the candidate thirds Z, in op order: EARLY_*_BLIND (p = E) Z > X conflicting with E on the key; BRIDGE (p = L) X < Z < L conflicting with X and L */
    List<Integer> thirds(Value value, int x, int p, int key)
    {
        List<Integer> result = new ArrayList<>();
        for (int z = 0 ; z < context.txnCount() ; ++z)
        {
            if (z == x || z == p) continue;
            if (value == Value.BRIDGE ? (z > x && z < p && conflictOnKey(x, z, key) && conflictOnKey(p, z, key)) : (z > x && conflictOnKey(p, z, key)))
                result.add(z);
        }
        return result;
    }

    /** relation holds (EARLY_*_BLIND: E's PreAccept held to each recipient until Z's has reached it), for the engine */
    final List<Hold> holds = new ArrayList<>();

    /** @return a hold of the holder's PreAccept (every recipient, or those {@code reachedBy}'s PreAccept has reached, or one node) until op has sent a decision round */
    private Hold untilDecided(String name, String holder, int op, @Nullable String reachedBy, @Nullable Id node)
    {
        return untilDecided(name, holder, Levels.RoundKind.PRE_ACCEPT, op, reachedBy, node);
    }

    /** @return a hold of the holder's rounds of the kind (as above) until op has sent a decision round */
    private Hold untilDecided(String name, String holder, Levels.RoundKind kind, int op, @Nullable String reachedBy, @Nullable Id node)
    {
        Hold h = new Hold(name, holder, kind, true, "T" + op + ".COORD", op, kind);
        h.releaseAnchor = new RoundEngine.Anchor(op, Levels.RoundKind.COMMIT, 's', Levels.Level.NONE, false);
        h.onlyReachedBy = reachedBy;
        h.onlyNode = node;
        return h;
    }

    /** each compiled request's gene key (for {@link #reresolve}) */
    final Map<Request, String> genes = new java.util.IdentityHashMap<>();

    /** @return the non-void request that set R's anchor, or null */
    @Nullable Request anchoring(String label)
    {
        for (Request r : requests) if (r.label.equals(label) && r.anchor != null) return r;
        return null;
    }

    /**
     * @return for a request whose partner's TxnId order against X's is inverted (both issued), a request on another
     *         partner of the same pool in the requested order, issued, compiled with R's anchor and heads replacing the
     *         old (R57, D.3); null if none (the old one kept)
     */
    @Nullable Request reresolve(Request r, Schedule.FlowGenes flow)
    {
        accord.primitives.TxnId tx = context.txnId(r.x);
        if (tx == null || r.value.needsThird()) return null;
        List<Integer> pool = new ArrayList<>();
        for (int y = 0 ; y < context.txnCount() ; ++y)
        {
            accord.primitives.TxnId ty = context.txnId(y);
            if (y == r.x || y == r.partner || ty == null || (r.value.late() ? ty.compareTo(tx) < 0 : ty.compareTo(tx) > 0)) continue;
            if (conflictOnKey(r.x, y, r.key)) pool.add(y);
        }
        if (pool.isEmpty()) return null;
        String gene = genes.get(r);
        int p = pool.get(Math.min(pool.size() - 1, (int) (u(gene + ":reresolve") * pool.size())));
        Request again = new Request(r.label, r.x, r.k, r.key, r.value, r.spread, p, null);
        anchors.remove(r.label);
        compile(again, flow, gene + ":reresolve");
        requests.add(again);
        genes.put(again, gene + ":reresolve");
        r.anchor = null;
        r.reresolvedTo = p;
        return again;
    }

    private void compile(Request r, Schedule.FlowGenes flow, String gene)
    {
        List<Object[]> coords = new ArrayList<>();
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
                coord = anchorAt(x, coin || schedule.relVersion >= 2 ? X_PA_SENT : X_PA_ONE);
                if (schedule.relVersion >= 2)
                {
                    // (R57, D.3: X's PreAccept held from every recipient until L's PreAccept phase is over, so L's
                    //  voters lack X; then delivered at once)
                    Hold hold = new Hold(gene, xl + ".COORD", Levels.RoundKind.PRE_ACCEPT, true, pl + ".COORD", p, Levels.RoundKind.PRE_ACCEPT);
                    // (released once L has decided: L has sent a Commit, Stable or Apply; an Accept's replies add deps too)
                    hold.releaseAnchor = new RoundEngine.Anchor(p, Levels.RoundKind.COMMIT, 's', Levels.Level.NONE, false);
                    holds.add(hold);
                    // (and L's PreAccept to those X's has reached, e.g. X's coordinator, held until then: its
                    //  quorum is of the others: L's deps are the union of its voters')
                    Hold own2 = new Hold(gene + ":L", pl + ".COORD", Levels.RoundKind.PRE_ACCEPT, true, pl + ".COORD", p, Levels.RoundKind.PRE_ACCEPT);
                    own2.releaseAnchor = hold.releaseAnchor;
                    own2.onlyReachedBy = xl;
                    holds.add(own2);
                    if (schedule.relVersion >= 4)
                    {
                        // (R60: and L's Accept to those too: an Accept's replies add deps, so X's node's reply alone lets
                        //  L witness X; traced at R60 in ~30% of LATE_BLIND_DECIDED genes)
                        Hold own3 = new Hold(gene + ":LA", pl + ".COORD", Levels.RoundKind.ACCEPT, true, pl + ".COORD", p, Levels.RoundKind.ACCEPT);
                        own3.releaseAnchor = hold.releaseAnchor;
                        own3.onlyReachedBy = xl;
                        holds.add(own3);
                    }
                }
                heads.add(new Head(p, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "L/PA UNREACHED(X,PA)", m -> List.of(id -> !roles().voted(xl, id))));
                if (r.value == Value.LATE_BLIND_DECIDED)
                {
                    own = anchorAt(p, "ONE".equals(r.spread) ? CM_ONE : "ALL".equals(r.spread) ? CM_ALL : CM_QUORUM_1);
                    if ("ONE".equals(r.spread))
                        heads.add(oneDecided(x, r, pl, gene, "R/BR ONE(REACHED(L,CM))"));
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
            case EARLY_ABOVE_BLIND_DECIDES:
            case EARLY_COMMITTED_BLIND:
            {
                // (E = p < X < Z: X starts once E's PreAccept is sent, Z once X's; E's PreAccept held to every recipient
                //  until Z's has reached it, Z's first where X's has not: E above t0(Z) > t0(X), its deps without X)
                int z = r.third;
                String zl = "T" + z;
                coordLabel = xl + ".COORD";
                coord = anchorAt(p, X_PA_SENT);
                coords.add(new Object[] { zl + ".COORD", anchorAt(x, X_PA_SENT) });
                holds.add(new Hold(gene, pl + ".COORD", Levels.RoundKind.PRE_ACCEPT, true, zl + ".COORD", z, Levels.RoundKind.PRE_ACCEPT));
                if (schedule.relVersion >= 2)
                    // (R58: X's PreAccept held from every recipient until E has decided, so E's voters lack X)
                    holds.add(untilDecided(gene + ":X", xl + ".COORD", p, null, null));
                heads.add(new Head(z, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "Z/PA UNREACHED(X,PA)", m -> List.of(id -> !roles().voted(xl, id))));
                if (r.value == Value.EARLY_ABOVE_BLIND_DECIDES)
                {
                    own = anchorAt(p, AC_QUORUM);
                    heads.add(new Head(p, r.key, Levels.RoundKind.COMMIT, null, r.value, "E/CM UNREACHED(X,BR)", m -> List.of(id -> !roles().promised(xl, -1, id))));
                    heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(E,AC)&UNREACHED(E,CM)", m -> List.of(id -> roles().acceptedLatest(pl, id) && !roles().decided(pl, id))));
                }
                else
                {
                    own = anchorAt(p, CM_ONE);
                    heads.add(oneDecided(x, r, pl, gene, "R/BR ONE(REACHED(E,CM))"));
                }
                break;
            }
            case BRIDGE:
            {
                // (X < Z < L = p: Z starts once X's PreAccept is delivered to one and reaches first X's voters; L once Z's,
                //  first where Z's has and X's has not; R once L's Commit is delivered to one, first at L's deciders)
                int z = r.third;
                String zl = "T" + z;
                coordLabel = zl + ".COORD";
                coord = anchorAt(x, X_PA_ONE);
                coords.add(new Object[] { pl + ".COORD", anchorAt(z, X_PA_ONE) });
                heads.add(new Head(z, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "Z/PA REACHED(X,PA)", m -> List.of(id -> roles().voted(xl, id))));
                heads.add(new Head(p, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "L/PA REACHED(Z,PA)&UNREACHED(X,PA)", m -> List.of(id -> roles().voted(zl, id) && !roles().voted(xl, id), id -> !roles().voted(xl, id))));
                own = anchorAt(p, CM_ONE);
                heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(L,CM)", m -> List.of(id -> roles().decided(pl, id))));
                if (schedule.relVersion >= 2)
                    // (R58: L's PreAccept held from the recipients X's has reached until L has decided: L witnesses Z, not X)
                {
                    holds.add(untilDecided(gene + ":L", pl + ".COORD", p, xl, null));
                    if (schedule.relVersion >= 4)
                    {
                        // (R60: and L's Accept to those too, whose replies add deps)
                        holds.add(untilDecided(gene + ":LA", pl + ".COORD", Levels.RoundKind.ACCEPT, p, xl, null));
                    }
                }
                break;
            }
            case PRIVILEGED_BLIND:
            {
                // (L = p: starts once X's PreAccept is sent, X's PreAccept first at all but L's coordinator, so L's
                //  coordinator's own vote lacks X; R once L's PreAccept is delivered to one, first at L's voters)
                Id lc = context.coordinator(p);
                coordLabel = pl + ".COORD";
                coord = anchorAt(x, X_PA_SENT);
                heads.add(new Head(x, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "X/PA not L's coordinator", m -> List.of(id -> !id.equals(lc))));
                own = anchorAt(p, X_PA_ONE);
                if (schedule.relVersion >= 2)
                    // (R58: X's PreAccept held from L's coordinator until L has decided: its own vote lacks X)
                    holds.add(untilDecided(gene + ":X", xl + ".COORD", p, null, lc));
                heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(L,PA)", m -> {
                    accord.primitives.TxnId t = context.txnId(p);
                    if (t != null) counts.merge("relation PRIVILEGED_BLIND L privileged " + (t.fastPath().name().contains("rivileged") ? "yes" : "no"), 1, Integer::sum);
                    return List.of(id -> roles().voted(pl, id));
                }));
                break;
            }
            case EARLY_ABOVE_DEP:
            {
                // (X starts once E's PreAccept is sent; E's PreAccept reaches first those X's has: E above t0(X), witnessing X)
                coordLabel = xl + ".COORD";
                coord = anchorAt(p, X_PA_SENT);
                heads.add(new Head(p, r.key, Levels.RoundKind.PRE_ACCEPT, null, r.value, "E/PA REACHED(X,PA)", m -> List.of(id -> roles().voted(xl, id))));
                if (schedule.relVersion >= 5)
                {
                    // (R62, compilation 5, R-coverage.md E.5: E's PreAccept deps are bounded by t0(E), so X enters E's deps
                    //  only at E's Commit (the union of the AcceptReplies' deps, computed up to executeAt): R at E's Commit
                    //  delivered to one or quorum-minus-one, first at E's committed-not-stable replicas; E's decision rounds
                    //  (its Stable) first outside R's promises)
                    own = anchorAt(p, coin ? CM_ONE : CM_QUORUM_1);
                    heads.add(new Head(p, r.key, Levels.RoundKind.COMMIT, null, r.value, "E/CM UNREACHED(X,BR)", m -> List.of(id -> !roles().promised(xl, -1, id))));
                    heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(E,CM)&UNSTABLE(E)", m -> List.of(id -> roles().decided(pl, id) && !roles().stable(pl, id), id -> roles().decided(pl, id))));
                    break;
                }
                own = anchorAt(p, coin ? AC_ONE : AC_QUORUM);
                heads.add(new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, "R/BR REACHED(E,AC)", m -> List.of(id -> roles().acceptedLatest(pl, id))));
                break;
            }
        }
        if (schedule.relVersion >= 3 && (own.kind == Levels.RoundKind.ACCEPT || own.kind == Levels.RoundKind.COMMIT))
            own.anyFlow = true; // (R59: the partner's Accept or decision by any flow, as the oracle sees it)
        if (anchors.containsKey(r.label) || schedule.anchorGenes.containsKey(r.label)) counts.merge("relation anchor taken " + r.value + " R", 1, Integer::sum);
        else { anchors.put(r.label, own); r.anchor = own.spec(); }
        for (Object[] c : coords)
        {
            String l = (String) c[0];
            RoundEngine.Anchor a = (RoundEngine.Anchor) c[1];
            if (anchors.containsKey(l) || schedule.anchorGenes.containsKey(l)) counts.merge("relation anchor taken " + r.value + " coordinator", 1, Integer::sum);
            else anchors.put(l, a);
        }
        if (coord != null)
        {
            if (anchors.containsKey(coordLabel) || schedule.anchorGenes.containsKey(coordLabel)) counts.merge("relation anchor taken " + r.value + " coordinator", 1, Integer::sum);
            else { anchors.put(coordLabel, coord); r.coordinatorAnchor = coordLabel + '=' + coord.spec(); }
        }
    }

    /** @return R's BeginRecovery head: exactly one member that knows the partner's decision (keyed among them), then those that do not */
    private Head oneDecided(int x, Request r, String pl, String gene, String name)
    {
        double unit = u(gene + ":one");
        return new Head(x, r.key, Levels.RoundKind.RECOVER, r.label, r.value, name, members -> {
            List<Id> decided = new ArrayList<>();
            for (Id id : members) if (roles().decided(pl, id)) decided.add(id);
            if (decided.isEmpty()) return List.of(id -> false, id -> !roles().decided(pl, id));
            Collections.sort(decided);
            Id one = decided.get(Math.min(decided.size() - 1, (int) (unit * decided.size())));
            return List.of(one::equals, id -> !roles().decided(pl, id));
        });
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
