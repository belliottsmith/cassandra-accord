package accord.test.impl.directed.schedule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;

import accord.api.TopologySorter;
import accord.impl.SizeOfIntersectionSorter;
import accord.local.Node.Id;
import accord.messages.Request;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedNetwork;
import accord.test.impl.directed.DirectedSimulation;
import accord.topology.ShardSelection;
import accord.topology.Topologies;
import accord.topology.Topology;

/**
 * The schedule director's choice of sources (plans/tracks/R-interleaving.md 4.6, step 0 of its plan; option
 * {@code -schedule-sources sorter}): a {@link TopologySorter} per node, which orders the candidates of every "ask one
 * replica, then the next" coordination (reads, ephemeral reads, the CheckStatus family behind fetches and recovery
 * starts, recovery awaits: the callers of {@code ReadTracker.trySendMore}) by a rank over the candidates' actual
 * knowledge of the transaction, then by shard coverage (as {@link SizeOfIntersectionSorter}), then by a keyed hash
 * of the node id (in place of the id order of equal coverage).
 * <p>
 * The sorter knows its node, not the transaction: it binds, at its first sort, to the event being processed (the
 * director's last decision: its node and transaction), and to the coordination's kind (found on the stack, from the
 * coordination's class). Without a context (an event at another node, or of no transaction), or for a coordination of
 * another kind, it sorts as {@link SizeOfIntersectionSorter}, counted. When the node then sends its next request, the
 * request's transaction is checked against the bound one: mismatches are counted (R's open question 13: on a mismatch
 * the sort fell back to nothing better than its rank; the API is changed only if mismatches are frequent).
 * <p>
 * A coordination's rank head is drawn once (retries follow the same rank), among the roles some candidate has, by a
 * keyed draw: {@code mix(seed ^ salt("src:T<op>.<KIND>") ^ hash(T<op>, kind, node, the n-th such coordination))}.
 * Node status stays HEALTHY (R's open question 12).
 */
public class Sources implements DirectedSimulation.DecisionListener, DirectedNetwork.Listener
{
    /** the coordinations whose sources are sorted */
    public enum Kind { FETCH, READ, AWAIT }

    /** the roles a source may be ranked by, per kind, in the weights' order (Roles.FETCH_SOURCES, READ_SOURCES, AWAIT_SOURCES; R-simplify.md P5) */
    static Roles.RoleSet rolesOf(Kind kind)
    {
        switch (kind)
        {
            case FETCH: return Roles.FETCH_SOURCES;
            case READ: return Roles.READ_SOURCES;
            default: return Roles.AWAIT_SOURCES;
        }
    }

    /** where a cluster's nodes find the run's sources once the workload begins (null until then: the default sort) */
    public static final class Holder
    {
        @Nullable Sources sources;

        public void set(@Nullable Sources sources) { this.sources = sources; }

        public TopologySorter.Supplier supplier(Id node)
        {
            return new TopologySorter.Supplier()
            {
                @Override public TopologySorter get(Topology topology) { return new Sorter(node, new Topologies.Single(this, topology), Holder.this); }
                @Override public TopologySorter get(Topologies topologies) { return new Sorter(node, topologies, Holder.this); }
            };
        }
    }

    final Schedule schedule;
    final ScheduleContext context;
    final Rounds parts;
    final Roles roles;
    final Map<String, Integer> counts = new TreeMap<>();
    /** the n-th coordination of each key, so that a coordination's draw does not move when another's does */
    final Map<String, Integer> occurrences = new HashMap<>();
    /** per node, the sort awaiting its request, to validate the bound transaction against */
    final Map<Id, Sorter> awaitingSend = new HashMap<>();
    long call;
    @Nullable Id eventNode;
    /** the transaction of the event being processed, by its label */
    @Nullable String eventLabel;
    @Nullable String eventKind;
    static final boolean DEBUG = Boolean.getBoolean("sources.debug");

    public Sources(Schedule schedule, ScheduleContext context, Rounds parts)
    {
        this.schedule = schedule;
        this.context = context;
        this.parts = parts;
        this.roles = new Roles(parts);
    }

    /** attach to the simulation (as {@link Rounds#attach}), and to the cluster's nodes' sorters */
    public static Sources attach(DirectedSimulation simulation, Holder holder, Schedule schedule, ScheduleContext context, Rounds parts)
    {
        Sources sources = new Sources(schedule, context, parts);
        simulation.network().addListener(sources);
        simulation.addDecisionListener(sources);
        holder.set(sources);
        return sources;
    }

    void count(String what)
    {
        counts.merge(what, 1, Integer::sum);
    }

    public Map<String, Integer> counts()
    {
        return counts;
    }

    @Override
    public void onDecision(long call, @Nullable DirectedSimulation.Decision decision)
    {
        this.call = call;
        if (decision == null || decision.choice == null)
        {
            // (a clock advance: timed work runs at its nodes outside any event of the director's)
            eventNode = null;
            eventLabel = null;
            return;
        }
        eventNode = decision.choice.node();
        TxnId txnId = decision.choice.txnId();
        eventLabel = txnId == null ? null : parts.label(txnId);
        if (eventLabel == null)
        {
            // a reply, or a request's timeout: the transaction of the request's round
            Round round = decision.choice instanceof DirectedNetwork.InFlight ? parts.round((DirectedNetwork.InFlight) decision.choice)
                        : decision.choice instanceof DirectedNetwork.AwaitingReply ? parts.round((DirectedNetwork.AwaitingReply) decision.choice) : null;
            if (round != null) eventLabel = Roles.labelOf(round);
        }
        if (DEBUG) eventKind = decision.choice.kind() + (decision.choice instanceof DirectedNetwork.InFlight ? (((DirectedNetwork.InFlight) decision.choice).isReply() ? ":reply" : ":req") + ":" + ((DirectedNetwork.InFlight) decision.choice).message().type() : "");
    }

    @Override
    public void onSend(DirectedNetwork.InFlight message)
    {
        Sorter sorter = awaitingSend.remove(message.src());
        if (sorter == null || !(message.message() instanceof Request))
            return;
        TxnId sent = message.txnId();
        if (sorter.kind == null)
        {
            // sorted without a context: its retries follow the rank of the transaction it then asked about
            String label = sent == null ? null : parts.label(sent);
            if (sorter.unboundKind != null && label != null && sorter.bindTo(this, sorter.unboundKind, label))
                count("sources " + sorter.kind + " bound at send");
            return;
        }
        if (sent != null && sorter.label.equals(parts.label(sent)))
        {
            count("sources " + sorter.kind + " context matched");
            // enacted: the node asked has the rank's head role (when some candidate had it, as drawn)
            if (sorter.head != Roles.Role.ANY)
                count("sources " + sorter.kind + " head " + (has(sorter.head, sorter.label, sorter.op, message.dst()) ? "enacted" : "unmet") + (sorter.sorts > 1 ? " (retry)" : ""));
        }
        else count("sources " + sorter.kind + " context mismatched");
    }

    /** @return the coordination kind of the sort in progress, from the stack (null if it is of no kind sorted here) */
    static @Nullable Kind kindOnStack()
    {
        return StackWalker.getInstance().walk(frames -> frames.limit(48).map(f -> kindOf(f.getClassName())).filter(k -> k != null).findFirst().orElse(null));
    }

    static @Nullable Kind kindOf(String className)
    {
        switch (className)
        {
            case "accord.coordinate.ExecuteTxn":
            case "accord.coordinate.ExecuteEphemeralRead":
                return Kind.READ;
            case "accord.coordinate.SynchronousRecoverAwait":
                return Kind.AWAIT;
            case "accord.coordinate.FetchData":
            case "accord.coordinate.FetchRoute":
            case "accord.coordinate.MaybeRecover":
            case "accord.coordinate.PrepareRecovery":
            case "accord.coordinate.CheckShards":
            case "accord.impl.list.ListRequest$CheckOnResult":
                return Kind.FETCH;
            default:
                return null;
        }
    }

    /** @return whether the node has the role for the transaction (from {@link Roles}: actual deliveries) */
    boolean has(Roles.Role role, String label, int op, Id node)
    {
        switch (role)
        {
            case X_COORD: return op >= 0 && node.equals(context.coordinator(op));
            case ANY: return true;
            case DECIDED: case AWAITED_DECIDED: return roles.decided(label, node);
            case AWAITED_UNDECIDED: return !roles.decided(label, node);
            case VOTED_UNDECIDED: return roles.voted(label, node) && !roles.decided(label, node);
            case ACCEPTED_OLDER: return roles.acceptedOlder(label, node) && !roles.decided(label, node);
            case UNVOTED: return !roles.voted(label, node) && !roles.decided(label, node);
            case STABLE: return roles.stable(label, node);
            case UNSTABLE: return !roles.stable(label, node);
            default: throw new IllegalStateException(role.toString());
        }
    }

    float[] weights(Kind kind)
    {
        switch (kind)
        {
            case FETCH: return schedule.fetchSourceWeights;
            case READ: return schedule.readSourceWeights;
            default: return schedule.awaitSourceWeights;
        }
    }

    static long mix(long z)
    {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    /**
     * A node's sorter for one coordination's topologies; sorts as {@link SizeOfIntersectionSorter} until the run's
     * sources are installed, and whenever it has no context
     */
    static final class Sorter implements TopologySorter
    {
        final Id node;
        final Topologies topologies;
        final TopologySorter fallback;
        final Holder holder;
        boolean bound;
        /** once bound: null if the sort has no context (the default sort) */
        @Nullable Kind kind;
        /** if it sorted without a context: its coordination's kind, to bind when its request is sent */
        @Nullable Kind unboundKind;
        String label;
        int op;
        Roles.Role head;
        long hashSeed;
        /** the head's membership per candidate, valid for {@link #scoredAt} */
        final Map<Id, Boolean> scores = new HashMap<>();
        long scoredAt = -1;
        int sorts;

        Sorter(Id node, Topologies topologies, Holder holder)
        {
            this.node = node;
            this.topologies = topologies;
            this.fallback = SizeOfIntersectionSorter.SUPPLIER.get(topologies);
            this.holder = holder;
        }

        @Override
        public int compare(Id node1, Id node2, ShardSelection shards)
        {
            Sources sources = holder.sources;
            if (sources == null)
                return fallback.compare(node1, node2, shards);
            if (!bound)
                bind(sources);
            if (kind == null)
                return fallback.compare(node1, node2, shards);
            if (scoredAt != sources.call)
            {
                // a new sort (or a retry after deliveries): roles are read afresh, and the validation awaits its request
                scores.clear();
                scoredAt = sources.call;
                sources.awaitingSend.put(node, this);
                sources.count("sources " + kind + " sorts");
                ++sorts;
            }
            int c = Boolean.compare(score(sources, node1), score(sources, node2));
            if (c != 0) return c;
            c = fallback.compare(node1, node2, shards);
            if (c != 0) return c;
            return Long.compare(mix(hashSeed ^ node1.id), mix(hashSeed ^ node2.id));
        }

        private boolean score(Sources sources, Id candidate)
        {
            return scores.computeIfAbsent(candidate, id -> sources.has(head, label, op, id));
        }

        private void bind(Sources sources)
        {
            bound = true;
            Kind onStack = kindOnStack();
            if (onStack == null) { sources.count("sources unknown coordination"); if (DEBUG) sources.count("sources debug unknown " + StackWalker.getInstance().walk(f -> f.map(x -> x.getClassName()).filter(c -> c.startsWith("accord.") && !c.startsWith("accord.test") && !c.contains("ReadTracker") && !c.contains("Topologies") && !c.contains("Sources")).limit(3).collect(java.util.stream.Collectors.joining(">")))); return; }
            // (a recovery await asks about another transaction than the event's: it binds when its request is sent)
            if (onStack == Kind.AWAIT || !node.equals(sources.eventNode) || sources.eventLabel == null) { unboundKind = onStack; sources.awaitingSend.put(node, this); sources.count("sources " + onStack + " no context"); if (DEBUG) sources.count("sources debug nocontext " + onStack + " " + sources.eventKind + (sources.eventLabel == null ? " notxn" : "") + (node.equals(sources.eventNode) ? "" : " othernode")); return; }
            if (!bindTo(sources, onStack, sources.eventLabel)) sources.count("sources " + onStack + " unplanned transaction");
        }

        /** bind to the transaction of the label, if planned; then draw the rank head */
        boolean bindTo(Sources sources, Kind onStack, String label)
        {
            int op = opOf(label);
            if (op >= sources.context.txnCount()) op = -1;
            if (op < 0) return false;
            this.label = label;
            this.op = op;
            kind = onStack;
            String key = label + '.' + kind + '@' + node.id;
            int occurrence = sources.occurrences.merge(key, 1, Integer::sum) - 1;
            long seed = sources.schedule.sourcesSeed ^ sources.schedule.salt("src:T" + op + '.' + kind);
            long u = mix(seed ^ mix(key.hashCode() * 31L + occurrence));
            hashSeed = mix(u);
            head = draw(sources, u);
            sources.count("sources " + kind + " head " + rolesOf(kind).label(head));
            return true;
        }

        /** @return a role among those some candidate (a node of the coordination's topologies) has, by the kind's weights */
        private Roles.Role draw(Sources sources, long u)
        {
            Roles.RoleSet set = rolesOf(kind);
            Roles.Role[] roles = set.values();
            float[] weights = sources.weights(kind).clone();
            float total = 0;
            for (int i = 0 ; i < roles.length ; ++i)
            {
                if (roles[i] != Roles.Role.ANY)
                {
                    boolean present = false;
                    for (Id candidate : topologies.nodes())
                        if (sources.has(roles[i], label, op, candidate)) { present = true; break; }
                    if (!present)
                    {
                        if (weights[i] > 0) sources.count("sources " + kind + " void-absent " + set.label(i));
                        weights[i] = 0;
                    }
                }
                total += weights[i];
            }
            double r = ((u >>> 11) * 0x1.0p-53) * total;
            for (int i = 0 ; i < roles.length ; ++i)
            {
                r -= weights[i];
                if (r < 0) return roles[i];
            }
            return roles[roles.length - 1];
        }

        private static int opOf(String label)
        {
            if (label == null || label.length() < 2 || label.charAt(0) != 'T') return -1;
            int end = 1;
            while (end < label.length() && Character.isDigit(label.charAt(end))) ++end;
            return end == 1 ? -1 : Integer.parseInt(label.substring(1, end));
        }

        @Override
        public NodeStatus status(Id node)
        {
            return fallback.status(node);
        }
    }
}
