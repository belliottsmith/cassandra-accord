package accord.test.impl.directed.schedule;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.topology.Shard;

/**
 * The role predicates of the interleaving model (plans/tracks/R-interleaving.md 3.1), read from the actual
 * deliveries and replies that {@link Rounds} records (never from planned parts), and ranks over them (3.2): nodes
 * ordered by the first predicate they satisfy, then by a keyed hash of their id, so that a node's place does not move
 * when another node's role changes; a rank's tail is everyone else. A coordinator's request to itself counts as
 * delivered once its round is sent (as {@code QuorumAudit}'s F does): a node processes its own requests locally, so
 * they are never messages, and callers count the coordinator only where it is a replica of the shard.
 */
public final class Roles
{
    /**
     * One role vocabulary (R-simplify.md P5): which node, relative to the run. X is the transaction a round or flow
     * concerns, Y a conflicting one (each use says which: sharing a key, or one the gene's index chooses), P an earlier
     * round. Each use admits a subset in its own order (a {@link RoleSet}), which its positional weight vector indexes;
     * each use's member keeps the token its texts and counts have always printed (its label), so texts parse either
     * name and counts are unchanged.
     */
    public enum Role
    {
        /** any node (a use's default: no head, or a node by index) */
        ANY,
        /** a fast-path elector of the shard */
        ELECTOR,
        /** a replica of the shard that is not a fast-path elector */
        NON_ELECTOR,
        /** X's original coordinator (COORD(X)) */
        X_COORD,
        /** the coordinator of a conflicting transaction Y (COORD(Y)): as the use defines Y */
        Y_COORD,
        /** the sender of X's latest earlier round of another flow (COORD(P)) */
        P_COORD,
        /** a node P's request reached (WITNESS(P)) */
        WITNESS,
        /** a node P's request did not reach (!WITNESS(P)) */
        NOT_WITNESS,
        /** a witness of both X and Y */
        BOTH,
        /** a witness of X but not of Y */
        X_ONLY,
        /** a witness of Y but not of X */
        Y_ONLY,
        /** a replica of X that witnessed neither X nor Y */
        NEITHER,
        /** a replica of X's keys */
        REPLICA,
        /** a node that replicates none of X's keys */
        NON_REPLICA,
        /** a replica a round of X's original coordinator reached in a slot */
        RECIPIENT,
        /** the node at which a recovery of X began */
        RECOVERER,
        /** a node by its id (texts only) */
        NODE,
        /** ACCEPTED(Y, b>0) & VOTED(X) & !DECIDED(X): a replica holding Y's recovery acceptance and X's vote, X undecided */
        Y_ACCEPTED_X_VOTED,
        /** DECIDED(Y) & !DECIDED(X) */
        Y_DECIDED,
        /** a source that has decided X (Committed or later) */
        DECIDED,
        /** a source that has voted for X but not decided it */
        VOTED_UNDECIDED,
        /** a source holding an older acceptance of X */
        ACCEPTED_OLDER,
        /** a source that has not voted for X */
        UNVOTED,
        /** a source holding X stable */
        STABLE,
        /** a source holding X, not stable */
        UNSTABLE,
        /** a source the await is waiting on, that has decided */
        AWAITED_DECIDED,
        /** a source the await is waiting on, undecided */
        AWAITED_UNDECIDED
    }

    /** a use's admissible roles, in the order its positional weights take them, with the token each prints */
    public static final class RoleSet implements Schedule.Vocabulary
    {
        public final String name;
        private final Role[] roles;
        private final String[] labels;
        private final int[] index = new int[Role.values().length];

        /** @param members the roles in order, each optionally followed by its label (a String) if it differs from the role's name */
        RoleSet(String name, Object... members)
        {
            this.name = name;
            List<Role> roles = new ArrayList<>();
            List<String> labels = new ArrayList<>();
            for (Object m : members)
            {
                if (m instanceof Role) { roles.add((Role) m); labels.add(((Role) m).name()); }
                else labels.set(labels.size() - 1, (String) m);
            }
            this.roles = roles.toArray(new Role[0]);
            this.labels = labels.toArray(new String[0]);
            java.util.Arrays.fill(index, -1);
            for (int i = 0 ; i < this.roles.length ; ++i) index[this.roles[i].ordinal()] = i;
        }

        public Role at(int i) { return roles[i]; }
        public int size() { return roles.length; }
        public int indexOf(String token) { return index(parse(token)); }
        public Role[] values() { return roles.clone(); }
        /** @return the token the use prints for its i-th role (texts and counts) */
        public String label(int i) { return labels[i]; }
        public String label(Role role) { return labels[index(role)]; }

        public int index(Role role)
        {
            int i = index[role.ordinal()];
            if (i < 0) throw new IllegalArgumentException(role + " is not a " + name + " role");
            return i;
        }

        /** @return the role of this token: the use's label or the role's name */
        public Role parse(String token)
        {
            for (int i = 0 ; i < labels.length ; ++i)
                if (labels[i].equals(token)) return roles[i];
            Role role = Role.valueOf(token);
            index(role);
            return role;
        }
    }

    /** a cut's rank head (R-interleaving.md 3.4, 10; Y_COORD R-gaps.md G5: coordinators of other transactions sharing a key with X) */
    public static final RoleSet CUT_HEADS = new RoleSet("cut head", Role.ANY, Role.ELECTOR, Role.NON_ELECTOR, Role.X_COORD, Role.P_COORD, Role.WITNESS, Role.NOT_WITNESS, Role.Y_COORD);
    /** a catch-up top-up's head (3.4; Y: the other issued transactions sharing a key with X) */
    public static final RoleSet CATCH_UP_HEADS = new RoleSet("catch-up head", Role.ANY, Role.X_COORD, Role.Y_COORD);
    /** a recovery's Y head (R's section 15), after the implicit ANY */
    public static final RoleSet Y_HEADS = new RoleSet("recovery Y head", Role.Y_ACCEPTED_X_VOTED, "ACCEPTED(Y,b>0)&VOTED(X)&!DECIDED(X)", Role.Y_DECIDED, "DECIDED(Y)&!DECIDED(X)");
    /** where a directly started recovery is placed (see {@link Schedule.FlowGenes#place}; Y by the gene's index) */
    public static final RoleSet PLACEMENT = new RoleSet("placement", Role.Y_COORD, Role.BOTH, Role.X_ONLY, Role.Y_ONLY, Role.NEITHER, Role.X_COORD);
    /** a node fault's target (see {@link Schedule.FaultGenes#target}) */
    public static final RoleSet FAULT_TARGETS = new RoleSet("fault target", Role.ANY, Role.X_COORD, Role.RECIPIENT, Role.RECOVERER, Role.NODE);
    /** where a transaction's coordinator is (see {@link ScheduleConfig.TxnConfig#coordinatorRole}; Y: the latest earlier transaction sharing a key) */
    public static final RoleSet COORDINATOR = new RoleSet("coordinator", Role.REPLICA, Role.NON_REPLICA, Role.Y_COORD);
    /** where a dissenting vote is placed (see {@link ScheduleConfig}; as {@code Genome.VoteGenes.Role}) */
    public static final RoleSet VOTES = new RoleSet("vote", Role.X_COORD, Role.Y_COORD, Role.ELECTOR, Role.NON_ELECTOR, Role.ANY);
    /** the director's source ranks by kind (see {@link Sources}) */
    public static final RoleSet FETCH_SOURCES = new RoleSet("fetch source", Role.DECIDED, Role.VOTED_UNDECIDED, Role.ACCEPTED_OLDER, Role.UNVOTED, Role.ANY);
    public static final RoleSet READ_SOURCES = new RoleSet("read source", Role.X_COORD, Role.STABLE, Role.UNSTABLE, Role.ANY);
    public static final RoleSet AWAIT_SOURCES = new RoleSet("await source", Role.AWAITED_DECIDED, Role.AWAITED_UNDECIDED, Role.ANY);

    final Rounds parts;

    public Roles(Rounds parts)
    {
        this.parts = parts;
    }

    /** @return the transaction label the round concerns (its own, or its flow's) */
    public static @Nullable String labelOf(Round round)
    {
        return round.txn != null ? round.txn : round.flow.txn;
    }

    /** WITNESS(P): P's request delivered to the node */
    public static boolean witness(Round p, Id node)
    {
        return p.delivered.containsKey(node) || node.equals(p.flow.node);
    }

    /** @return the call at which P's request reached the node (see {@link #witness}), or Long.MAX_VALUE */
    public static long witnessedAt(Round p, Id node)
    {
        Long at = p.delivered.get(node);
        if (at == null && node.equals(p.flow.node)) at = p.sentAt;
        return at == null ? Long.MAX_VALUE : at;
    }

    /** REPLIED(P): the node's reply to P sent */
    public static boolean replied(Round p, Id node)
    {
        return p.replied.containsKey(node);
    }

    /** HEARD(P, from): P's coordinator has received the node's reply */
    public static boolean heard(Round p, Id from)
    {
        return p.replyDelivered.containsKey(from);
    }

    /** ELECTOR, in the shard */
    public static boolean elector(Shard shard, Id node)
    {
        return shard.contains(node) && shard.isInFastPath(node);
    }

    /** NON_ELECTOR, in the shard */
    public static boolean nonElector(Shard shard, Id node)
    {
        return shard.contains(node) && !shard.isInFastPath(node);
    }

    /** @return the earliest call at which a round of the transaction of the given kind reached the node, or Long.MAX_VALUE */
    public long firstReached(String label, Levels.RoundKind kind, Id node)
    {
        long first = Long.MAX_VALUE;
        for (Round round : parts.roundsOf(label, kind))
            first = Math.min(first, witnessedAt(round, node));
        return first;
    }

    /** VOTED(X): X's PreAccept delivered */
    public boolean voted(String x, Id node)
    {
        return firstReached(x, Levels.RoundKind.PRE_ACCEPT, node) != Long.MAX_VALUE;
    }

    /** DECIDED(X): a Commit, Stable, Read or Apply of X delivered */
    public boolean decided(String x, Id node)
    {
        return firstReached(x, Levels.RoundKind.COMMIT, node) != Long.MAX_VALUE || firstReached(x, Levels.RoundKind.APPLY, node) != Long.MAX_VALUE;
    }

    /** STABLE(X): a Stable, Read or Apply of X delivered (a Commit is not stable) */
    public boolean stable(String x, Id node)
    {
        // (STABLE*, READ are of kind COMMIT, APPLY* of kind APPLY)
        for (Round round : parts.roundsOf(x, Levels.RoundKind.COMMIT))
            if ((round.kind.startsWith("STABLE") || round.kind.equals("READ")) && witness(round, node))
                return true;
        for (Round round : parts.roundsOf(x, Levels.RoundKind.APPLY))
            if (witness(round, node))
                return true;
        return false;
    }

    /** @return the latest ballot index of an Accept of X sent, or -1 */
    public int latestAccept(String x)
    {
        int latest = -1;
        for (Round round : parts.roundsOf(x, Levels.RoundKind.ACCEPT))
            if (round.kind.equals("ACCEPT"))
                latest = Math.max(latest, round.ballot);
        return latest;
    }

    /** ACCEPTED(X, latest): an Accept of X at its latest ballot delivered */
    public boolean acceptedLatest(String x, Id node)
    {
        int latest = latestAccept(x);
        for (Round round : parts.roundsOf(x, Levels.RoundKind.ACCEPT))
            if (round.kind.equals("ACCEPT") && round.ballot == latest && witness(round, node))
                return true;
        return false;
    }

    /** ACCEPTED(X, b>0): an Accept of X at a recovery ballot delivered (R-interleaving.md 15) */
    public boolean acceptedRecovered(String x, Id node)
    {
        for (Round round : parts.roundsOf(x, Levels.RoundKind.ACCEPT))
            if (round.kind.equals("ACCEPT") && round.ballot > 0 && witness(round, node))
                return true;
        return false;
    }

    /** ACCEPTED(X, older): an Accept of X at an older ballot delivered, and none at its latest */
    public boolean acceptedOlder(String x, Id node)
    {
        int latest = latestAccept(x);
        boolean older = false;
        for (Round round : parts.roundsOf(x, Levels.RoundKind.ACCEPT))
        {
            if (!round.kind.equals("ACCEPT") || !witness(round, node)) continue;
            if (round.ballot == latest) return false;
            older = true;
        }
        return older;
    }

    /** PROMISED(X, b): a BeginRecovery or BeginInvalidation of X at ballot index b delivered (any ballot if b < 0) */
    public boolean promised(String x, int ballot, Id node)
    {
        for (Round round : parts.roundsOf(x, Levels.RoundKind.RECOVER))
            if ((ballot < 0 || round.ballot == ballot) && witness(round, node))
                return true;
        return false;
    }

    /** ORDER(X<Y): the node received X's PreAccept, and before Y's (or Y's not at all) */
    public boolean ordered(String x, String y, Id node)
    {
        long ax = firstReached(x, Levels.RoundKind.PRE_ACCEPT, node), ay = firstReached(y, Levels.RoundKind.PRE_ACCEPT, node);
        return ax != Long.MAX_VALUE && ax < ay;
    }

    static long mix(long z)
    {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    /**
     * @return the nodes ranked (3.2): by the first of the predicates each satisfies (those satisfying none last), then
     *         by {@code mix(seed ^ id)}; the most preferred first
     */
    public static List<Id> rank(List<Id> nodes, List<Predicate<Id>> heads, long seed)
    {
        List<Id> ranked = new ArrayList<>(nodes);
        int[] tier = new int[1];
        java.util.Map<Id, Integer> tiers = new java.util.HashMap<>();
        for (Id node : nodes)
        {
            tier[0] = heads.size();
            for (int i = 0 ; i < heads.size() ; ++i)
                if (heads.get(i).test(node)) { tier[0] = i; break; }
            tiers.put(node, tier[0]);
        }
        ranked.sort(Comparator.<Id>comparingInt(tiers::get).thenComparingLong(id -> mix(seed ^ id.id)));
        return ranked;
    }

    /**
     * @return the index of a role drawn by weights among those {@code present} (3.3): the weights of absent roles are
     *         renormalised away; {@code u} in [0, 1); -1 if none is present
     */
    public static int drawAmongPresent(float[] weights, boolean[] present, double u)
    {
        float total = 0;
        for (int i = 0 ; i < weights.length ; ++i) if (present[i]) total += weights[i];
        if (total <= 0) return -1;
        double r = u * total;
        int last = -1;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            if (!present[i] || weights[i] <= 0) continue;
            last = i;
            r -= weights[i];
            if (r < 0) return i;
        }
        return last;
    }
}
