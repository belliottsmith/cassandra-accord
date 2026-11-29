package accord.test.impl.directed.schedule;

import accord.primitives.TxnId.FastPath;
import accord.topology.Shard;

/**
 * The protocol thresholds of the interleaving model (plans/tracks/R-interleaving.md section 2), as pure functions of
 * a shard's sizes and a transaction's {@link FastPath}: the levels of a round's total reach (catch-up, anchors; 2.3),
 * the levels inside a later round's cut (compositions; 2.4), reply levels (2.5), and the recovery's fast-path
 * inference (2.2), whose boundaries are SUSPECT_FAST (the lower boundary of the unknown state), EXCLUDE, ABOVE and
 * CONFIRM. Every count is per shard; {@link #VOID} marks a level that is undefined for the pair (2.6), to be counted
 * and to fall back to the next lower level.
 */
public final class Levels
{
    public static final int VOID = -1;

    /** a round's kind, as the levels distinguish them */
    public enum RoundKind
    {
        PRE_ACCEPT, ACCEPT, COMMIT, APPLY, RECOVER, AUX;

        /** @return the kind of a round of {@link Rounds} (its {@link Round#kind}) */
        public static RoundKind of(String kind)
        {
            if (kind.equals("PRE_ACCEPT")) return PRE_ACCEPT;
            if (kind.equals("ACCEPT") || kind.equals("NOT_ACCEPT")) return ACCEPT;
            if (kind.startsWith("APPLY")) return APPLY;
            if (kind.startsWith("COMMIT") || kind.startsWith("STABLE") || kind.equals("READ")) return COMMIT;
            if (kind.startsWith("BEGIN_RECOVER") || kind.startsWith("BEGIN_INVALIDAT")) return RECOVER;
            return AUX;
        }
    }

    /**
     * One ladder of levels (R-simplify.md P4): the protocol thresholds a round's messages reach (NONE, ONE, QUORUM_1,
     * QUORUM, SUSPECT_FAST, FAST, ALL, in that order), RANDOM (a fraction of each shard: cuts only), FAST_EXCLUDED (slow
     * levels only: e+1 electors, so that no fast quorum can form), and the fast-path inference levels of a recovery
     * quorum (FALSE_SUSPECT, SUSPECT, ABOVE, EXCLUDE, CONFIRM: what it lets the recovery infer about X's fast path,
     * R-interleaving.md 4.5). Each use admits a subset in its own order (a {@link Ladder}), which its positional weight
     * vectors index; the names are the same everywhere.
     */
    public enum Level { NONE, ONE, QUORUM_1, QUORUM, SUSPECT_FAST, FAST, ALL, RANDOM, FAST_EXCLUDED, FALSE_SUSPECT, SUSPECT, ABOVE, EXCLUDE, CONFIRM }

    /** a use's admissible levels, in the order its positional weight vectors (and stepping mutations) take them */
    public static final class Ladder implements Schedule.Vocabulary
    {
        public final String name;
        private final Level[] levels;
        private final int[] index = new int[Level.values().length];

        Ladder(String name, Level... levels)
        {
            this.name = name;
            this.levels = levels;
            java.util.Arrays.fill(index, -1);
            for (int i = 0 ; i < levels.length ; ++i) index[levels[i].ordinal()] = i;
        }

        public Level at(int i) { return levels[i]; }
        public int size() { return levels.length; }
        public int indexOf(String token) { return index(parse(token)); }
        public Level[] values() { return levels.clone(); }
        public boolean admits(Level level) { return index[level.ordinal()] >= 0; }

        /** @return the level's position in this ladder */
        public int index(Level level)
        {
            int i = index[level.ordinal()];
            if (i < 0) throw new IllegalArgumentException(level + " is not a " + name + " level");
            return i;
        }

        /** @return the level of this name, which this ladder must admit */
        public Level parse(String text)
        {
            Level level = Level.valueOf(text);
            index(level);
            return level;
        }
    }

    /** a round's cut level (R-interleaving.md 4.2; NONE: the sender's local delivery only, drawn only by preAcceptCutWeights) */
    public static final Ladder CUT = new Ladder("cut", Level.ONE, Level.QUORUM_1, Level.QUORUM, Level.FAST, Level.ALL, Level.RANDOM, Level.NONE);
    /** levels of a round's total reach (2.3): catch-ups and anchors */
    public static final Ladder REACH = new Ladder("reach", Level.NONE, Level.ONE, Level.QUORUM_1, Level.QUORUM, Level.SUSPECT_FAST, Level.FAST, Level.ALL);
    /** levels inside a later round's cut (2.4): compositions */
    public static final Ladder INSIDE = new Ladder("inside", Level.NONE, Level.ONE, Level.SUSPECT_FAST, Level.EXCLUDE, Level.CONFIRM, Level.ABOVE, Level.QUORUM_1, Level.ALL);
    /** levels of a round's replies (2.5): reply levels, reply catch-ups, crash points */
    public static final Ladder REPLY = new Ladder("reply", Level.NONE, Level.ONE, Level.QUORUM_1, Level.QUORUM, Level.FAST, Level.ALL);
    /** slow levels (R-gaps.md G3): how many awaited recipients outside a round's cut its coordinator is told are slow, per shard */
    public static final Ladder SLOW = new Ladder("slow", Level.NONE, Level.ONE, Level.FAST_EXCLUDED, Level.ALL);
    /** the suspect feature's variants (R-interleaving.md 4.5): the fast-path inference a recovery's quorum holds per shard */
    public static final Ladder INFERENCE = new Ladder("inference", Level.FALSE_SUSPECT, Level.SUSPECT, Level.ABOVE, Level.EXCLUDE, Level.CONFIRM);

    /** @return the fast votes inside a recovery quorum of {@code recorded} replies for the variant (4.5), or VOID */
    public static int suspectVotes(Level variant, Params p, int recorded)
    {
        switch (variant)
        {
            case FALSE_SUSPECT:
            case SUSPECT: return p.suspectFast();
            case ABOVE: return p.above();
            case EXCLUDE: return p.exclude();
            case CONFIRM: return p.confirm(recorded);
            default: throw new IllegalArgumentException(variant.toString());
        }
    }

    /** the recovery's fast-path inference (2.2): ruled out, unknown, confirmed */
    public enum State { REJECT, UNKNOWN, ACCEPT }

    /** a shard's sizes for a transaction's fast path (2.1) */
    public static final class Params
    {
        /** replicas, recovery quorum, slow quorum, electorate, non-electors, fast quorum */
        public final int n, r, q, electorate, m, fq;
        /** f = n - r; e = |E| - fq, the elector slack; priv = 1 for a privileged coordinator */
        public final int f, e, priv;

        public Params(int n, int r, int q, int electorate, int fq, boolean privileged)
        {
            this.n = n;
            this.r = r;
            this.q = q;
            this.electorate = electorate;
            this.m = n - electorate;
            this.fq = fq;
            this.f = n - r;
            this.e = electorate - fq;
            this.priv = privileged ? 1 : 0;
        }

        public static Params of(Shard shard, FastPath fastPath)
        {
            return new Params(shard.rf, shard.recoveryQuorumSize, shard.slowQuorumSize, shard.fastPathElectorateSize,
                              shard.fastQuorumSize(fastPath), fastPath != FastPath.Unoptimised);
        }

        /** for a shard of {@code n} replicas, none hard removed, with an electorate of {@code electorate} */
        public static Params of(int n, int electorate, FastPath fastPath)
        {
            int r = Shard.slowQuorumSize(n);
            int fq;
            switch (fastPath)
            {
                case Unoptimised: fq = Shard.simpleFastQuorumSize(n, electorate, r); break;
                case PrivilegedCoordinatorWithoutDeps: fq = Shard.privilegedWithoutDepsFastQuorumSize(n, electorate, r); break;
                default: fq = Shard.privilegedWithDepsFastQuorumSize(n, electorate, r); break;
            }
            return new Params(n, r, r, electorate, fq, fastPath != FastPath.Unoptimised);
        }

        /**
         * @return the fewest fast votes inside a recovery quorum of {@code r} recorded replies at which the recovery
         *         can neither confirm nor rule out the fast path (SUSPECT_FAST, the lower boundary of the unknown
         *         state, 2.2): fq - f; VOID if the unknown interval is empty (e.g. privileged at rf 3)
         */
        public int suspectFast()
        {
            int low = Math.max(0, fq - f);
            return unknownTop() >= low ? low : VOID;
        }

        /** @return the top of the unknown interval (votes inside Q), or VOID if it is empty */
        public int unknownTop()
        {
            int top = Math.min(fq - 1 - priv, r - m);
            top = Math.min(top, electorate - priv);
            return top >= Math.max(0, fq - f) ? top : VOID;
        }

        /** @return the votes inside Q one below SUSPECT_FAST (the fast path ruled out by a single reject), or VOID */
        public int exclude()
        {
            int suspect = suspectFast();
            return suspect > 0 ? suspect - 1 : VOID;
        }

        /** @return the top of the unknown interval if it is wider than SUSPECT_FAST, else VOID */
        public int above()
        {
            int suspect = suspectFast(), top = unknownTop();
            return suspect != VOID && top > suspect ? top : VOID;
        }

        /**
         * @return the votes inside a quorum of {@code recorded} replies at which the recovery confirms the fast path
         *         (fq - priv, its coordinator's reported vote counting one more), or VOID if no quorum of that many
         *         replies can hold so many electors (never for Unoptimised at r recorded replies, 2.2)
         */
        public int confirm(int recorded)
        {
            int votes = fq - priv;
            int electorsInQ = Math.min(recorded, electorate - priv);
            return votes <= electorsInQ ? votes : VOID;
        }

        /** @return the quorum a round's tracker needs: r for a recovery's or invalidation's first round, q otherwise */
        int quorum(RoundKind kind)
        {
            return kind == RoundKind.RECOVER ? r : q;
        }
    }

    /**
     * @return the deliveries in the shard (counting a coordinator's own local delivery) at which round P of the kind
     *         reaches the level, or VOID; SUSPECT_FAST and FAST count electors only ({@link #electorsOnly})
     */
    public static int reach(Level level, RoundKind kind, Params p)
    {
        switch (level)
        {
            case NONE: return 0;
            case ONE: return 1;
            case ALL: return p.n;
            case QUORUM_1:
            case QUORUM:
            {
                int quorum;
                switch (kind)
                {
                    case AUX: return VOID;
                    // a decision reaches every recovery quorum at f + 1 (f at most while some recovery quorum misses it)
                    case COMMIT: quorum = p.f + 1; break;
                    default: quorum = p.quorum(kind);
                }
                return level == Level.QUORUM ? quorum : quorum - 1;
            }
            case SUSPECT_FAST:
            {
                if (kind != RoundKind.PRE_ACCEPT) return VOID;
                int suspect = p.suspectFast();
                return suspect == VOID ? VOID : suspect + p.priv;
            }
            case FAST:
                return kind == RoundKind.PRE_ACCEPT ? p.fq : VOID;
            default:
                throw new IllegalArgumentException(level.toString());
        }
    }

    /** @return true if the level counts the shard's electors only (and so a top-up delivers to electors only) */
    public static boolean electorsOnly(Level level)
    {
        return level == Level.SUSPECT_FAST || level == Level.FAST || level == Level.EXCLUDE || level == Level.CONFIRM || level == Level.ABOVE;
    }

    /**
     * @return the members of S's cut (of {@code cutSize} in the shard) that know P before S, at the level, or VOID:
     *         the fast-path levels apply only to a recovery's or invalidation's first round against X's PreAccept
     */
    public static int inside(Level level, RoundKind s, RoundKind pKind, Params p, int cutSize)
    {
        switch (level)
        {
            case NONE: return 0;
            case ONE: return Math.min(1, cutSize);
            case QUORUM_1: return Math.max(0, cutSize - 1);
            case ALL: return cutSize;
        }
        if (s != RoundKind.RECOVER || pKind != RoundKind.PRE_ACCEPT)
            return VOID;
        int votes;
        switch (level)
        {
            case SUSPECT_FAST: votes = p.suspectFast(); break;
            case EXCLUDE: votes = p.exclude(); break;
            case ABOVE: votes = p.above(); break;
            case CONFIRM: votes = p.confirm(cutSize); break;
            default: throw new IllegalArgumentException(level.toString());
        }
        return votes == VOID || votes > cutSize ? VOID : votes;
    }

    /** @return the replies to the round's coordinator at which the reply level is met, or VOID */
    public static int reply(Level level, RoundKind kind, Params p)
    {
        switch (level)
        {
            case NONE: return 0;
            case ONE: return 1;
            case ALL: return p.n;
            case QUORUM_1: return kind == RoundKind.AUX ? VOID : p.quorum(kind) - 1;
            case QUORUM: return kind == RoundKind.AUX ? 1 : p.quorum(kind);
            case FAST: return kind == RoundKind.PRE_ACCEPT ? p.fq : VOID;
            default: throw new IllegalArgumentException(level.toString());
        }
    }

    /**
     * @return the recovery's inference for a shard (as {@code RecoveryTracker.inferFastPathDecision} for one shard): from
     *         the fast-path votes and rejects among the recorded replies' electors, plus, for a privileged coordinator
     *         outside Q, one accept if some member reported its vote, else one reject
     */
    public static State state(Params p, int accepts, int rejects)
    {
        if (rejects > p.e) return State.REJECT;
        if (accepts >= p.fq) return State.ACCEPT;
        return State.UNKNOWN;
    }
}
