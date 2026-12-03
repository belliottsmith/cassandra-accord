package accord.test.impl.directed.schedule;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.Predicate;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.coordinate.Recover.InferredFastPath;
import accord.coordinate.tracking.RecoveryTracker;
import accord.impl.IntKey;
import accord.local.Node.Id;
import accord.primitives.Participants;
import accord.primitives.Routable.Domain;
import accord.primitives.RoutingKeys;
import accord.primitives.Txn.Kind;
import accord.primitives.TxnId;
import accord.primitives.TxnId.FastPath;
import accord.topology.Shard;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topologies;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static accord.test.impl.directed.schedule.Levels.VOID;

/**
 * {@link Levels} against plans/tracks/R-interleaving.md 2.2's table, and against the implementation's inference
 * ({@code RecoveryTracker.inferFastPathDecision}) for random recovery quorums of r recorded replies
 */
public class LevelsTest
{
    // the burn test's protocol configuration, before anything uses it (tests share a JVM fork in any order)
    static { accord.test.impl.directed.DirectedBurn.configure(); }

    static final FastPath U = FastPath.Unoptimised, P0 = FastPath.PrivilegedCoordinatorWithoutDeps, P1 = FastPath.PrivilegedCoordinatorWithDeps;

    /** n, |E|, fast path: fq, e, SUSPECT_FAST, unknown top, the SUSPECT_FAST delivery level (VOID: no unknown state) */
    static final Object[][] TABLE = {
        { 3, 3, U, 3, 0, 2, 2, 2 }, { 3, 3, P0, 2, 1, VOID, VOID, VOID }, { 3, 3, P1, 2, 1, VOID, VOID, VOID },
        { 5, 5, U, 4, 1, 2, 3, 2 }, { 5, 5, P0, 4, 1, 2, 2, 3 }, { 5, 5, P1, 3, 2, 1, 1, 2 },
        { 5, 4, P0, 3, 1, 1, 1, 2 }, { 5, 4, P1, 3, 1, 1, 1, 2 },
        { 7, 7, U, 6, 1, 3, 4, 3 }, { 7, 7, P0, 5, 2, 2, 3, 3 }, { 7, 7, P1, 5, 2, 2, 3, 3 },
        { 7, 6, U, 5, 1, 2, 3, 2 }, { 7, 6, P0, 5, 1, 2, 3, 3 }, { 7, 6, P1, 4, 2, 1, 2, 2 },
        { 7, 5, P0, 4, 1, 1, 2, 2 }, { 7, 5, P1, 4, 1, 1, 2, 2 },
    };

    /** weight vectors written by name (R-simplify.md P4, P5) equal their positional form; retired names and tokens are rejected */
    @Test
    public void testNamedWeights()
    {
        Schedule.Options named = new Schedule.Options().set("cutHeadWeights=ANY:0.45/ELECTOR:0.1/NON_ELECTOR:0.1/X_COORD:0.05/P_COORD:0.05/WITNESS:0.1/NOT_WITNESS:0.1/Y_COORD:0.05"
                                                            + ",catchUpAccept=QUORUM:0.7/ALL:0.3,placeWeights=Y_COORD:1/X_ONLY:1/NEITHER:0.05"
                                                            + ",targetWeights=X_COORD:1,fateWeights=0.5/0.25/0.25");
        Schedule.Options positional = new Schedule.Options().set("cutHeadWeights=0.45/0.1/0.1/0.05/0.05/0.1/0.1/0.05,catchUpAccept=0/0/0/0.7/0/0/0.3"
                                                                 + ",placeWeights=1/0/1/0/0.05/0,targetWeights=0/1/0/0,fateWeights=0.5/0.25/0.25");
        Assertions.assertArrayEquals(positional.cutHeadWeights, named.cutHeadWeights);
        Assertions.assertArrayEquals(positional.catchUpAccept, named.catchUpAccept);
        Assertions.assertArrayEquals(positional.placeWeights, named.placeWeights);
        Assertions.assertArrayEquals(positional.targetWeights, named.targetWeights);
        Assertions.assertArrayEquals(positional.fateWeights, named.fateWeights);
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Schedule.Options().set("placeWeights=OTHER_COORDINATOR:1"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Schedule.Options().set("lateFateWeights=0.5/0.25/0.25"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Schedule.Options().set("cutLevelWeights=SUSPECT_FAST:1"));
        Assertions.assertArrayEquals(new Schedule.Options().set("recoveryAnchorWeights=0/0/0/0.5/0/0/0/0/0.5/0/0").recoveryAnchorWeights,
                                     new Schedule.Options().set("recoveryAnchorWeights=PA:d:ONE:0.5/CM:d:ONE:0.5").recoveryAnchorWeights);
        Assertions.assertArrayEquals(new Schedule.Options().set("fetchPhaseWeights=0/0/0/1").fetchPhaseWeights,
                                     new Schedule.Options().set("fetchPhaseWeights=CM:d:ALL:all:1").fetchPhaseWeights);
    }

    @Test
    public void table()
    {
        for (Object[] row : TABLE)
        {
            Levels.Params p = Levels.Params.of((Integer) row[0], (Integer) row[1], (FastPath) row[2]);
            String what = "n=" + row[0] + " |E|=" + row[1] + " " + row[2];
            Assertions.assertEquals(row[3], p.fq, what + " fq");
            Assertions.assertEquals(row[4], p.e, what + " e");
            Assertions.assertEquals(row[5], p.suspectFast(), what + " SUSPECT_FAST");
            Assertions.assertEquals(row[6], p.unknownTop(), what + " unknown top");
            Assertions.assertEquals(row[7], Levels.reach(Levels.Level.SUSPECT_FAST, Levels.RoundKind.PRE_ACCEPT, p), what + " delivery level");
            // CONFIRM at r recorded replies: never for Unoptimised at these electorates
            if (row[2] == U) Assertions.assertEquals(VOID, p.confirm(p.r), what + " CONFIRM");
        }
    }

    @Test
    public void inferenceAgrees()
    {
        Random random = new Random(42);
        for (int n = 3 ; n <= 7 ; ++n)
        {
            int r = Shard.slowQuorumSize(n);
            for (int electorate = r ; electorate <= n ; ++electorate)
                for (FastPath fastPath : FastPath.values())
                    for (int trial = 0 ; trial < 200 ; ++trial)
                        check(random, n, electorate, fastPath, trial % 2 == 0);
        }
    }

    /**
     * one random recovery quorum of r recorded replies; with {@code allNonElectors}, every non-elector is in Q (as the
     * unknown interval assumes), so that the state is UNKNOWN exactly for votes in [SUSPECT_FAST, unknown top]
     */
    private static void check(Random random, int n, int electorate, FastPath fastPath, boolean allNonElectors)
    {
        List<Integer> ids = new ArrayList<>();
        for (int i = 1 ; i <= n ; ++i) ids.add(i);
        Collections.shuffle(ids, random);
        Set<Id> electors = new HashSet<>();
        for (int i = 0 ; i < electorate ; ++i) electors.add(id(ids.get(i)));
        int[] sorted = ids.stream().mapToInt(Integer::intValue).sorted().toArray();
        Shard shard = shard(range(0, 100), idList(sorted), electors);
        Levels.Params p = Levels.Params.of(shard, fastPath);
        boolean privileged = fastPath != FastPath.Unoptimised;
        // a privileged coordinator is an elector replica, outside Q
        Id coordinator = id(ids.get(random.nextInt(electorate)));
        List<Id> pool = new ArrayList<>();
        for (int i : ids) if (!privileged || !id(i).equals(coordinator)) pool.add(id(i));
        Collections.shuffle(pool, random);
        List<Id> quorum = new ArrayList<>();
        if (allNonElectors)
            for (Id node : pool) if (!electors.contains(node) && quorum.size() < p.r) quorum.add(node);
        for (Id node : pool) if (!quorum.contains(node) && quorum.size() < p.r) quorum.add(node);
        if (quorum.size() < p.r) return;

        TxnId txnId = new TxnId(1, 100, fastPath.bits, Kind.Write, Domain.Key, coordinator);
        RecoveryTracker tracker = new RecoveryTracker(topologies(topology(1, shard)));
        int votes = 0, electorsInQ = 0;
        for (Id node : quorum)
        {
            boolean vote = random.nextBoolean();
            if (electors.contains(node)) { ++electorsInQ; if (vote) ++votes; }
            tracker.recordSuccess(node, vote);
        }
        boolean reported = random.nextBoolean();
        Participants<?> selfVotes = !privileged ? null : reported ? RoutingKeys.of(IntKey.routing(50)) : RoutingKeys.of(IntKey.routing(500));
        InferredFastPath actual = tracker.inferFastPathDecision(txnId, selfVotes, null);

        int accepts = votes + (privileged && reported ? 1 : 0);
        int rejects = electorsInQ - votes + (privileged && !reported ? 1 : 0);
        Levels.State predicted = Levels.state(p, accepts, rejects);
        String what = "n=" + n + " |E|=" + electorate + " " + fastPath + " Q=" + quorum + " votes=" + votes + " reported=" + reported;
        Assertions.assertEquals(predicted.name(), name(actual), what);

        if (allNonElectors && (!privileged || reported) && p.m <= p.r)
        {
            int low = p.suspectFast(), top = p.unknownTop();
            boolean inInterval = low != VOID && votes >= low && votes <= top;
            Assertions.assertEquals(inInterval, actual == InferredFastPath.Unknown, what + " unknown interval [" + low + ", " + top + "]");
        }
    }

    @Test
    public void ranks()
    {
        List<Id> nodes = new ArrayList<>();
        for (int i = 1 ; i <= 7 ; ++i) nodes.add(id(i));
        Predicate<Id> odd = node -> node.id % 2 == 1;
        List<Id> ranked = Roles.rank(nodes, List.of(odd), 77);
        for (int i = 0 ; i < 4 ; ++i) Assertions.assertTrue(odd.test(ranked.get(i)), "head first: " + ranked);
        // a node's place among the others of its tier does not move when another node's role changes
        Predicate<Id> oddOr2 = node -> odd.test(node) || node.id == 2;
        List<Id> reranked = Roles.rank(nodes, List.of(oddOr2), 77);
        List<Id> a = new ArrayList<>(ranked), b = new ArrayList<>(reranked);
        a.remove(id(2)); b.remove(id(2));
        Assertions.assertEquals(a.subList(0, 4), b.subList(0, 4));
        Assertions.assertEquals(a.subList(4, 6), b.subList(4, 6));
        // drawn among present roles only
        Assertions.assertEquals(-1, Roles.drawAmongPresent(new float[] { 1, 1 }, new boolean[] { false, false }, 0.5));
        for (double u = 0 ; u < 1 ; u += 0.05)
            Assertions.assertEquals(1, Roles.drawAmongPresent(new float[] { 0.9f, 0.1f, 0.5f }, new boolean[] { false, true, false }, u));
    }

    private static String name(InferredFastPath inferred)
    {
        switch (inferred)
        {
            case Reject: return "REJECT";
            case Accept: return "ACCEPT";
            default: return "UNKNOWN";
        }
    }

    /**
     * The interleaving model's mutation operators (step 8): each applies to a LEVELS schedule, materialising a round's
     * keyed genes exactly as drawn, and every mutated schedule survives its text form
     */
    @Test
    public void testLevelsMutations()
    {
        Schedule.Options options = new Schedule.Options();
        options.perShardChance = 0.5f;
        accord.utils.RandomSource random = new accord.utils.DefaultRandom(42);
        for (int i = 0 ; i < 50 ; ++i)
        {
            Schedule s = Schedule.random(random, 4, options);
            for (String key : List.of("T1.COORD/PA#0", "T0.COORD/AC#0"))
            {
                String drawn = s.drawnRoundGenes(key, Mutations.kindOfKey(key)).toText();
                Assertions.assertEquals(drawn, Schedule.parse(s.toText()).drawnRoundGenes(key, Mutations.kindOfKey(key)).toText());
                Schedule m = s.copy();
                Assertions.assertEquals(drawn, Mutations.materialise(m, key).toText());
            }
            for (Mutations.Operator op : new Mutations.Operator[] { Mutations.Operator.LV_ROUND, Mutations.Operator.LV_ANCHOR, Mutations.Operator.LV_SUSPECT, Mutations.Operator.LV_LEVEL })
            {
                Schedule m = s.copy();
                boolean hasRecovery = false;
                for (Schedule.FlowGenes f : s.flows) hasRecovery |= f.type == Schedule.FlowType.REC;
                boolean applied = Mutations.apply(op, m, random, 4, options);
                if (op == Mutations.Operator.LV_SUSPECT && !hasRecovery) { Assertions.assertFalse(applied); continue; }
                Assertions.assertTrue(applied, op.toString());
                String text = m.toText();
                Assertions.assertEquals(text, Schedule.parse(text).toText(), op.toString());
                Assertions.assertNotEquals(s.toText(), text, op.toString());
            }
        }
    }

    /** Relaxation and Minimisation on the interleaving model's explicit lines (step 8) */
    @Test
    public void testLevelsRelaxAndMinimise()
    {
        Schedule.Options options = new Schedule.Options();
        accord.utils.RandomSource random = new accord.utils.DefaultRandom(7);
        Schedule s = Schedule.random(random, 4, options);
        for (int i = 0 ; i < 12 ; ++i)
            for (Mutations.Operator op : new Mutations.Operator[] { Mutations.Operator.LV_ROUND, Mutations.Operator.LV_ANCHOR, Mutations.Operator.LV_LEVEL })
                Mutations.apply(op, s, random, 4, options);
        String keep = s.roundGenes.firstKey();
        for (String aspect : List.of("cuts", "order", "modes", "replies", "anchors", "suspect", "all"))
        {
            String text = Relaxation.levels(s, random, aspect).toText();
            Assertions.assertEquals(text, Schedule.parse(text).toText(), aspect);
        }
        Schedule minimal = Minimisation.minimise(s, m -> m.roundGenes.containsKey(keep) ? 1 : 0, 1, ignore -> {});
        Assertions.assertEquals(Set.of(keep), minimal.roundGenes.keySet());
        Assertions.assertTrue(minimal.anchorGenes.isEmpty());
    }
    /**
     * Guard for the sorter's coordination kind, read from the call stack ({@link Sources#kindOnStack}; R-interleaving.md
     * 14.2): every concrete subclass of {@code ReadCoordinator} in the main code is classified, by its own name, an
     * enclosing class's, or a superclass's below {@code ReadCoordinator}. A new subclass fails here until it is
     * classified (or deliberately listed as of no sorted kind)
     */
    @Test
    public void coordinationKindsClassified() throws Exception
    {
        Class<?> base = accord.coordinate.ReadCoordinator.class;
        java.net.URL location = base.getProtectionDomain().getCodeSource().getLocation();
        java.nio.file.Path root = java.nio.file.Paths.get(location.toURI());
        List<String> names = new ArrayList<>();
        if (java.nio.file.Files.isDirectory(root))
        {
            try (java.util.stream.Stream<java.nio.file.Path> files = java.nio.file.Files.walk(root))
            {
                files.filter(f -> f.toString().endsWith(".class"))
                     .forEach(f -> names.add(root.relativize(f).toString().replace(java.io.File.separatorChar, '.').replaceAll("\\.class$", "")));
            }
        }
        else
        {
            try (java.util.jar.JarFile jar = new java.util.jar.JarFile(root.toFile()))
            {
                jar.stream().map(java.util.zip.ZipEntry::getName).filter(n -> n.endsWith(".class"))
                   .forEach(n -> names.add(n.replace('/', '.').replaceAll("\\.class$", "")));
            }
        }
        int concrete = 0;
        List<String> unclassified = new ArrayList<>();
        for (String name : names)
        {
            if (!name.startsWith("accord.")) continue;
            Class<?> c;
            try { c = Class.forName(name, false, base.getClassLoader()); }
            catch (Throwable t) { continue; }
            if (c == base || !base.isAssignableFrom(c) || c.isInterface() || java.lang.reflect.Modifier.isAbstract(c.getModifiers())) continue;
            ++concrete;
            if (!classified(c, base)) unclassified.add(name);
        }
        Assertions.assertTrue(concrete >= 4, "found only " + concrete + " subclasses of " + base.getName() + " under " + root);
        Assertions.assertEquals(List.of(), unclassified, "subclasses of ReadCoordinator of no coordination kind (classify them in Sources.kindOf)");
    }

    private static boolean classified(Class<?> c, Class<?> base)
    {
        for (Class<?> k = c ; k != null && k != base ; k = k.getSuperclass())
            for (Class<?> e = k ; e != null ; e = e.getEnclosingClass())
                if (Sources.kindOf(e.getName()) != null) return true;
        return false;
    }

    /**
     * Round-key stability (R-interleaving.md 14.2): changing one round's line leaves every other round's draws (and
     * every anchor and suspect draw) unchanged, before and after the text form
     */
    @Test
    public void roundKeysStable()
    {
        Schedule.Options options = new Schedule.Options();
        options.perShardChance = 0.5f;
        accord.utils.RandomSource random = new accord.utils.DefaultRandom(11);
        for (int i = 0 ; i < 50 ; ++i)
        {
            Schedule s = Schedule.random(random, 4, options);
            List<String> keys = new ArrayList<>();
            for (Schedule.FlowGenes f : s.flows) keys.addAll(Mutations.slotKeys(f));
            keys.addAll(List.of("T0.COORD/AP#0", "T1.COORD/CM#0", "T0.HOME1/CHECK_STATUS#1"));
            java.util.Map<String, String> before = new java.util.HashMap<>();
            for (String key : keys) before.put(key, genesText(s, key));
            Schedule m = s.copy();
            Assertions.assertTrue(Mutations.apply(Mutations.Operator.LV_ROUND, m, random, 4, options));
            Set<String> changed = new HashSet<>();
            for (String key : m.roundGenes.keySet())
                if (!s.roundGenes.containsKey(key) || !s.roundGenes.get(key).toText().equals(m.roundGenes.get(key).toText())) changed.add(key);
            Assertions.assertTrue(changed.size() <= 1, changed.toString());
            for (Schedule t : List.of(m, Schedule.parse(m.toText())))
            {
                for (String key : keys)
                    if (!changed.contains(key)) Assertions.assertEquals(before.get(key), genesText(t, key), key);
                for (Schedule.FlowGenes f : s.flows)
                    Assertions.assertEquals(RoundEngine.anchor(s, f).spec(), RoundEngine.anchor(t, f).spec(), f.label());
            }
        }
    }

    private static String genesText(Schedule s, String key)
    {
        Schedule.RoundGenes explicit = s.roundGenes.get(key);
        return (explicit != null ? explicit : s.drawnRoundGenes(key, Mutations.kindOfKey(key))).toText();
    }
    /**
     * The user's condition on "ONE is one other" (2026-11-26): delivery to a particular coordinator is an explicit head
     * role. A cut ranked with the head X_COORD puts X's coordinator first, whatever the cut seed, so a cut of ONE other
     * delivers to it
     */
    @Test
    public void headRoleFirst()
    {
        List<Id> members = idList(1, 2, 3, 4, 5, 6, 7);
        Random random = new Random(3);
        for (int i = 0 ; i < 200 ; ++i)
        {
            Id xCoord = members.get(random.nextInt(members.size()));
            List<Id> ranked = Roles.rank(members, List.of(id -> id.equals(xCoord)), random.nextLong());
            Assertions.assertEquals(xCoord, ranked.get(0));
            Assertions.assertEquals(Set.copyOf(members), Set.copyOf(ranked));
        }
    }
}
