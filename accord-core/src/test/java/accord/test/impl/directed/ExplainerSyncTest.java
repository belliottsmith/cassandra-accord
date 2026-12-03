package accord.test.impl.directed;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import accord.test.impl.directed.ExplainerSite.Entry;
import accord.test.impl.directed.schedule.Tracer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Keeps the explainer ({@code explainer/}, Track X) in sync with the code: every decision category and counted note
 * that runs emit, every category literal of {@code RoundEngine}, and every {@code Schedule.Options} field has a
 * glossary entry; every entry names only parameters, code, entries and categories that exist; and tracing does not
 * change a run. A failure names what to add to (or remove from) {@code explainer/glossary.md}.
 */
public class ExplainerSyncTest
{
    // the burn test's protocol configuration, before anything uses it (tests share a JVM fork in any order)
    static { accord.test.impl.directed.DirectedBurn.configure(); }

    /**
     * Runs here must not depend on the machine: the default per-run CPU budget (2s, {@link ScenarioOptions}) can end a
     * run early when the test JVM is loaded or logging, and differently with and without tracing (2026-11-27: one
     * failure with no code change). With a large budget a run ends only by its deterministic step limits.
     */
    static final String RUN_OPTIONS = "-director schedule -max-run-seconds 600";

    static Path root;
    static List<Entry> entries;
    static Set<String> literals;

    @BeforeAll
    static void load() throws IOException
    {
        root = ExplainerSite.findRoot();
        entries = ExplainerSite.glossary(root);
        literals = new HashSet<>();
        try (var files = Files.list(root.resolve(ExplainerSite.DIRECTED + "schedule")))
        {
            for (Path p : (Iterable<Path>) files::iterator) literals.addAll(literals(p));
        }
        literals.addAll(literals(root.resolve(ExplainerSite.DIRECTED + "DirectedSimulation.java")));
    }

    static List<String> literals(Path file) throws IOException
    {
        List<String> out = new ArrayList<>();
        Matcher m = Pattern.compile("\"((?:[^\"\\\\]|\\\\.)*)\"").matcher(Files.readString(file));
        while (m.find()) out.add(m.group(1));
        return out;
    }

    @Test
    public void everyOptionHasAnEntry()
    {
        Set<String> listed = new HashSet<>();
        for (Entry e : entries) listed.addAll(e.params);
        List<String> missing = new ArrayList<>();
        for (String name : ExplainerSite.optionNames()) if (!listed.contains(name)) missing.add(name);
        assertTrue(missing.isEmpty(), "Schedule.Options fields without a glossary entry (add them to an entry's params in explainer/glossary.md): " + missing);
    }

    @Test
    public void entriesNameWhatExists() throws IOException
    {
        List<String> options = ExplainerSite.optionNames();
        Set<String> ids = new HashSet<>();
        for (Entry e : entries) assertTrue(ids.add(e.id), "duplicate glossary id " + e.id);
        List<String> stale = new ArrayList<>();
        for (Entry e : entries)
        {
            for (String p : e.params) if (!options.contains(p)) stale.add(e.id + ": param " + p);
            for (String c : e.code) if (ExplainerSite.codeRef(root, c) == null) stale.add(e.id + ": code " + c);
            for (String s : e.see) if (!ids.contains(s)) stale.add(e.id + ": see " + s);
            for (String m : e.match)
            {
                boolean found = false;
                for (String l : literals) if (l.startsWith(m) || (l.length() >= 6 && m.startsWith(l))) { found = true; break; }
                if (!found) stale.add(e.id + ": match `" + m + "`");
            }
            assertTrue(!e.body.isEmpty(), e.id + " has no text");
        }
        assertTrue(stale.isEmpty(), "glossary entries naming what no longer exists (explainer/glossary.md): " + stale);
    }

    @Test
    public void everyEngineCategoryHasAnEntry() throws IOException
    {
        String source = Files.readString(root.resolve(ExplainerSite.DIRECTED + "schedule/RoundEngine.java"));
        Set<String> categories = new TreeSet<>();
        for (String regex : new String[] { "counts\\.merge\\(\"([^\"]+)\"", "deliver\\([^,()]+, \"([^\"]+)\"", "new Action\\([^,()]+, \\w+, \"([^\"]+)\"", "Decision\\.of\\([^,()]+, \\w+, \"([^\"]+)\"" })
        {
            Matcher m = Pattern.compile(regex).matcher(source);
            while (m.find()) categories.add(m.group(1));
        }
        assertTrue(categories.size() > 30, "found only " + categories.size() + " category literals in RoundEngine: the extraction is broken");
        List<String> missing = new ArrayList<>();
        for (String c : categories) if (ExplainerSite.entryOf(entries, c) == null) missing.add(c);
        assertTrue(missing.isEmpty(), "RoundEngine categories without a glossary entry (add a match prefix in explainer/glossary.md): " + missing);
    }

    @Test
    public void everyCategoryRunsEmitHasAnEntry()
    {
        Set<String> missing = new TreeSet<>();
        for (String keys : new String[] { "1", "2" })
        {
            FaultBench.config("control").apply();
            ScenarioOptions options = ScenarioOptions.fromArgs(RUN_OPTIONS + " -keys " + keys);
            for (int i = 0 ; i < 40 ; ++i)
            {
                Genome genome = Genome.random(0x5EC0000L + i, options);
                Set<String> categories = Explain.categories(genome);
                for (String c : categories)
                    if (ExplainerSite.entryOf(entries, c) == null) missing.add(c);
                // (the same run twice emits the same categories: a check that the test itself is deterministic)
                if (i < 5) assertEquals(categories, Explain.categories(Genome.random(0x5EC0000L + i, options)), "a control run's categories differ between two runs of seed " + i + " at keys " + keys);
            }
        }
        assertTrue(missing.isEmpty(), "categories or notes emitted by control runs without a glossary entry (add a match prefix in explainer/glossary.md): " + missing);
    }

    @Test
    public void tracingChangesNothing()
    {
        FaultBench.config("control").apply();
        ScenarioOptions options = ScenarioOptions.fromArgs(RUN_OPTIONS + " -keys 2");
        for (int i = 0 ; i < 15 ; ++i)
        {
            Genome genome = Genome.random(0x7AC0000L + i, options);
            DirectedBurn.Result plain = new DirectedBurn.Result();
            String a = FaultBench.outcome(genome, plain);
            DirectedBurn.Result traced = new DirectedBurn.Result();
            Tracer[] tracer = new Tracer[1];
            traced.onAttach = (simulation, result) -> tracer[0] = new Tracer(simulation, result.director, result.parts).attach();
            String b = FaultBench.outcome(genome, traced);
            assertEquals(a, b, "outcomes differ with tracing, seed " + i);
            assertTrue(!a.equals("limit"), "seed " + i + " hit a run limit: choose seeds whose runs complete");
            assertEquals(plain.decisionHash, traced.decisionHash, "decisions differ with tracing, seed " + i);
            assertEquals(plain.actionHash, traced.actionHash);
            assertEquals(plain.director.stats(), traced.director.stats());
            assertTrue(tracer[0].toJson(Map.of()).startsWith("{"));
        }
    }

    @Test
    public void glossaryGenerates() throws IOException
    {
        String json = ExplainerSite.glossaryJson(root, "../");
        assertTrue(json.contains("\"cheatSheet\":[[\"1\""), "RoundEngine.redecide's numbered step comments were not found");
    }
}
