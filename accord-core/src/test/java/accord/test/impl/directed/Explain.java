package accord.test.impl.directed;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import accord.burn.SimulationException;
import accord.test.impl.directed.schedule.Round;
import accord.test.impl.directed.schedule.Tracer;

/**
 * The explainer's trace tool (Track X; see {@code explainer/README.md}): runs one run of the schedule director and
 * writes its trace ({@link Tracer}) as {@code <out>.json} and as {@code <out>.js} (for the viewer, which opens from
 * {@code file://} and so cannot fetch JSON).
 * <pre>
 * Explain -config control -keys 1 -seed 7 -out explainer/traces/control-k1      (a fresh run at the current defaults)
 * Explain DirectedBurn -config X ... -genome L -out ...                        (a reproducer line, replayed as DirectedBurn would)
 * Explain -config control -ops 2 -find txns=2,recovery -seed 1 -tries 500 ...  (the first seed from -seed whose run matches)
 * Explain -config control -verify 200                                          (decisions identical with and without tracing)
 * Explain -fingerprint                                                         (Fingerprint with every run traced)
 * </pre>
 * Every other option is a {@link ScenarioOptions} option. {@code -director schedule} is implied.
 */
public class Explain
{
    public static void main(String[] args) throws IOException
    {
        if (args.length > 0 && args[0].equals("DirectedBurn"))
            args = java.util.Arrays.copyOfRange(args, 1, args.length);
        if (args.length > 0 && args[0].equals("-fingerprint"))
        {
            DirectedBurn.Result.defaultOnAttach = (simulation, result) -> { if (result.director != null) new Tracer(simulation, result.director, result.parts).attach(); };
            Fingerprint.main(java.util.Arrays.copyOfRange(args, 1, args.length));
            return;
        }
        boolean replay = java.util.Arrays.asList(args).contains("-genome");
        if (replay) args = DirectedBurn.reproducerArgs(args);
        String config = "control", genomeLine = null, out = null, find = null, title = null;
        long seed = 1;
        int tries = 1000, verify = 0, categories = 0;
        StringBuilder optionArgs = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-genome": genomeLine = args[i + 1]; break;
                case "-seed": seed = Long.parseLong(args[i + 1]); break;
                case "-out": out = args[i + 1]; break;
                case "-find": find = args[i + 1]; break;
                case "-tries": tries = Integer.parseInt(args[i + 1]); break;
                case "-verify": verify = Integer.parseInt(args[i + 1]); break;
                case "-categories": categories = Integer.parseInt(args[i + 1]); break;
                case "-title": title = args[i + 1]; break;
                default: optionArgs.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        String all = (cfg.options == null ? "" : cfg.options + ' ') + optionArgs;
        if (!(' ' + all + ' ').contains(" -director ")) all += " -director schedule";
        // (a trace must not depend on the machine's load: no per-run CPU budget unless one is given)
        if (!(' ' + all + ' ').contains(" -max-run-seconds ")) all += " -max-run-seconds 600";
        ScenarioOptions options = ScenarioOptions.fromArgs(all.trim());

        if (verify > 0)
        {
            int same = 0;
            long maxPlain = 0, maxTraced = 0;
            for (int i = 0 ; i < verify ; ++i)
            {
                Genome genome = Genome.random(seed + i, options);
                DirectedBurn.Result plain = new DirectedBurn.Result();
                String o1 = FaultBench.outcome(genome, plain);
                DirectedBurn.Result traced = new DirectedBurn.Result();
                Tracer[] tracer = new Tracer[1];
                traced.onAttach = (simulation, result) -> tracer[0] = new Tracer(simulation, result.director, result.parts).attach();
                String o2 = FaultBench.outcome(genome, traced);
                boolean ok = o1.equals(o2) && plain.decisionHash == traced.decisionHash && plain.actionHash == traced.actionHash && plain.reasonHash == traced.reasonHash
                             && plain.decisions == traced.decisions && plain.director.stats().equals(traced.director.stats());
                if (tracer[0] != null) tracer[0].toJson(Map.of()); // (formatting must not fail either)
                maxPlain = Math.max(maxPlain, plain.cpuNanos);
                maxTraced = Math.max(maxTraced, traced.cpuNanos);
                if (ok) ++same;
                else System.out.println("DIFFERENT seed " + (seed + i) + ": " + o1 + " vs " + o2 + ", decisions " + plain.decisions + " vs " + traced.decisions);
            }
            System.out.printf("EXPLAIN VERIFY %d/%d runs identical with and without tracing (%s%s); slowest run %.2fs CPU untraced, %.2fs traced%n", same, verify, config, all, maxPlain / 1e9, maxTraced / 1e9);
            return;
        }

        if (categories > 0)
        {
            Map<String, Integer> seen = new java.util.TreeMap<>();
            for (int i = 0 ; i < categories ; ++i)
                for (String c : categories(Genome.random(seed + i, options))) seen.merge(c, 1, Integer::sum);
            seen.forEach((c, n) -> System.out.println("CATEGORY " + n + " " + c));
            return;
        }

        Genome genome = null;
        Traced traced = null;
        if (genomeLine != null)
        {
            genome = Genome.parse(genomeLine, options);
            traced = trace(genome);
        }
        else
        {
            for (int i = 0 ; i < (find == null ? 1 : tries) ; ++i)
            {
                genome = Genome.random(seed + i, options);
                // (a search for a detection runs untraced first, and traces only a detecting run)
                if (find != null && find.contains("detected"))
                {
                    String o = FaultBench.outcome(genome, new DirectedBurn.Result());
                    if (o.equals("passed") || o.equals("limit")) continue;
                    System.out.println("EXPLAIN seed " + (seed + i) + ": " + o);
                }
                traced = trace(genome);
                if (find == null || matches(find, traced)) break;
                traced = null;
            }
            if (traced == null) { System.out.println("EXPLAIN no run matching " + find + " in " + tries + " seeds from " + seed); return; }
        }
        Map<String, Object> run = new LinkedHashMap<>();
        run.put("title", title != null ? title : config + " " + genome.lineage);
        run.put("config", config);
        run.put("options", options.toArgs());
        run.put("reproducer", "DirectedBurn -config " + config + ' ' + genome.options.toArgs() + " -genome " + genome.lineage);
        run.put("outcome", traced.outcome);
        try { run.put("commit", ExplainerSite.commit(ExplainerSite.findRoot())); } catch (RuntimeException e) { /* outside a checkout */ }
        run.put("decisions", traced.result.decisions);
        if (traced.failure != null) run.put("failure", traced.failure);
        if (!traced.outcome.equals("passed") && !traced.outcome.equals("limit"))
        {
            // (attribution, as FaultBench's: the same genome with the faults off)
            FaultBench.config("control").apply();
            String control = FaultBench.outcome(genome, new DirectedBurn.Result());
            cfg.apply();
            run.put("controlOutcome", control);
        }
        String json = traced.tracer.toJson(run);
        if (out == null) out = "explainer/traces/" + config + "-" + genome.lineage;
        Path json_ = Paths.get(out + ".json"), js = Paths.get(out + ".js");
        if (json_.getParent() != null) Files.createDirectories(json_.getParent());
        Files.write(json_, json.getBytes(StandardCharsets.UTF_8));
        String name = Paths.get(out).getFileName().toString();
        Files.write(js, ("(window.TRACES = window.TRACES || {})[" + quote(name) + "] = " + json + ";\n").getBytes(StandardCharsets.UTF_8));
        System.out.println("EXPLAIN wrote " + json_ + " (" + json.length() / 1024 + " KiB, " + traced.result.decisions + " decisions, " + traced.outcome + "): " + run.get("reproducer"));
    }

    static final class Traced
    {
        final DirectedBurn.Result result;
        final Tracer tracer;
        final String outcome;
        String failure;
        Traced(DirectedBurn.Result result, Tracer tracer, String outcome) { this.result = result; this.tracer = tracer; this.outcome = outcome; }
    }

    static Traced trace(Genome genome)
    {
        DirectedBurn.Result result = new DirectedBurn.Result();
        Tracer[] tracer = new Tracer[1];
        result.onAttach = (simulation, r) -> {
            if (r.director == null) throw new IllegalStateException("Explain needs the schedule director");
            tracer[0] = new Tracer(simulation, r.director, r.parts).attach();
        };
        String outcome, failure = null;
        try
        {
            DirectedBurn.run(genome, result);
            outcome = "passed";
        }
        catch (SimulationException e)
        {
            // (as FaultBench.outcome, keeping the failure's message for the viewer)
            Throwable cause = e.getCause() == null ? e : e.getCause();
            outcome = FaultBench.isBudgetExceeded(cause) ? "limit" : FaultBench.classify(cause);
            failure = cause.getClass().getSimpleName() + ": " + cause.getMessage();
            if (failure.length() > 1200) failure = failure.substring(0, 1200) + "...";
        }
        if (tracer[0] != null) tracer[0].detach();
        Traced traced = new Traced(result, tracer[0], outcome);
        traced.failure = failure;
        return traced;
    }

    /** @return whether the run matches every clause of {@code find}: {@code txns=N}, {@code recovery}, {@code passed}, {@code detected} */
    static boolean matches(String find, Traced traced)
    {
        if (traced.tracer == null) return false;
        for (String clause : find.split(","))
        {
            clause = clause.trim();
            if (clause.startsWith("txns="))
            {
                int n = Integer.parseInt(clause.substring(5));
                List<String> txns = new ArrayList<>();
                for (Round round : traced.result.parts.rounds)
                {
                    java.util.regex.Matcher m = java.util.regex.Pattern.compile("^(T\\d+)\\.").matcher(round.flow.label(Integer.MAX_VALUE));
                    if (m.find() && !txns.contains(m.group(1))) txns.add(m.group(1));
                }
                if (txns.size() != n) return false;
            }
            else if (clause.equals("recovery"))
            {
                boolean any = false;
                for (Round round : traced.result.parts.rounds) any |= round.flow.label(Integer.MAX_VALUE).matches(".*\\.REC\\d.*");
                if (!any) return false;
            }
            else if (clause.equals("passed")) { if (!traced.outcome.equals("passed")) return false; }
            else if (clause.equals("detected")) { if (traced.outcome.equals("passed") || traced.outcome.equals("limit")) return false; }
            else throw new IllegalArgumentException("Unknown -find clause: " + clause);
        }
        return true;
    }

    /** @return every decision category and counted note of the run (the strings the explainer's glossary must cover) */
    public static java.util.Set<String> categories(Genome genome)
    {
        Traced traced = trace(genome);
        java.util.Set<String> out = new java.util.TreeSet<>();
        if (traced.tracer == null) return out;
        traced.tracer.categories(out);
        return out;
    }

    static String quote(String s)
    {
        return '"' + s.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
    }
}
