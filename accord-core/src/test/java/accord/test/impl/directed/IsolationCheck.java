package accord.test.impl.directed;

import java.util.ArrayList;
import java.util.List;

/**
 * Whether a run depends on what the JVM ran before it: runs a set of genomes, then other runs (other options and
 * genomes), then the set again, and reports each genome whose decisions (count and hash of their descriptions)
 * differ between the two. Usage: {@code IsolationCheck [-config control] [-runs 20] [-between 200]
 * [-between-args "<options>"] <options>}
 */
public class IsolationCheck
{
    public static void main(String[] args)
    {
        String config = "control", betweenArgs = null;
        int runs = 20, between = 200;
        StringBuilder shared = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-between": between = Integer.parseInt(args[i + 1]); break;
                case "-between-args": betweenArgs = args[i + 1]; break;
                default: shared.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        ScenarioOptions options = ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options));
        ScenarioOptions other = betweenArgs == null ? options : ScenarioOptions.fromArgs(betweenArgs + (cfg.options == null ? "" : " " + cfg.options));
        List<String> first = signatures(options, 0x150L, runs);
        signatures(other, 0xB0B0L, between);
        List<String> second = signatures(options, 0x150L, runs);
        int differ = 0;
        for (int i = 0 ; i < runs ; ++i)
        {
            if (first.get(i).equals(second.get(i))) continue;
            ++differ;
            System.out.printf("ISOLATION differs genome %d: %s vs %s%n", i, first.get(i), second.get(i));
        }
        System.out.printf("ISOLATION %s: %d of %d genomes differ after %d other runs%n", config, differ, runs, between);
        for (int i = 0 ; i < Math.min(runs, 5) ; ++i)
            System.out.printf("ISOLATION cpu genome %d: %.3fs cold, %.3fs warm%n", i, CPU.get(i) / 1e9, CPU.get(runs + between + i) / 1e9);
    }

    static final List<Long> CPU = new ArrayList<>();

    static List<String> signatures(ScenarioOptions options, long seed, int runs)
    {
        List<String> out = new ArrayList<>();
        for (int i = 0 ; i < runs ; ++i)
            out.add(signature(Genome.random(seed + i, options)));
        return out;
    }

    static String signature(Genome genome)
    {
        DirectedBurn.Result r = new DirectedBurn.Result();
        String outcome = FaultBench.outcome(genome, r);
        CPU.add(r.cpuNanos);
        return outcome + ' ' + r.decisions + ':' + Integer.toHexString(r.decisionHash) + ':' + Integer.toHexString(r.actionHash);
    }
}
