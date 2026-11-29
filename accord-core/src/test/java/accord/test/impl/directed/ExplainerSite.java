package accord.test.impl.directed;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import accord.test.impl.directed.schedule.Schedule;

/**
 * The explainer's generator (Track X; {@code explainer/README.md}): reads the glossary source ({@code
 * explainer/glossary.md}), the parameters' table ({@code plans/parameters.md}), the {@link Schedule.Options} fields
 * (their effective defaults by reflection, their javadoc from the source) and the decision steps of {@code
 * RoundEngine.redecide} (its numbered comments), and writes {@code glossary.js} for the viewer: into a generated copy
 * ({@code -out}, with the hand-written files and an index of the copy's traces), and into the tracked {@code explainer/}
 * only with {@code -tracked} (when a developer regenerates it for a commit).
 * <pre>
 * ExplainerSite [-root &lt;repository&gt;] [-tracked] [-out &lt;dir&gt; [-code-base &lt;path from dir to the directed package&gt;]]
 * </pre>
 * Everything here is read at generation time, so the site follows the code; {@code ExplainerSyncTest} checks the
 * glossary covers what the code emits and names only what exists.
 */
public class ExplainerSite
{
    static final String DIRECTED = "accord-core/src/test/java/accord/test/impl/directed/";
    /** the one command that regenerates the examples and the site (from the repository root), shown on both pages */
    static final String REGENERATE = "explainer/tools/examples.sh [classpath file] [copy dir]";

    public static final class Entry
    {
        public String id, title, kind = "concept", body = "";
        public List<String> match = new ArrayList<>(), params = new ArrayList<>(), code = new ArrayList<>(), see = new ArrayList<>();
        public String design = "";
    }

    public static void main(String[] args) throws IOException
    {
        Path root = null, out = null;
        String codeBase = null;
        boolean tracked = false;
        for (int i = 0 ; i < args.length ; ++i)
        {
            switch (args[i])
            {
                case "-root": root = Paths.get(args[++i]); break;
                case "-out": out = Paths.get(args[++i]).toAbsolutePath().normalize(); break;
                case "-code-base": codeBase = args[++i]; break;
                case "-tracked": tracked = true; break;
                default: throw new IllegalArgumentException(args[i] + "; usage: ExplainerSite [-root <repository>] [-tracked] [-out <dir> [-code-base <path>]]");
            }
        }
        if (!tracked && out == null)
            throw new IllegalArgumentException("nothing to write: give -out <dir> (a generated copy) and/or -tracked (rewrite explainer/glossary.js and traces/index.js, for a commit)");
        if (root == null) root = findRoot();
        Path site = root.resolve("explainer");
        if (tracked)
        {
            Files.write(site.resolve("glossary.js"), ("window.GLOSSARY = " + glossaryJson(root, "../" + DIRECTED) + ";\n").getBytes(StandardCharsets.UTF_8));
            System.out.println("EXPLAINER wrote " + site.resolve("glossary.js"));
            writeTraceIndex(site.resolve("traces"));
        }
        if (out != null && !out.equals(site.toAbsolutePath().normalize()))
        {
            // (the copy gets the hand-written files; its glossary.js and trace index are generated for it, so that the
            //  tracked generated files are left alone; its traces are whatever is in <out>/traces)
            copyStatic(site, out);
            if (codeBase == null) codeBase = out.relativize(root.toAbsolutePath().normalize().resolve(DIRECTED)).toString().replace('\\', '/') + '/';
            Files.write(out.resolve("glossary.js"), ("window.GLOSSARY = " + glossaryJson(root, codeBase) + ";\n").getBytes(StandardCharsets.UTF_8));
            Files.createDirectories(out.resolve("traces"));
            writeTraceIndex(out.resolve("traces"));
            System.out.println("EXPLAINER wrote the site to " + out + " (code links to " + codeBase + ")");
        }
    }

    /** copy the site's hand-written files (everything but the generated glossary.js and traces/) */
    static void copyStatic(Path from, Path to) throws IOException
    {
        try (Stream<Path> files = Files.walk(from))
        {
            for (Path p : (Iterable<Path>) files::iterator)
            {
                Path rel = from.relativize(p);
                if (rel.toString().equals("glossary.js") || rel.startsWith("traces")) continue;
                Path target = to.resolve(rel.toString());
                if (Files.isDirectory(p)) Files.createDirectories(target);
                else Files.copy(p, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }

    /** write {@code traces/index.js}: the traces (each {@code <name>.json} with its {@code <name>.js}) and their titles, for the viewer */
    static void writeTraceIndex(Path traces) throws IOException
    {
        if (!Files.isDirectory(traces)) return;
        List<String> names = new ArrayList<>();
        try (Stream<Path> files = Files.list(traces)) { files.map(p -> p.getFileName().toString()).filter(n -> n.endsWith(".json")).sorted().forEach(names::add); }
        StringBuilder sb = new StringBuilder("window.TRACE_LIST = [\n");
        for (String n : names)
        {
            String name = n.substring(0, n.length() - 5);
            String head = new String(Files.readAllBytes(traces.resolve(n)), StandardCharsets.UTF_8);
            Matcher m = Pattern.compile("\"title\":\"((?:[^\"\\\\]|\\\\.)*)\"").matcher(head.substring(0, Math.min(head.length(), 4000)));
            sb.append("  {\"name\":").append(q(name)).append(",\"title\":").append(m.find() ? '"' + m.group(1) + '"' : q(name)).append("},\n");
        }
        sb.append("];\n");
        Files.write(traces.resolve("index.js"), sb.toString().getBytes(StandardCharsets.UTF_8));
        System.out.println("EXPLAINER indexed " + names.size() + " traces in " + traces.resolve("index.js"));
    }

    /** @return the repository root: the nearest ancestor of the working directory with {@code explainer/glossary.md} */
    public static Path findRoot()
    {
        for (Path p = Paths.get("").toAbsolutePath() ; p != null ; p = p.getParent())
            if (Files.exists(p.resolve("explainer/glossary.md"))) return p;
        throw new IllegalStateException("No explainer/glossary.md above " + Paths.get("").toAbsolutePath());
    }

    // ------------------------------------------------------------------ sources

    public static List<Entry> glossary(Path root) throws IOException
    {
        List<Entry> entries = new ArrayList<>();
        Entry e = null;
        boolean inComment = false;
        StringBuilder body = new StringBuilder();
        for (String line : Files.readAllLines(root.resolve("explainer/glossary.md")))
        {
            if (line.startsWith("<!--")) inComment = true;
            if (inComment) { if (line.contains("-->")) inComment = false; continue; }
            if (line.startsWith("## "))
            {
                if (e != null) { e.body = body.toString().trim(); entries.add(e); }
                body.setLength(0);
                e = new Entry();
                String[] h = line.substring(3).split("\\|", 2);
                e.id = h[0].trim();
                e.title = h.length > 1 ? h[1].trim() : e.id;
                continue;
            }
            if (e == null) continue;
            Matcher m = Pattern.compile("^- (kind|match|params|code|design|see): (.*)$").matcher(line);
            if (m.matches() && body.toString().trim().isEmpty())
            {
                String v = m.group(2).trim();
                switch (m.group(1))
                {
                    case "kind": e.kind = v; break;
                    case "design": e.design = v; break;
                    case "match": { Matcher q = Pattern.compile("`([^`]*)`").matcher(v); while (q.find()) e.match.add(q.group(1)); break; }
                    case "params": e.params.addAll(split(v)); break;
                    case "code": e.code.addAll(split(v)); break;
                    case "see": e.see.addAll(split(v)); break;
                }
                continue;
            }
            body.append(line).append('\n');
        }
        if (e != null) { e.body = body.toString().trim(); entries.add(e); }
        return entries;
    }

    static List<String> split(String v)
    {
        List<String> out = new ArrayList<>();
        for (String s : v.split(",")) if (!s.trim().isEmpty()) out.add(s.trim());
        return out;
    }

    /** @return the {@link Schedule.Options} fields' names (instance fields, in declaration order) */
    public static List<String> optionNames()
    {
        List<String> out = new ArrayList<>();
        for (Field f : Schedule.Options.class.getDeclaredFields())
            if (!Modifier.isStatic(f.getModifiers()) && !f.isSynthetic()) out.add(f.getName());
        return out;
    }

    /** @return the effective defaults of the options (as {@link ScenarioOptions} sets them for the schedule director), as text */
    public static Map<String, String> optionDefaults(Schedule.Options options)
    {
        Map<String, String> out = new LinkedHashMap<>();
        for (Field f : Schedule.Options.class.getDeclaredFields())
        {
            if (Modifier.isStatic(f.getModifiers()) || f.isSynthetic()) continue;
            try
            {
                f.setAccessible(true);
                out.put(f.getName(), text(f.get(options)));
            }
            catch (ReflectiveOperationException | RuntimeException ex) { out.put(f.getName(), "?"); }
        }
        return out;
    }

    static String text(Object v)
    {
        if (v == null) return "null";
        if (v instanceof float[]) return join(Arrays.toString((float[]) v));
        if (v instanceof double[]) return join(Arrays.toString((double[]) v));
        if (v instanceof int[]) return join(Arrays.toString((int[]) v));
        if (v instanceof Object[]) return join(Arrays.deepToString((Object[]) v));
        return String.valueOf(v);
    }

    static String join(String array)
    {
        return array.replaceAll("^\\[|\\]$", "").replace(", ", "/");
    }

    /** @return the javadoc of each {@link Schedule.Options} field, from the source (flattened to one line) */
    public static Map<String, String> optionJavadoc(Path root) throws IOException
    {
        List<String> lines = Files.readAllLines(root.resolve(DIRECTED + "schedule/Schedule.java"));
        Map<String, String> out = new LinkedHashMap<>();
        int start = -1;
        for (int i = 0 ; i < lines.size() ; ++i) if (lines.get(i).contains("public static final class Options")) { start = i; break; }
        if (start < 0) return out;
        StringBuilder doc = null;
        String last = "";
        Pattern field = Pattern.compile("^        public (?!static|final class|Options\\()[\\w.<>\\[\\]?@, ]+?\\s+(\\w+)\\s*(=|;)(.*)$");
        for (int i = start + 1 ; i < lines.size() ; ++i)
        {
            String line = lines.get(i);
            if (line.startsWith("    }")) break;
            String t = line.trim();
            if (t.startsWith("/**")) { doc = new StringBuilder(); }
            if (doc != null)
            {
                doc.append(' ').append(t.replaceAll("^/\\*\\*|\\*/$|^\\*", "").trim());
                if (t.endsWith("*/")) { last = doc.toString().trim(); doc = null; }
                continue;
            }
            Matcher m = field.matcher(line);
            if (m.matches())
            {
                String text = clean(last);
                out.put(m.group(1), text);
                // further names declared on the same line (e.g. "a = 0f, b = 0f;")
                Matcher more = Pattern.compile(",\\s*(\\w+)\\s*=").matcher(m.group(3));
                while (more.find()) out.put(more.group(1), text);
                // (a field right after another without its own javadoc shares it, e.g. catchUpPreAccept, catchUpAccept, ...)
            }
            else if (!t.isEmpty() && !t.startsWith("//") && !t.startsWith("@")) last = "";
        }
        return out;
    }

    static String clean(String javadoc)
    {
        return javadoc.replaceAll("\\{@(link|code)\\s+([^}]*)}", "$2").replaceAll("<[^>]+>", "").replace("&amp;", "&").replaceAll("\\s+", " ").trim();
    }

    /** @return plans/parameters.md's rows by parameter name: the section and the cells by column header */
    public static Map<String, Map<String, String>> parameterRows(Path root) throws IOException
    {
        Map<String, Map<String, String>> out = new LinkedHashMap<>();
        String section = "";
        List<String> header = null;
        for (String line : Files.readAllLines(root.resolve("plans/parameters.md")))
        {
            if (line.startsWith("## ")) { section = line.substring(3).trim(); header = null; continue; }
            if (!line.startsWith("|")) { header = null; continue; }
            List<String> cells = new ArrayList<>();
            for (String c : line.substring(1).split("\\|", -1)) cells.add(c.trim());
            if (!cells.isEmpty() && cells.get(cells.size() - 1).isEmpty()) cells.remove(cells.size() - 1);
            if (header == null) { header = cells; continue; }
            if (cells.get(0).startsWith("---")) continue;
            Map<String, String> row = new LinkedHashMap<>();
            row.put("section", section);
            for (int i = 0 ; i < cells.size() && i < header.size() ; ++i) row.put(header.get(i), cells.get(i));
            for (String name : parameterNames(cells.get(0))) out.putIfAbsent(name, row);
        }
        return out;
    }

    /** @return the identifiers in backticks in a parameters.md first cell (not the {@code -schedule-...} options) */
    public static List<String> parameterNames(String cell)
    {
        List<String> out = new ArrayList<>();
        Matcher m = Pattern.compile("`([A-Za-z][A-Za-z0-9]*)`").matcher(cell);
        while (m.find()) out.add(m.group(1));
        return out;
    }

    /** @return the numbered steps of {@code RoundEngine.redecide} (its {@code // 1.}, {@code // 1a.} comments, with their continuation lines) */
    public static List<String[]> cheatSheet(Path root) throws IOException
    {
        List<String> lines = Files.readAllLines(root.resolve(DIRECTED + "schedule/RoundEngine.java"));
        List<String[]> out = new ArrayList<>();
        boolean in = false;
        String[] cur = null;
        Pattern step = Pattern.compile("^\\s*// (\\d+[a-z]?)\\. (.*)$");
        for (String line : lines)
        {
            if (line.contains("protected @Nullable Decision redecide(")) { in = true; continue; }
            if (!in) continue;
            if (line.startsWith("    }")) break;
            Matcher m = step.matcher(line);
            if (m.matches()) { cur = new String[] { m.group(1), m.group(2).trim() }; out.add(cur); continue; }
            String t = line.trim();
            if (t.startsWith("// (") && cur != null) { cur = new String[] { "", t.substring(2).trim() }; out.add(cur); continue; }
            if (cur != null && t.startsWith("//")) { cur[1] += ' ' + t.substring(2).trim(); continue; }
            cur = null;
        }
        for (String[] s : out) { if (s[1].startsWith("(") && s[1].endsWith(")")) s[1] = s[1].substring(1, s[1].length() - 1); s[1] = s[1].replaceAll("\\s+", " "); }
        return out;
    }

    /** @return the source file and line of a {@code Class} or {@code Class#method} reference, or null if none */
    public static String[] codeRef(Path root, String ref) throws IOException
    {
        String cls = ref.contains("#") ? ref.substring(0, ref.indexOf('#')) : ref;
        String method = ref.contains("#") ? ref.substring(ref.indexOf('#') + 1) : null;
        for (String dir : new String[] { "schedule/", "" })
        {
            Path file = root.resolve(DIRECTED + dir + cls + ".java");
            if (!Files.exists(file)) continue;
            List<String> lines = Files.readAllLines(file);
            if (method == null) return new String[] { dir + cls + ".java", "1" };
            Pattern decl = Pattern.compile("^\\s+(?:(?:public|protected|private|static|final|synchronized|abstract|@Nullable|@Override)\\s+)*[\\w.<>\\[\\]?, @]+\\s+" + Pattern.quote(method) + "\\s*\\([^;]*$");
            for (int i = 0 ; i < lines.size() ; ++i)
                if (decl.matcher(lines.get(i)).find() && !lines.get(i).contains(" new ") && !lines.get(i).trim().startsWith("return"))
                    return new String[] { dir + cls + ".java", String.valueOf(i + 1) };
            Pattern fieldDecl = Pattern.compile("^\\s+[\\w.<>\\[\\]?, @]+\\s+" + Pattern.quote(method) + "\\s*(=|;)");
            for (int i = 0 ; i < lines.size() ; ++i)
                if (fieldDecl.matcher(lines.get(i)).find())
                    return new String[] { dir + cls + ".java", String.valueOf(i + 1) };
            return null;
        }
        return null;
    }

    // ------------------------------------------------------------------ output

    static String glossaryJson(Path root, String codeBase) throws IOException
    {
        Schedule.Options effective = ScenarioOptions.fromArgs("-director schedule").scheduleOptions();
        Map<String, String> defaults = optionDefaults(effective), initial = optionDefaults(new Schedule.Options());
        Map<String, String> javadoc = optionJavadoc(root);
        Map<String, Map<String, String>> rows = parameterRows(root);
        StringBuilder sb = new StringBuilder("{");
        sb.append("\"codeBase\":").append(q(codeBase));
        sb.append(",\"commit\":").append(q(commit(root)));
        sb.append(",\"regenerate\":").append(q(REGENERATE));
        sb.append(",\"entries\":[");
        boolean first = true;
        for (Entry e : glossary(root))
        {
            if (!first) sb.append(',');
            first = false;
            sb.append("{\"id\":").append(q(e.id)).append(",\"title\":").append(q(e.title)).append(",\"kind\":").append(q(e.kind))
              .append(",\"design\":").append(q(e.design)).append(",\"body\":").append(q(e.body))
              .append(",\"match\":").append(list(e.match)).append(",\"params\":").append(list(e.params)).append(",\"see\":").append(list(e.see))
              .append(",\"code\":[");
            for (int i = 0 ; i < e.code.size() ; ++i)
            {
                String[] ref = codeRef(root, e.code.get(i));
                if (i > 0) sb.append(',');
                sb.append("{\"ref\":").append(q(e.code.get(i))).append(",\"file\":").append(q(ref == null ? null : ref[0])).append(",\"line\":").append(ref == null ? "null" : ref[1]).append('}');
            }
            sb.append("]}");
        }
        sb.append("],\"params\":{");
        first = true;
        for (String name : optionNames())
        {
            if (!first) sb.append(',');
            first = false;
            Map<String, String> row = rows.get(name);
            sb.append(q(name)).append(":{\"default\":").append(q(defaults.get(name))).append(",\"initial\":").append(q(initial.get(name)))
              .append(",\"javadoc\":").append(q(javadoc.get(name))).append(",\"row\":");
            if (row == null) sb.append("null");
            else
            {
                sb.append('{');
                boolean f2 = true;
                for (Map.Entry<String, String> c : row.entrySet()) { if (!f2) sb.append(','); f2 = false; sb.append(q(c.getKey())).append(':').append(q(c.getValue())); }
                sb.append('}');
            }
            sb.append('}');
        }
        sb.append("},\"cheatSheet\":[");
        first = true;
        for (String[] s : cheatSheet(root)) { if (!first) sb.append(','); first = false; sb.append('[').append(q(s[0])).append(',').append(q(s[1])).append(']'); }
        sb.append("]}");
        return sb.toString();
    }

    static String commit(Path root)
    {
        try
        {
            Process p = new ProcessBuilder("git", "-C", root.toString(), "log", "-1", "--format=%h %cd", "--date=short").redirectErrorStream(true).start();
            String s = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            if (p.waitFor() != 0) return "";
            Process d = new ProcessBuilder("git", "-C", root.toString(), "diff", "--quiet", "HEAD", "--", "accord-core/src/test/java/accord/test/impl/directed", "explainer/glossary.md", "plans/parameters.md").start();
            return d.waitFor() == 0 ? s : s + " + uncommitted changes";
        }
        catch (IOException | InterruptedException e) { return ""; }
    }

    static String list(List<String> l)
    {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0 ; i < l.size() ; ++i) { if (i > 0) sb.append(','); sb.append(q(l.get(i))); }
        return sb.append(']').toString();
    }

    static String q(String s)
    {
        if (s == null) return "null";
        StringBuilder sb = new StringBuilder("\"");
        for (char c : s.toCharArray())
        {
            switch (c)
            {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\t': sb.append("\\t"); break;
                case '<': sb.append("\\u003c"); break;
                default: if (c < 0x20) sb.append(String.format("\\u%04x", (int) c)); else sb.append(c);
            }
        }
        return sb.append('"').toString();
    }

    /** the prefix of {@code entries}' match lists that {@code category} matches longest, as "id", or null if none */
    public static String entryOf(List<Entry> entries, String category)
    {
        String best = null;
        int len = -1;
        for (Entry e : entries)
            for (String m : e.match)
                if (category.startsWith(m) && m.length() > len) { len = m.length(); best = e.id; }
        return best;
    }
}
