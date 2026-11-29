package accord.test.impl.directed.schedule;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.test.impl.directed.Choice;
import accord.test.impl.directed.DirectedNetwork;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.topology.Shard;

/**
 * The explainer's trace of one run (Track X; {@code explainer/README.md}): per decision, what was decided (verb,
 * category, message), every category the director counted while deciding it (its <em>notes</em>: the rules that
 * fired and the levels drawn, through the single hook {@link TracedCounts}), the round events registered and opened,
 * and, under the levels model ({@link RoundEngine}), the pending set and the open window after it. Run-level context:
 * topology, transactions, the schedule's text and its run-level genes.
 * <p>
 * <b>Must not affect the run:</b> it draws no randomness, and only reads the director's state ({@link
 * RoundEngine#genesOf} is a pure keyed function; round keys are read from {@link RoundEngine#keys} only when the
 * engine has computed them). {@code Explain -verify} checks that decisions are identical with and without it.
 */
public final class Tracer implements DirectedSimulation.DecisionListener, DirectedNetwork.Listener
{
    final DirectedSimulation simulation;
    final @Nullable ScheduleDirector director;
    final @Nullable RoundEngine engine;
    final Rounds parts;

    final Map<InFlight, Integer> messageIds = new IdentityHashMap<>();
    final List<InFlight> messages = new ArrayList<>();
    final List<Integer> messageFirstStep = new ArrayList<>();
    final List<String> messageEnd = new ArrayList<>();
    final Map<Round, Integer> roundIds = new IdentityHashMap<>();
    final List<Round> rounds = new ArrayList<>();
    final List<Integer> messageRound = new ArrayList<>();
    /** in flight now, by id, in send order */
    final Map<Integer, InFlight> inFlight = new LinkedHashMap<>();

    final Map<Object, EventInfo> eventInfo = new IdentityHashMap<>();
    final List<EventInfo> eventList = new ArrayList<>();
    final Set<Object> seenActions = Collections.newSetFromMap(new IdentityHashMap<>());
    Map<Integer, Long> lastPending = new LinkedHashMap<>();
    /** the actions decided by events opened since the last decision (see {@link #opened}) */
    List<Object[]> openDecided = new ArrayList<>();

    final List<Step> steps = new ArrayList<>();
    List<String> notes = new ArrayList<>();
    /** what happened to messages since the last decision (e.g. sent by the work the last decision caused) */
    List<Integer> sentSince = new ArrayList<>();
    final String initialText;

    static final class EventInfo
    {
        final Object event;
        final long index;
        final Round round;
        final int registeredAt;
        int openedAt = -1;
        String key, kind, cutLevel;
        List<Integer> cut;
        Map<String, Object> genes;
        EventInfo(Object event, long index, Round round, int registeredAt) { this.event = event; this.index = index; this.round = round; this.registeredAt = registeredAt; }
    }

    static final class Step
    {
        long call;
        String verb, category, reason, choice, choiceKind;
        int message = -1;
        List<String> notes;
        List<Integer> sent, registered, opened, inFlight;
        List<long[]> pending;
        /** newly decided actions of the window: message, verb, category, the event that decided them */
        List<Object[]> decided;
        /** the window's remaining actions: message ids */
        List<Integer> window;
        List<Long> queue;
    }

    public Tracer(DirectedSimulation simulation, @Nullable ScheduleDirector director, Rounds parts)
    {
        this.simulation = simulation;
        this.director = director;
        this.engine = director instanceof RoundEngine ? (RoundEngine) director : null;
        this.parts = parts;
        this.initialText = director == null ? null : director.schedule.toText();
    }

    /** attach to the simulation, its network and the director's counts */
    public Tracer attach()
    {
        simulation.addDecisionListener(this);
        simulation.network().addListener(this);
        if (director != null && director.counts instanceof TracedCounts)
        {
            ((TracedCounts) director.counts).listener = (key, value) -> notes.add(value == 1 ? key : key + " \u00d7" + value);
            ((TracedCounts) director.counts).tracer = this;
        }
        return this;
    }

    /** detach from the director's counts (the other listeners are the simulation's, which ends with the run) */
    public void detach()
    {
        if (director != null && director.counts instanceof TracedCounts)
        {
            ((TracedCounts) director.counts).listener = null;
            ((TracedCounts) director.counts).tracer = null;
        }
    }

    /**
     * The hook in {@link RoundEngine}'s {@code open} (one line, after the window is filled): the actions the event
     * decided, recorded exactly (a window action may be enacted in the same call, before {@link #onDecision} sees the
     * window). A no-op unless a tracer is attached to the director's counts.
     */
    static void opened(java.util.Map<String, Integer> counts, RoundEngine.Event event, java.util.Collection<RoundEngine.Action> window)
    {
        if (!(counts instanceof TracedCounts) || ((TracedCounts) counts).tracer == null) return;
        Tracer tracer = ((TracedCounts) counts).tracer;
        for (RoundEngine.Action a : window)
            if (tracer.seenActions.add(a))
                tracer.openDecided.add(new Object[] { tracer.idOf(a.message), a.verb.name(), a.category, event.index });
    }

    private int idOf(InFlight message)
    {
        Integer id = messageIds.get(message);
        if (id != null) return id;
        id = messages.size();
        messageIds.put(message, id);
        messages.add(message);
        messageFirstStep.add(steps.size() - 1); // (the decision whose work sent it; -1 before the first)
        messageEnd.add(null);
        messageRound.add(-1);
        return id;
    }

    @Override public void onSend(InFlight message) { int id = idOf(message); inFlight.put(id, message); sentSince.add(id); }
    @Override public void onDeliver(InFlight message) { end(message, "delivered"); }
    @Override public void onDrop(InFlight message) { end(message, "dropped"); }
    @Override public void onFail(InFlight message) { end(message, "failed"); }

    private void end(InFlight message, String how)
    {
        int id = idOf(message);
        inFlight.remove(id);
        if (messageEnd.get(id) == null || how.equals("failed")) messageEnd.set(id, how + "@" + (steps.size() - 1)); // (the decision that did it)
    }

    @Override
    public void onDecision(long call, @Nullable Decision decision)
    {
        Step step = new Step();
        step.call = call;
        step.notes = notes;
        notes = new ArrayList<>();
        step.sent = sentSince;
        sentSince = new ArrayList<>();
        if (decision != null)
        {
            step.verb = decision.verb == null ? null : decision.verb.name();
            step.category = decision.category;
            step.reason = decision.reason;
            if (decision.choice instanceof InFlight)
            {
                step.message = idOf((InFlight) decision.choice);
                inFlight.putIfAbsent(step.message, (InFlight) decision.choice);
            }
            else if (decision.choice != null)
            {
                step.choiceKind = decision.choice.kind().name();
                step.choice = decision.choice.describe();
            }
        }
        else step.category = "end";
        for (int id : inFlight.keySet()) resolveRound(id);
        step.inFlight = new ArrayList<>(inFlight.keySet());
        if (engine != null) engineState(step);
        steps.add(step);
    }

    private void resolveRound(int id)
    {
        if (messageRound.get(id) >= 0) return;
        Round round = parts.round(messages.get(id));
        if (round == null) return;
        Integer r = roundIds.get(round);
        if (r == null) { r = rounds.size(); roundIds.put(round, r); rounds.add(round); }
        messageRound.set(id, r);
    }

    private void engineState(Step step)
    {
        int at = steps.size();
        List<EventInfo> fresh = new ArrayList<>();
        for (RoundEngine.Event e : engine.events.values())
            if (!eventInfo.containsKey(e)) fresh.add(new EventInfo(e, e.index, e.round, at));
        fresh.sort((a, b) -> Long.compare(a.index, b.index));
        step.registered = new ArrayList<>();
        for (EventInfo info : fresh) { eventInfo.put(info.event, info); eventList.add(info); step.registered.add((int) info.index); }
        Set<Object> queued = Collections.newSetFromMap(new IdentityHashMap<>());
        queued.addAll(engine.queue);
        step.queue = new ArrayList<>();
        for (RoundEngine.Event e : engine.queue) step.queue.add(e.index);
        step.opened = new ArrayList<>();
        EventInfo lastOpened = null;
        for (EventInfo info : eventList)
        {
            if (info.openedAt >= 0 || queued.contains(info.event)) continue;
            info.openedAt = at;
            opened(info);
            step.opened.add((int) info.index);
            lastOpened = info;
        }
        step.pending = new ArrayList<>();
        Map<Integer, Long> pending = new LinkedHashMap<>();
        for (Map.Entry<InFlight, Long> e : engine.pendingSet.entrySet())
        {
            int id = idOf(e.getKey());
            pending.put(id, e.getValue());
            step.pending.add(new long[] { id, e.getValue() });
        }
        lastPending = pending;
        step.window = new ArrayList<>();
        step.decided = openDecided;
        openDecided = new ArrayList<>();
        for (RoundEngine.Action a : engine.window)
        {
            int id = idOf(a.message);
            step.window.add(id);
            if (seenActions.add(a))
                step.decided.add(new Object[] { id, a.verb.name(), a.category, lastOpened == null ? -1 : lastOpened.index });
        }
    }

    private void opened(EventInfo info)
    {
        Round round = info.round;
        info.kind = round.kind;
        info.key = engine.keys.get(round);
        info.cutLevel = engine.cutLevelOf.get(round);
        Set<Id> cut = engine.cutOfRound.get(round);
        if (cut != null) { info.cut = new ArrayList<>(); for (Id id : cut) info.cut.add((int) id.id); Collections.sort(info.cut); }
        if (info.key == null) return;
        Schedule.RoundGenes genes = engine.genesOf(info.key, Levels.RoundKind.of(round.kind));
        Map<String, Object> g = new LinkedHashMap<>();
        g.put("source", director.schedule.roundGenes.containsKey(info.key) ? "explicit (schedule text)" : "keyed draw");
        g.put("cut", String.valueOf(genes.cut));
        if (genes.cut == Levels.Level.RANDOM) g.put("fraction", genes.fraction);
        g.put("fate", String.valueOf(genes.fate));
        g.put("mode", String.valueOf(genes.mode));
        g.put("reply", String.valueOf(genes.reply));
        if (genes.shards != null) g.put("shards", String.valueOf(genes.shards));
        if (genes.cu != null) g.put("cu", String.valueOf(genes.cu));
        info.genes = g;
    }

    /** add every decision category, counted note and window action category of the run to {@code out} (without counts) */
    public void categories(java.util.Set<String> out)
    {
        for (Step s : steps)
        {
            if (s.category != null) out.add(s.category);
            for (String n : s.notes) out.add(n.replaceFirst(" \u00d7\\d+$", ""));
            if (s.decided != null) for (Object[] d : s.decided) out.add((String) d[2]);
        }
        for (String n : notes) out.add(n.replaceFirst(" \u00d7\\d+$", ""));
    }

    // ------------------------------------------------------------------ output

    /** @return the trace as JSON (see {@code explainer/README.md} for its format) */
    public String toJson(Map<String, Object> run)
    {
        Json j = new Json();
        j.open('{');
        j.key("format").value(1);
        for (Map.Entry<String, Object> e : run.entrySet()) j.key(e.getKey()).value(e.getValue());
        j.key("model").value(engine != null ? "levels" : director != null ? "positions" : "none");
        context(j);
        if (director != null)
        {
            j.key("scheduleText").value(initialText);
            String text = director.schedule.toText();
            if (!text.equals(initialText)) j.key("scheduleTextAtEnd").value(text);
            j.key("runParams").value(runParams(director.schedule));
            j.key("stats").value(new LinkedHashMap<>(director.stats()));
        }
        j.key("rounds").open('[');
        for (int i = 0 ; i < rounds.size() ; ++i)
        {
            Round r = rounds.get(i);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", i);
            m.put("key", engine != null && engine.keys.containsKey(r) ? engine.keys.get(r) : r.key(Integer.MAX_VALUE));
            m.put("flow", r.flow.label(Integer.MAX_VALUE));
            m.put("kind", r.kind);
            m.put("occurrence", r.occurrence);
            m.put("txn", r.txn);
            m.put("ballot", r.ballot);
            RoundEngine.Event e = engine == null ? null : engine.events.get(r);
            if (e != null) m.put("event", e.index);
            j.value(m);
        }
        j.close(']');
        j.key("events").open('[');
        for (EventInfo info : eventList)
        {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("index", info.index);
            m.put("round", roundIds.containsKey(info.round) ? roundIds.get(info.round) : -1);
            m.put("key", info.key != null ? info.key : info.round.key(Integer.MAX_VALUE));
            m.put("flow", info.round.flow.label(Integer.MAX_VALUE));
            m.put("kind", info.round.kind);
            m.put("registeredAt", info.registeredAt);
            m.put("openedAt", info.openedAt);
            if (info.cutLevel != null) m.put("cutLevel", info.cutLevel);
            if (info.cut != null) m.put("cut", info.cut);
            if (info.genes != null) m.put("genes", info.genes);
            j.value(m);
        }
        j.close(']');
        j.key("messages").open('[');
        for (int i = 0 ; i < messages.size() ; ++i)
        {
            InFlight msg = messages.get(i);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", i);
            m.put("src", msg.src().id);
            m.put("dst", msg.dst().id);
            m.put("type", msg.message() == null ? "?" : msg.message().getClass().getSimpleName());
            m.put("reply", msg.isReply());
            m.put("client", msg.isFromClient());
            m.put("round", messageRound.get(i));
            m.put("txn", msg.txnId() == null ? null : msg.txnId().toString());
            m.put("first", messageFirstStep.get(i));
            m.put("end", messageEnd.get(i));
            j.value(m);
        }
        j.close(']');
        j.key("steps").open('[');
        for (Step s : steps)
        {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("call", s.call);
            m.put("verb", s.verb);
            m.put("category", s.category);
            if (s.reason != null && !s.reason.equals(s.category)) m.put("reason", s.reason);
            if (s.message >= 0) m.put("message", s.message);
            if (s.choice != null) { m.put("choice", s.choice); m.put("choiceKind", s.choiceKind); }
            if (!s.notes.isEmpty()) m.put("notes", s.notes);
            if (!s.sent.isEmpty()) m.put("sent", s.sent);
            if (s.registered != null && !s.registered.isEmpty()) m.put("registered", s.registered);
            if (s.opened != null && !s.opened.isEmpty()) m.put("opened", s.opened);
            if (s.decided != null && !s.decided.isEmpty()) m.put("decided", s.decided);
            m.put("inFlight", s.inFlight);
            if (s.pending != null) m.put("pending", s.pending);
            if (s.window != null && !s.window.isEmpty()) m.put("window", s.window);
            if (s.queue != null && !s.queue.isEmpty()) m.put("queue", s.queue);
            j.value(m);
        }
        j.close(']');
        if (!notes.isEmpty()) j.key("notesAtEnd").value(notes);
        j.close('}');
        return j.toString();
    }

    private void context(Json j)
    {
        List<Map<String, Object>> nodes = new ArrayList<>();
        for (Id id : new java.util.TreeSet<>(simulation.nodes().keySet())) { Map<String, Object> m = new LinkedHashMap<>(); m.put("id", id.id); nodes.add(m); }
        j.key("nodes").value(nodes);
        if (director == null) return;
        ScheduleContext context = director.context;
        List<Shard> shards = context.keyShards();
        List<Map<String, Object>> sh = new ArrayList<>();
        for (int i = 0 ; i < shards.size() ; ++i)
        {
            Shard s = shards.get(i);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("index", i);
            m.put("range", String.valueOf(s.range));
            List<Integer> ns = new ArrayList<>(), el = new ArrayList<>();
            for (Id id : s.nodes) { ns.add((int) id.id); if (s.isInFastPath(id)) el.add((int) id.id); }
            m.put("nodes", ns);
            m.put("electorate", el);
            m.put("rf", (int) s.rf);
            m.put("slowQuorum", (int) s.slowQuorumSize);
            m.put("fastQuorum", (int) s.simpleFastQuorumSize);
            m.put("recoveryQuorum", (int) s.recoveryQuorumSize);
            m.put("maxFailures", (int) s.maxFailures);
            sh.add(m);
        }
        j.key("shards").value(sh);
        List<Map<String, Object>> txns = new ArrayList<>();
        for (int op = 0 ; op < context.txnCount() ; ++op)
        {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("op", op);
            m.put("label", "T" + op);
            m.put("txnId", String.valueOf(context.txnId(op)));
            int[] keys = context.keys(op);
            if (keys != null) { List<Integer> k = new ArrayList<>(); for (int key : keys) k.add(key); m.put("keys", k); }
            Id coordinator = context.coordinator(op);
            m.put("coordinator", coordinator == null ? null : coordinator.id);
            List<Shard> own = context.shards(op);
            List<Integer> idx = new ArrayList<>();
            if (own != null) for (Shard s : own) idx.add(shards.indexOf(s));
            m.put("shards", idx);
            txns.add(m);
        }
        j.key("txns").value(txns);
    }

    /** the schedule's run-level genes and parameters (its fields of simple types), by name */
    static Map<String, Object> runParams(Schedule schedule)
    {
        Map<String, Object> out = new java.util.TreeMap<>();
        for (Field f : Schedule.class.getDeclaredFields())
        {
            if (Modifier.isStatic(f.getModifiers())) continue;
            Class<?> t = f.getType();
            if (!(t.isPrimitive() || t == String.class || t.isEnum() || t == float[].class || t == double[].class || t == int[].class || Number.class.isAssignableFrom(t) || t == Boolean.class)) continue;
            try
            {
                f.setAccessible(true);
                Object v = f.get(schedule);
                if (v instanceof float[]) v = java.util.Arrays.toString((float[]) v);
                else if (v instanceof double[]) v = java.util.Arrays.toString((double[]) v);
                else if (v instanceof int[]) v = java.util.Arrays.toString((int[]) v);
                else if (v != null && !(v instanceof Number) && !(v instanceof Boolean)) v = String.valueOf(v);
                out.put(f.getName(), v);
            }
            catch (ReflectiveOperationException | RuntimeException e) { /* skip */ }
        }
        return out;
    }

    /** a minimal JSON writer (no dependencies) */
    static final class Json
    {
        final StringBuilder sb = new StringBuilder();
        boolean first = true;

        Json open(char c) { sep(); sb.append(c); first = true; return this; }
        Json close(char c) { sb.append(c); first = false; return this; }
        Json key(String k) { sep(); str(k); sb.append(':'); first = true; return this; }
        private void sep() { if (!first) sb.append(','); first = false; }

        @SuppressWarnings("unchecked")
        Json value(Object v)
        {
            if (v instanceof Map)
            {
                open('{');
                for (Map.Entry<String, Object> e : ((Map<String, Object>) v).entrySet()) key(e.getKey()).value(e.getValue());
                return close('}');
            }
            if (v instanceof List)
            {
                open('[');
                for (Object o : (List<Object>) v) value(o);
                return close(']');
            }
            if (v instanceof Object[])
            {
                open('[');
                for (Object o : (Object[]) v) value(o);
                return close(']');
            }
            sep();
            if (v == null) sb.append("null");
            else if (v instanceof long[]) { long[] a = (long[]) v; sb.append('['); for (int i = 0 ; i < a.length ; ++i) { if (i > 0) sb.append(','); sb.append(a[i]); } sb.append(']'); }
            else if (v instanceof Float || v instanceof Double) { double d = ((Number) v).doubleValue(); if (Double.isFinite(d)) sb.append(d); else str(String.valueOf(d)); }
            else if (v instanceof Number || v instanceof Boolean) sb.append(v);
            else str(String.valueOf(v));
            return this;
        }

        void str(String s)
        {
            sb.append('"');
            for (int i = 0 ; i < s.length() ; ++i)
            {
                char c = s.charAt(i);
                switch (c)
                {
                    case '"': sb.append("\\\""); break;
                    case '\\': sb.append("\\\\"); break;
                    case '\n': sb.append("\\n"); break;
                    case '\r': sb.append("\\r"); break;
                    case '\t': sb.append("\\t"); break;
                    default: if (c < 0x20) sb.append(String.format("\\u%04x", (int) c)); else sb.append(c);
                }
            }
            sb.append('"');
        }

        @Override public String toString() { return sb.toString(); }
    }
}
