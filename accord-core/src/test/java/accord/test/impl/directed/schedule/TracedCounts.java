package accord.test.impl.directed.schedule;

import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import javax.annotation.Nullable;

/**
 * The director's counts ({@link ScheduleDirector#counts}): a {@link TreeMap} (so iteration and stats are as before)
 * that also tells an optional listener of every {@link #merge}, i.e. of every category the director counts as it
 * decides. This is the explainer's single hook for reasons ({@link Tracer}); with no listener it is a plain TreeMap.
 */
public final class TracedCounts extends TreeMap<String, Integer>
{
    /** if non-null, told of every merged key and value (must not affect the run) */
    @Nullable BiConsumer<String, Integer> listener;
    /** if non-null, told of each round event as it opens (see {@link Tracer#opened}) */
    @Nullable Tracer tracer;

    @Override
    public Integer merge(String key, Integer value, BiFunction<? super Integer, ? super Integer, ? extends Integer> remapping)
    {
        if (listener != null)
            listener.accept(key, value);
        return super.merge(key, value, remapping);
    }
}
