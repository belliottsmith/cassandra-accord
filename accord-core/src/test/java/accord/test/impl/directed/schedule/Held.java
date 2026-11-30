/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package accord.test.impl.directed.schedule;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import javax.annotation.Nullable;

import accord.test.impl.directed.DirectedNetwork.InFlight;

/**
 * The levels engine's held (pending) messages: each with the event index it was held at (its age), in the order held,
 * and indexed by round (R-tail.md section 4), so that the liveness rules' searches (the waiter's short latest rounds,
 * an anchor's transaction, rule E's X-PreAccepts) visit the rounds holding messages rather than every held message.
 * Each message keeps the number it was first held with, so that a search over the index breaks exact ties of age and
 * key as a scan in the order held would (the first held wins).
 */
final class Held
{
    private final Rounds parts;
    private final LinkedHashMap<InFlight, Long> all = new LinkedHashMap<>();
    private final Map<InFlight, Long> number = new IdentityHashMap<>();
    /** per round (as {@link Rounds#round} gives it when indexed), its held messages in the order held */
    private final Map<Round, LinkedHashMap<InFlight, Long>> byRound = new IdentityHashMap<>();
    /** per wait key ({@link ScheduleDirector#waitKey}: the request's sender and id, a reply's too), its held messages */
    private final Map<Long, java.util.List<InFlight>> byWaitKey = new java.util.HashMap<>();
    private long held;
    private int remapEpoch;

    Held(Rounds parts)
    {
        this.parts = parts;
        this.remapEpoch = parts.remapEpoch();
    }

    boolean isEmpty() { return all.isEmpty(); }
    int size() { return all.size(); }
    boolean containsKey(InFlight m) { return all.containsKey(m); }
    @Nullable Long get(InFlight m) { return all.get(m); }
    /** the held messages and their ages, in the order held (not to be modified through) */
    Set<Map.Entry<InFlight, Long>> entrySet() { return Collections.unmodifiableMap(all).entrySet(); }
    /** the held messages, in the order held (not to be modified through) */
    Set<InFlight> keySet() { return Collections.unmodifiableSet(all.keySet()); }

    /** @return the order number the message was first held with (as a map's insertion order: a re-put keeps it) */
    long number(InFlight m) { return number.get(m); }

    void put(InFlight m, long age)
    {
        refresh();
        Long was = all.put(m, age);
        if (was == null)
        {
            number.put(m, held++);
            byWaitKey.computeIfAbsent(ScheduleDirector.waitKey(m), ignore -> new java.util.ArrayList<>(1)).add(m);
        }
        Round round = parts.round(m);
        if (round != null) byRound.computeIfAbsent(round, ignore -> new LinkedHashMap<>()).put(m, age);
    }

    @Nullable Long remove(InFlight m)
    {
        Long was = all.remove(m);
        if (was == null) return null;
        number.remove(m);
        unindexWaitKey(m);
        refresh();
        Round round = parts.round(m);
        if (round != null) unindex(round, m);
        return was;
    }

    /** keep only the messages in {@code inFlight} */
    void retainAll(Set<InFlight> inFlight)
    {
        refresh();
        for (Iterator<InFlight> it = all.keySet().iterator() ; it.hasNext() ; )
        {
            InFlight m = it.next();
            if (inFlight.contains(m)) continue;
            it.remove();
            number.remove(m);
            unindexWaitKey(m);
            Round round = parts.round(m);
            if (round != null) unindex(round, m);
        }
    }

    /** the rounds holding messages, each with its held messages and their ages in the order held (not to be modified through) */
    Map<Round, LinkedHashMap<InFlight, Long>> byRound()
    {
        refresh();
        return Collections.unmodifiableMap(byRound);
    }

    /** @return the held messages of the wait key (not to be modified), or null if none */
    @Nullable java.util.List<InFlight> byWaitKey(long waitKey)
    {
        return byWaitKey.get(waitKey);
    }

    private void unindexWaitKey(InFlight m)
    {
        long k = ScheduleDirector.waitKey(m);
        java.util.List<InFlight> of = byWaitKey.get(k);
        if (of == null) return;
        of.remove(m);
        if (of.isEmpty()) byWaitKey.remove(k);
    }

    private void unindex(Round round, InFlight m)
    {
        Map<InFlight, Long> of = byRound.get(round);
        if (of == null) return;
        of.remove(m);
        if (of.isEmpty()) byRound.remove(round);
    }

    /** (a request key remapped to another round: messages' rounds may have changed, so the index is rebuilt) */
    private void refresh()
    {
        if (remapEpoch == parts.remapEpoch()) return;
        remapEpoch = parts.remapEpoch();
        byRound.clear();
        for (Map.Entry<InFlight, Long> e : all.entrySet())
        {
            Round round = parts.round(e.getKey());
            if (round != null) byRound.computeIfAbsent(round, ignore -> new LinkedHashMap<>()).put(e.getKey(), e.getValue());
        }
    }
}
