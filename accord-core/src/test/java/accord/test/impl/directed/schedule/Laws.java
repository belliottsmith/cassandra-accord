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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import accord.utils.RandomSource;

/**
 * Per-parameter laws (Track A R51; the user's decisions of 2026-12-02: meta-randomise the crash laws, the recovery and
 * crash structure and the other parameters by a law per parameter with a sensible mean and tapering tails, drawn in
 * every run, rather than choosing one value): each run draws, in the laws' order and before anything else it draws
 * (after {@link Meta}'s selection, if any), one value per named {@link Schedule.Options} field:
 * <ul>
 *   <li>a float field from its law: {@code lo/mode/hi} triangular (mean (lo + mode + hi) / 3, density tapering
 *   linearly to zero at both ends), {@code lo/hi} flat, or {@code v} fixed;</li>
 *   <li>a boolean field (a structural option) true with its share {@code p} (a per-run coin).</li>
 * </ul>
 * One keyed uniform per law. The drawn values go into the schedule's text (its {@code laws} line), so that texts
 * replay without the laws and the schedule's mutations use them ({@link Schedule#options}). With no laws (the default)
 * nothing is drawn and schedules are unchanged. Text (option {@code laws}): {@code name:spec[+name:spec...]}, e.g.
 * {@code coordinatorCrashChance:0.2/0.55/0.9+recCrashSuccessorOnly:0.5}.
 */
public final class Laws
{
    static final class Law
    {
        final String name;
        final Field field;
        final float[] spec;

        Law(String name, Field field, float[] spec)
        {
            this.name = name;
            this.field = field;
            this.spec = spec;
        }

        /** @return the value at the uniform {@code u}, as its text */
        String draw(float u, Schedule.Options o) throws IllegalAccessException
        {
            if (field.getType() == boolean.class)
            {
                boolean value = u < spec[0];
                field.setBoolean(o, value);
                return Boolean.toString(value);
            }
            float value;
            switch (spec.length)
            {
                default: throw new AssertionError();
                case 1: value = spec[0]; break;
                case 2: value = spec[0] + u * (spec[1] - spec[0]); break;
                case 3: value = Schedule.triangular(u, spec[0], spec[2], spec[1]); break;
            }
            field.setFloat(o, value);
            return Float.toString(value);
        }

        @Override
        public String toString()
        {
            StringBuilder sb = new StringBuilder(name).append(':');
            for (int i = 0 ; i < spec.length ; ++i)
                sb.append(i == 0 ? "" : "/").append(spec[i]);
            return sb.toString();
        }
    }

    final List<Law> laws;

    private Laws(List<Law> laws)
    {
        this.laws = Collections.unmodifiableList(laws);
    }

    /** @return whether a law draws the field {@code name} */
    public boolean has(String name)
    {
        for (Law law : laws)
            if (law.name.equals(name)) return true;
        return false;
    }

    public static Laws parse(String text)
    {
        List<Law> laws = new ArrayList<>();
        for (String part : text.split("\\+"))
        {
            if (part.isEmpty()) continue;
            int colon = part.indexOf(':');
            if (colon < 0) throw new IllegalArgumentException("expected <field>:<law> in laws: " + part);
            String name = part.substring(0, colon);
            Field field;
            try { field = Schedule.Options.class.getField(name); }
            catch (NoSuchFieldException e) { throw new IllegalArgumentException("laws: no such schedule parameter: " + name, e); }
            String[] split = part.substring(colon + 1).split("/");
            float[] spec = new float[split.length];
            for (int i = 0 ; i < split.length ; ++i) spec[i] = Float.parseFloat(split[i]);
            if (field.getType() == boolean.class)
            {
                if (spec.length != 1 || spec[0] < 0 || spec[0] > 1) throw new IllegalArgumentException("laws: a boolean's law is its share in [0, 1]: " + part);
            }
            else if (field.getType() == float.class)
            {
                if (spec.length > 3 || (spec.length == 2 && spec[1] < spec[0]) || (spec.length == 3 && (spec[1] < spec[0] || spec[2] < spec[1])))
                    throw new IllegalArgumentException("laws: expected v, lo/hi or lo/mode/hi in order: " + part);
            }
            else throw new IllegalArgumentException("laws: only float and boolean parameters have laws: " + part);
            for (Law law : laws)
                if (law.name.equals(name)) throw new IllegalArgumentException("laws: " + name + " twice");
            laws.add(new Law(name, field, spec));
        }
        return new Laws(laws);
    }

    /**
     * Draw the run's values into {@code o} (one uniform per law, in order)
     * @return the drawn values as schedule parameters ({@code name=value,...}; see {@link Schedule.Options#set})
     */
    String draw(RandomSource random, Schedule.Options o)
    {
        StringBuilder sb = new StringBuilder();
        try
        {
            for (Law law : laws)
            {
                String value = law.draw(random.nextFloat(), o);
                sb.append(sb.length() == 0 ? "" : ",").append(law.name).append('=').append(value);
            }
        }
        catch (IllegalAccessException e)
        {
            throw new IllegalStateException(e);
        }
        return sb.toString();
    }

    public String toText()
    {
        StringBuilder sb = new StringBuilder();
        for (Law law : laws)
            sb.append(sb.length() == 0 ? "" : "+").append(law);
        return sb.toString();
    }

    @Override
    public String toString()
    {
        return toText();
    }
}
