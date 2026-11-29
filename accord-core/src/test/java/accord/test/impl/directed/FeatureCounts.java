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

package accord.test.impl.directed;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.agrona.collections.Long2LongHashMap;

/**
 * Counts the runs exhibiting each feature, for measuring the novelty of exploration (and guiding search).
 *
 * A run's features ({@link RunOutcome#features}) are hashed, together with every conjunction of two non-temporal
 * features (so that e.g. "T1 may have taken the fast path" and "T0 executes after T1's TxnId" occurring together is
 * itself a feature). Temporal features (prefixed {@code '<'}) already relate two events, so are not combined.
 *
 * Features may be <em>unrewarded</em> (see {@link #unrewarded}): counted like any other (so coverage reports are
 * unchanged), but never making a run novel, nor making a corpus entry rare, so that search is not guided by them.
 * This is for features that would leak knowledge of a held-out fault into the search, such as branch events placed
 * at its site (see {@link #UNSEEN_SITES}).
 */
class FeatureCounts
{
    /**
     * Branch events placed at the sites of the {@code UNSEEN} faults (see {@link FaultBench.Group#UNSEEN}), so that
     * rewarding them would guide search towards those faults' preconditions using knowledge of where they are
     */
    static final List<String> UNSEEN_SITES = List.of("REACCEPT_LATER_EXECUTE_AT", "RECOVER_REPLY_WAIT_UNSTABLE_DEP",
                                                     "RECOVER_AWAIT_REPLY_WITNESSED", "RECOVER_AWAIT_REPLY_UNSTABLE_DEP",
                                                     "RECOVER_AWAIT_REPLY_REJECT", "RECOVER_RELIES_ON_COORD_VOTE");

    /** as {@link #UNSEEN_SITES}, for the second held-out set ({@link FaultBench.Group#HELDOUT2}) */
    static final List<String> HELDOUT2_SITES = List.of("RECOVER_REPLY_WAIT_ACCEPTED", "RECOVER_REPLY_REJECT_LATER_NOT_WITNESSING",
                                                       "RECOVER_REPLY_REJECT_EARLIER_NOT_WITNESSING", "RECOVER_REPLY_COORD_REJECTS",
                                                       "RECOVER_REJECT_INFERRED", "RECOVER_RELIES_ON_COORD_VOTE",
                                                       "RECOVER_AWAIT_COORD_REJECTS", "RECOVER_FOUND_ACCEPTED_INVALIDATE",
                                                       "RECOVER_FOUND_ACCEPTED",
                                                       "RECOVER_AWAIT_REPLY_WITNESSED", "RECOVER_AWAIT_REPLY_REJECT",
                                                       "RECOVER_AWAITED_ACCEPT", "RECOVER_AWAITED_REJECT");

    /**
     * @param spec a comma separated list of tokens (e.g. branch names), or {@code @unseen-sites} for {@link #UNSEEN_SITES}
     *             (or {@code @heldout2-sites} for {@link #HELDOUT2_SITES})
     * @return the tokens (see {@link #unrewarded})
     */
    static Set<String> parseUnrewarded(String spec)
    {
        Set<String> tokens = new HashSet<>();
        for (String item : spec.split(","))
        {
            if (item.isBlank()) continue;
            if (item.equals("@unseen-sites")) tokens.addAll(UNSEEN_SITES);
            else if (item.equals("@heldout2-sites")) tokens.addAll(HELDOUT2_SITES);
            else tokens.add(item);
        }
        return tokens;
    }

    /** the hashed features of a run */
    static class Hashed
    {
        final long[] features;
        /** the decision at which each feature was first observed (for base features), or -1 (for conjunctions) */
        final long[] firstAt;
        /** whether each feature is rewarded (see {@link #unrewarded}), or null if all are */
        final @Nullable boolean[] rewarded;
        /** whether any of the (rewarded) features had not been seen in an earlier run */
        boolean novel;

        Hashed(long[] features, long[] firstAt, @Nullable boolean[] rewarded)
        {
            this.features = features;
            this.firstAt = firstAt;
            this.rewarded = rewarded;
        }

        boolean isRewarded(int i)
        {
            return rewarded == null || rewarded[i];
        }
    }

    /**
     * Tokens (e.g. branch names such as {@code RECOVER_AWAIT_REPLY_REJECT}) whose features are not rewarded: any base
     * or temporal feature whose name contains one as a whole word (delimited by characters other than letters, digits
     * and underscores), and any conjunction with such a feature. Empty (the default): every feature is rewarded.
     */
    private final Set<String> unrewarded;

    FeatureCounts()
    {
        this(Set.of());
    }

    FeatureCounts(Set<String> unrewarded)
    {
        this.unrewarded = unrewarded;
    }

    private boolean isRewarded(String feature)
    {
        for (String token : feature.split("[^A-Za-z0-9_]+"))
        {
            if (unrewarded.contains(token))
                return false;
        }
        return true;
    }

    /** the number of runs exhibiting each feature */
    private final Long2LongHashMap counts = new Long2LongHashMap(0);
    /** the names of base (non-conjunction) features, for reporting */
    private final Map<Long, String> names = new HashMap<>();

    /**
     * Count the features of a run
     * @param base each feature of the run, and the decision at which it was first observed
     * @return the hashed features, and whether any was novel
     */
    Hashed record(Map<String, Long> base)
    {
        Hashed features = hash(base);
        features.novel = count(features);
        return features;
    }

    private Hashed hash(Map<String, Long> base)
    {
        int n = base.size();
        long[] hashes = new long[n];
        long[] baseFirstAt = new long[n];
        boolean[] baseRewarded = unrewarded.isEmpty() ? null : new boolean[n];
        int i = 0;
        for (Map.Entry<String, Long> e : base.entrySet())
        {
            hashes[i] = hash(e.getKey());
            baseFirstAt[i] = e.getValue();
            if (baseRewarded != null) baseRewarded[i] = isRewarded(e.getKey());
            if (!counts.containsKey(hashes[i]))
                names.put(hashes[i], e.getKey());
            ++i;
        }

        int[] state = new int[n];
        int m = 0;
        i = 0;
        for (String name : base.keySet())
        {
            if (name.charAt(0) != '<') state[m++] = i;
            ++i;
        }
        long[] features = new long[n + m * (m - 1) / 2];
        long[] firstAt = new long[features.length];
        boolean[] rewarded = baseRewarded == null ? null : new boolean[features.length];
        System.arraycopy(hashes, 0, features, 0, n);
        System.arraycopy(baseFirstAt, 0, firstAt, 0, n);
        if (rewarded != null) System.arraycopy(baseRewarded, 0, rewarded, 0, n);
        int k = n;
        for (int a = 0 ; a < m ; ++a)
        {
            for (int b = a + 1 ; b < m ; ++b)
            {
                if (rewarded != null) rewarded[k] = baseRewarded[state[a]] && baseRewarded[state[b]];
                features[k] = combine(hashes[state[a]], hashes[state[b]]);
                firstAt[k++] = -1;
            }
        }
        return new Hashed(features, firstAt, rewarded);
    }

    /**
     * @return true if any of the rewarded features had not been seen before
     */
    private boolean count(Hashed run)
    {
        boolean novel = false;
        for (int i = 0 ; i < run.features.length ; ++i)
        {
            long feature = run.features[i];
            long count = counts.get(feature);
            if (count == 0 && run.isRewarded(i)) novel = true;
            counts.put(feature, count + 1);
        }
        return novel;
    }

    /**
     * @return the number of runs exhibiting the (hashed) feature
     */
    long count(long feature)
    {
        return counts.get(feature);
    }

    /**
     * @return the number of distinct base (i.e. non-conjunction) features seen
     */
    int baseFeatures()
    {
        return names.size();
    }

    /**
     * @return the number of distinct features seen, including conjunctions
     */
    int features()
    {
        return counts.size();
    }

    String describe()
    {
        return String.format("features %d base, %d total", baseFeatures(), features());
    }

    static long hash(String feature)
    {
        long h = 0xcbf29ce484222325L;
        for (int i = 0 ; i < feature.length() ; ++i)
        {
            h ^= feature.charAt(i);
            h *= 0x100000001b3L;
        }
        return h;
    }

    static long combine(long a, long b)
    {
        long lo = Math.min(a, b), hi = Math.max(a, b);
        long h = lo * 0x9E3779B97F4A7C15L + hi;
        h ^= h >>> 31;
        h *= 0xBF58476D1CE4E5B9L;
        return h ^ (h >>> 29);
    }
}
