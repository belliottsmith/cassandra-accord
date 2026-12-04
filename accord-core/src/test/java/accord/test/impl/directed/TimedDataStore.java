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

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import accord.api.AsyncExecutor;
import accord.impl.AbstractAsyncExecutor;
import accord.local.CommandStore;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static accord.utils.RandomSource.mixSeed;

/**
 * The timed data store (Track BC, proposal 20; scenario options {@code -data-latency} and {@code -data-latency-ms}; off
 * by default). Without it, every data-store operation of the list store (a {@code ListRead} read, a {@code ListWrite}
 * apply) is a task on its command store's FIFO queue, so it runs in the order it was submitted relative to the store's
 * other work, at the same simulated instant. With it, each operation is, with the genome's chance, instead run on the
 * node's scheduler after a delay of 1 to the genome's maximum milliseconds: it then completes at a later clock advance,
 * outside the store's queue, after any number of director decisions, and in any order relative to the store's other
 * tasks and other delayed operations, as a real store's read and write stages may. Its callback (a reply, a fast
 * apply, a command's Applied) runs there too. Both values are drawn per genome from laws ({@code v|lo/hi|lo/mode/hi},
 * as {@code -blind-writes}), from a stream of their own seeded by the genome's base seed; the per-operation draws
 * follow from it in execution order, so runs stay deterministic. Only the directed harness's own transactions use it
 * (Scenario's ListRead and ListUpdate); bootstrap fetches keep the store's queue.
 */
public final class TimedDataStore
{
    /** the default law of the maximum delay, in milliseconds, if {@code -data-latency-ms} is not given */
    static final float[] DEFAULT_MAX_MILLIS = { 100 };

    private TimedDataStore() {}

    /** @return {@code base} if the genome's options have no {@code -data-latency}; else the timed executor function */
    static Function<? super CommandStore, AsyncExecutor> wrap(Genome genome, Function<? super CommandStore, AsyncExecutor> base)
    {
        ScenarioOptions options = genome.options;
        if (options.dataLatency == null)
            return base;
        RandomSource random = new DefaultRandom(mixSeed(genome.baseSeed ^ 0xDA7A57E0L));
        float chance = Genome.fromLaw(options.dataLatency, random.nextFloat());
        int maxMillis = Math.max(1, Math.round(Genome.fromLaw(options.dataLatencyMillis == null ? DEFAULT_MAX_MILLIS : options.dataLatencyMillis, random.nextFloat())));
        if (chance <= 0)
            return base;
        Map<CommandStore, AsyncExecutor> delayed = new IdentityHashMap<>();
        return store -> random.decide(chance) ? delayed.computeIfAbsent(store, s -> new Delayed(s, random, maxMillis)) : base.apply(store);
    }

    /** runs each task on the store's node's scheduler after 1 to maxMillis milliseconds */
    static final class Delayed implements AbstractAsyncExecutor
    {
        final CommandStore store;
        final RandomSource random;
        final int maxMillis;

        Delayed(CommandStore store, RandomSource random, int maxMillis)
        {
            this.store = store;
            this.random = random;
            this.maxMillis = maxMillis;
        }

        @Override
        public void execute(Runnable run)
        {
            store.node().scheduler().once(run, 1 + random.nextInt(maxMillis), TimeUnit.MILLISECONDS);
        }
    }
}
