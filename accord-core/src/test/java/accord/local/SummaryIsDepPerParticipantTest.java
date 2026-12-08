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

package accord.local;

import java.util.Map;
import java.util.TreeMap;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.RoutingKey;
import accord.impl.IntKey;
import accord.local.CommandSummaries.IsDep;
import accord.local.CommandSummaries.Relevance;
import accord.local.CommandSummaries.Summary;
import accord.local.CommandSummaries.SummaryLoader;
import accord.primitives.Deps;
import accord.primitives.PartialDeps;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.RoutingKeys;
import accord.primitives.SaveStatus;
import accord.primitives.Status.Durability;
import accord.primitives.Timestamp;
import accord.primitives.Txn.Kind;
import accord.primitives.Txn.Kind.Kinds;
import accord.primitives.TxnId;

import static accord.impl.IntKey.range;
import static accord.local.CommandSummaries.IsDep.IS_COORD_DEP;
import static accord.local.CommandSummaries.IsDep.IS_NOT_COORD_DEP;
import static accord.local.CommandSummaries.IsDep.IS_NOT_PROPOSED_OR_STABLE_DEP;
import static accord.local.CommandSummaries.IsDep.IS_PROPOSED_OR_STABLE_DEP;

/**
 * Recovery of T asks, for each participant of T, whether a later transaction witnesses T there. A later sync point
 * may witness T on some of T's keys but not others, as it may omit T where an earlier sync point decided it (see
 * {@link MaxDecidedRX}), so a command store must answer per participant: if it reported a rejection on every key,
 * a sync point that is the only decided witness of T on one key would be hidden, and recovery could not discount a
 * still later sync point that omitted T there.
 */
public class SummaryIsDepPerParticipantTest
{
    private static final Node.Id NODE = new Node.Id(1);
    private static final TxnId T = new TxnId(1, 20, Kind.Write, Domain.Key, NODE);
    private static final TxnId SYNC_POINT = new TxnId(1, 50, Kind.ExclusiveSyncPoint, Domain.Range, NODE);
    private static final RoutingKey WITNESSED = IntKey.routing(10), OMITTED = IntKey.routing(60);
    private static final Ranges RANGES = Ranges.of(range(0, 100));

    @Test
    public void stableSyncPointWitnessesOnlySomeKeys()
    {
        Map<RoutingKey, IsDep> deps = visit(SaveStatus.Stable, depsOn(WITNESSED));
        Assertions.assertThat(deps).containsEntry(WITNESSED, IS_PROPOSED_OR_STABLE_DEP)
                                   .containsEntry(OMITTED, IS_NOT_PROPOSED_OR_STABLE_DEP);
    }

    @Test
    public void coordinatorDepsWitnessOnlySomeKeys()
    {
        Map<RoutingKey, IsDep> deps = visit(SaveStatus.PreAcceptedWithDeps, depsOn(WITNESSED));
        Assertions.assertThat(deps).containsEntry(WITNESSED, IS_COORD_DEP)
                                   .containsEntry(OMITTED, IS_NOT_COORD_DEP);
    }

    @Test
    public void uniformVerdicts()
    {
        Assertions.assertThat(visit(SaveStatus.Stable, depsOn(WITNESSED, OMITTED))).containsEntry(WITNESSED, IS_PROPOSED_OR_STABLE_DEP)
                                                                                .containsEntry(OMITTED, IS_PROPOSED_OR_STABLE_DEP);
        Assertions.assertThat(visit(SaveStatus.Stable, depsOn())).containsEntry(WITNESSED, IS_NOT_PROPOSED_OR_STABLE_DEP)
                                                                 .containsEntry(OMITTED, IS_NOT_PROPOSED_OR_STABLE_DEP);
    }

    @Test
    public void slicePreservesVerdicts()
    {
        Summary summary = summary(SaveStatus.Stable, depsOn(WITNESSED));
        Assertions.assertThat(visit(summary.slice(Ranges.of(range(0, 50))))).containsOnlyKeys(WITNESSED).containsEntry(WITNESSED, IS_PROPOSED_OR_STABLE_DEP);
        Assertions.assertThat(visit(summary.slice(Ranges.of(range(50, 100))))).containsOnlyKeys(OMITTED).containsEntry(OMITTED, IS_NOT_PROPOSED_OR_STABLE_DEP);
    }

    private static PartialDeps depsOn(RoutingKey ... keys)
    {
        Deps deps;
        try (Deps.Builder builder = new Deps.Builder(true))
        {
            for (RoutingKey key : keys)
                builder.add(key, T);
            deps = builder.build();
        }
        return new PartialDeps(RANGES, deps.keyDeps, deps.rangeDeps);
    }

    private static Summary summary(SaveStatus saveStatus, PartialDeps partialDeps)
    {
        Kinds kinds = T.witnesses().or(T.witnessedBy());
        SummaryLoader loader = new SummaryLoader(RedundantBefore.EMPTY, null, T, RoutingKeys.of(WITNESSED, OMITTED), kinds, TxnId.NONE, T, FindKeys.SUPERSEDING);
        Summary summary = loader.get(Relevance.SUPERSEDING, SYNC_POINT, SYNC_POINT, saveStatus, Durability.NotDurable, RANGES, partialDeps);
        Assertions.assertThat(summary).isNotNull();
        return summary;
    }

    private static Map<RoutingKey, IsDep> visit(SaveStatus saveStatus, PartialDeps partialDeps)
    {
        return visit(summary(saveStatus, partialDeps));
    }

    private static Map<RoutingKey, IsDep> visit(Summary summary)
    {
        TreeMap<Timestamp, Summary> byTxnId = new TreeMap<>();
        byTxnId.put(summary, summary);
        CommandSummaries.ByTxnIdSnapshot snapshot = () -> byTxnId;
        Map<RoutingKey, IsDep> result = new TreeMap<>();
        snapshot.visit(null, T, T.witnessedBy(), (keyOrRange, txnId, executeAt, status, dep, durability) -> {
            Range range = (Range) keyOrRange;
            for (RoutingKey key : new RoutingKey[] { WITNESSED, OMITTED })
            {
                if (range.contains(key))
                    Assertions.assertThat(result.put(key, dep)).describedAs("%s visited twice", key).isNull();
            }
            return true;
        });
        return result;
    }
}
