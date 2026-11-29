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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.ProtocolModifiers.Faults;
import accord.local.Node;
import accord.primitives.Deps;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;

/**
 * Diagnostics for the discard pre-accept deps faults: records the dependencies discarded during a run, and reports
 * how many were harmful, i.e. were decided to execute before the transaction that discarded them.
 * Set {@code -Daccord.directed.debugDiscards=true} to print replica state for the first harmful discard of each run.
 */
class DiscardedDeps
{
    private static final Logger logger = LoggerFactory.getLogger(DiscardedDeps.class);
    private static final boolean DEBUG = Boolean.getBoolean("accord.directed.debugDiscards");

    final List<Map.Entry<TxnId, Deps>> discarded = new ArrayList<>();

    void start()
    {
        Faults.onDiscardedDeps = (txnId, deps) -> discarded.add(Map.entry(txnId, deps));
    }

    void stop()
    {
        Faults.onDiscardedDeps = null;
    }

    void report(Iterable<Node> nodes)
    {
        if (discarded.isEmpty())
            return;

        int harmful = 0;
        List<String> examples = new ArrayList<>();
        for (Map.Entry<TxnId, Deps> e : discarded)
        {
            TxnId txnId = e.getKey();
            Timestamp executeAt = LocalCommands.decidedExecuteAt(nodes, txnId);
            if (executeAt == null)
                continue;

            for (TxnId dep : e.getValue().txnIds())
            {
                Timestamp depExecuteAt = LocalCommands.decidedExecuteAt(nodes, dep);
                if (depExecuteAt == null || depExecuteAt.compareTo(executeAt) >= 0 || !txnId.witnesses(dep))
                    continue;

                if (harmful == 0 && DEBUG)
                    logger.info("Discarded {} from {}:\n{}:{}\n{}:{}", dep, txnId, txnId, LocalCommands.describeWithDeps(nodes, txnId), dep, LocalCommands.describeWithDeps(nodes, dep));
                ++harmful;
                if (examples.size() < 3)
                    examples.add(txnId + "@" + executeAt + " discarded " + dep + "@" + depExecuteAt);
            }
        }
        logger.info("Discarded deps: {} activations, {} discarded dependencies decided to execute earlier {}", discarded.size(), harmful, examples);
    }
}
