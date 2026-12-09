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

package accord.local.cfk;

import org.junit.jupiter.api.Test;

import accord.local.Node;
import accord.local.cfk.CommandsForKeyUnreadyTest.Harness;
import accord.primitives.Routable.Domain;
import accord.primitives.Txn;
import accord.primitives.TxnId;

import static accord.coordinate.ExecuteTxn.isNextCommittedStableSingleKey;
import static accord.local.cfk.CommandsForKeyUnreadyTest.deps;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ExecuteTxn.LocalExecute decides whether to execute the backlog behind a recovered transaction by the next committed
 * transaction on its key: it found its index among the committed transactions (by executeAt), but read the
 * transaction at that index of all of them (by TxnId)
 */
public class ExecuteBacklogNextTest
{
    static TxnId txnId(long hlc)
    {
        return new TxnId(1, hlc, 0, Txn.Kind.Write, Domain.Key, TxnId.Cardinality.SingleKey, new Node.Id(1));
    }

    @Test
    void nextCommittedIsFoundByExecuteAt()
    {
        TxnId recovered = txnId(20);
        TxnId preaccepted = txnId(25);
        TxnId next = txnId(30);
        Harness harness = new Harness(TxnId.NONE);
        CommandsForKey cfk = new CommandsForKey(CommandsForKeyUnreadyTest.KEY);
        cfk = harness.update(cfk, harness.stable(recovered, recovered, deps()));
        // byId: recovered, preaccepted, next; committedByExecuteAt: recovered, next
        cfk = harness.update(cfk, harness.preaccepted(preaccepted));
        cfk = harness.update(cfk, harness.stable(next, next, deps(recovered, preaccepted)));
        assertTrue(isNextCommittedStableSingleKey(cfk, recovered), "the next committed transaction is Stable");
        // nothing committed after the last
        assertFalse(isNextCommittedStableSingleKey(cfk, next));
    }
}
