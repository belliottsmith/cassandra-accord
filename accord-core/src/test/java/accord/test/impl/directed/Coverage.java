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

import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;

import accord.api.BranchEventListener;
import accord.api.CoordinatorEventListener;
import accord.coordinate.ExecutePath;
import accord.impl.list.ListAgent;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.TxnId;

/**
 * Totals of the protocol branches (see {@link BranchEventListener}) and coordinator execution paths taken across all
 * (single threaded) simulation runs in this JVM, for coverage reporting; also forwards branch events to the
 * {@link RunFeatures#current current run}. Receives the events of every {@link ListAgent} once {@link #install}ed.
 */
public final class Coverage implements BranchEventListener, CoordinatorEventListener
{
    private static final Coverage INSTANCE = new Coverage();

    /** the number of times each branch has been taken */
    static final long[] BRANCHES = new long[Branch.values().length];
    /** the number of coordinator events by (event, ExecutePath, FastPath, cardinality) */
    static final Map<String, Integer> PATHS = new TreeMap<>();

    private Coverage() {}

    public static void install()
    {
        ListAgent.testBranchEvents = INSTANCE;
        ListAgent.testCoordinatorEvents = INSTANCE;
    }

    @Override
    public void on(Branch branch, @Nullable TxnId txnId)
    {
        ++BRANCHES[branch.ordinal()];
        RunFeatures run = RunFeatures.current;
        if (run != null)
            run.on(branch, txnId);
    }

    @Override
    public void onAccepted(TxnId txnId, Ballot ballot, @Nullable ExecutePath path)
    {
        countPath("accepted", path, txnId);
    }

    @Override
    public void onExecuting(TxnId txnId, @Nullable Ballot ballot, Deps deps, @Nullable ExecutePath path)
    {
        countPath("executing", path, txnId);
    }

    private static void countPath(String event, @Nullable ExecutePath path, TxnId txnId)
    {
        PATHS.merge(event + ':' + path + ':' + txnId.fastPath() + ':' + txnId.cardinality(), 1, Integer::sum);
    }

    /**
     * @return a description of the branches taken (with counts), and never taken
     */
    static String describeBranches()
    {
        StringBuilder covered = new StringBuilder("Branch coverage:"), uncovered = new StringBuilder("Branches never taken:");
        for (Branch branch : Branch.values())
        {
            long count = BRANCHES[branch.ordinal()];
            if (count == 0) uncovered.append(' ').append(branch);
            else covered.append(' ').append(branch).append('=').append(count);
        }
        return covered + "\n" + uncovered;
    }
}
