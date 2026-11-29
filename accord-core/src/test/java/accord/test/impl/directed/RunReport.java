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

import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.local.Node;
import accord.test.impl.directed.DirectedSimulation.Decision;

/**
 * The summary of a run of a {@link Scenario} (see {@link Scenario#report}), for search and for checking that changes
 * to the harness preserve behaviour (see {@link Fingerprint}): the run's outcome ({@link RunOutcome}), and hashes
 * and counts of its decisions.
 */
class RunReport
{
    private static final Logger logger = LoggerFactory.getLogger(RunReport.class);

    /** the features of the run (see {@link RunOutcome#features}) */
    Map<String, Long> features = Map.of();
    /** the abstract outcome of the run (see {@link RunOutcome#signature}), if it could be computed */
    @Nullable String signature;
    /** a hash of the descriptions of every decision of the run (reproducible across JVMs) */
    int decisionHash;
    /** as {@link #decisionHash}, but of only the actions of each decision (see {@link Decision#action}), or only their reasons */
    int actionHash, reasonHash;
    /** the number of decisions of the run by category (see {@link Decision#category}) */
    Map<String, Integer> reasons = Map.of();

    /**
     * Summarise the outcome of the run (see {@link RunOutcome}), logging rather than throwing any failure to do so
     * @param branches the decision at which each branch was first taken (see {@link RunFeatures#firstAt})
     * @param events the decision at which each other event first occurred (see {@link Scenario#events})
     */
    void summarise(List<Plan> plans, ProtocolModel model, ChosenValues chosen, Iterable<Node> nodes, Map<String, Long> branches, Map<String, Long> events, long calls)
    {
        try
        {
            RunOutcome outcome = new RunOutcome(plans, model, chosen, nodes);
            signature = outcome.signature();
            features = outcome.features(branches, events, calls);
        }
        catch (Throwable t)
        {
            logger.warn("Failed to summarise outcome", t);
        }
    }

    /**
     * Hash and count the decisions of the run
     */
    void hash(List<Decision> decisions)
    {
        int hash = 0, actionHash = 0, reasonHash = 0;
        Map<String, Integer> reasons = new TreeMap<>();
        for (Decision decision : decisions)
        {
            hash = 31 * hash + decision.toString().hashCode();
            actionHash = 31 * actionHash + decision.action().hashCode();
            reasonHash = 31 * reasonHash + decision.reason.hashCode();
            reasons.merge(decision.category, 1, Integer::sum);
        }
        this.decisionHash = hash;
        this.actionHash = actionHash;
        this.reasonHash = reasonHash;
        this.reasons = reasons;
    }

    /**
     * Write every decision to the file named by {@code -Daccord.directed.decisions}, if set
     */
    static void maybeDumpDecisions(List<Decision> decisions)
    {
        String dumpTo = System.getProperty("accord.directed.decisions");
        if (dumpTo == null)
            return;

        try (PrintWriter out = new PrintWriter(dumpTo))
        {
            for (int i = 0 ; i < decisions.size() ; ++i)
                out.println(i + 1 + ": " + decisions.get(i));
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
