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

/**
 * Counts of what the oracles examined during a run (or, accumulated, during many runs), for judging how much they
 * are exercised (see {@link FaultBench})
 */
class OracleStats
{
    /** the number of (txn, ballot, phase) found to have chosen a value, by kind (see {@link ChosenValues}) */
    long fastChosen, acceptChosen, invalidateChosen;
    /** the number of missing dependencies found to be implied transitively, or that could not be ruled out (see {@link ReplicaAgreement}) */
    long transitive, inconclusive;
    /**
     * (Track A R70) the number of data comparisons {@link ReplicaAgreement#checkData} deferred (a blind-appended value
     * at a replica not yet bootstrapped for its key: checked against the other replicas' applied writes, not as a
     * prefix), and of those, the ones without a bootstrap point (only checked for extra appends): a measure of the
     * weakening (a stuck bootstrap shows as deferrals in every check of a run)
     */
    long deferredData, deferredUnanchored;
    /** the number of rule checks {@link RecoveryConformance} made, and skipped as out of scope (if enabled) */
    long conformanceChecked, conformanceSkipped;
    /**
     * if diagnosed ({@link Scenario#DIAGNOSE_LATENT_DEPS}), at the end of the run the stable dependencies lacking a
     * transaction that may have been chosen to execute before but was never decided (see
     * {@link ReplicaAgreement#latentMissingDeps}), and the first found; not accumulated by {@link #add}
     */
    long latentDeps;
    String latentDepsExample;

    void add(OracleStats that)
    {
        fastChosen += that.fastChosen;
        acceptChosen += that.acceptChosen;
        invalidateChosen += that.invalidateChosen;
        transitive += that.transitive;
        inconclusive += that.inconclusive;
        deferredData += that.deferredData;
        deferredUnanchored += that.deferredUnanchored;
        conformanceChecked += that.conformanceChecked;
        conformanceSkipped += that.conformanceSkipped;
    }

    @Override
    public String toString()
    {
        return "transitive=" + transitive + " inconclusive=" + inconclusive
               + (deferredData == 0 ? "" : " deferredData=" + deferredData + (deferredUnanchored == 0 ? "" : "(unanchored=" + deferredUnanchored + ')'))
               + " chosen(fast=" + fastChosen + ",accept=" + acceptChosen + ",invalidate=" + invalidateChosen + ')'
               + (conformanceChecked + conformanceSkipped == 0 ? "" : " conformance(checked=" + conformanceChecked + ",skipped=" + conformanceSkipped + ')');
    }
}
