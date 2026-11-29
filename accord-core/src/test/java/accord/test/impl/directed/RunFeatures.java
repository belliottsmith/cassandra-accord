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
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import accord.api.BranchEventListener;
import accord.api.BranchEventListener.Branch;
import accord.primitives.TxnId;

/**
 * Collects the protocol branches (see {@link BranchEventListener}) taken during a (single threaded) simulation run,
 * attributed to a label for the transaction they concern (e.g. "T0"), together with the decision at which each was
 * first taken. Branch events reach the current run via {@link Coverage}.
 */
public class RunFeatures implements BranchEventListener
{
    /** the run currently collecting, if any */
    static @Nullable RunFeatures current;

    final LongSupplier decision;
    /** notified of every branch taken during the run (e.g. so that a director may track active recoveries) */
    final BiConsumer<Branch, TxnId> listener;
    final Map<TxnId, String> labels = new HashMap<>();
    /** feature -> the decision at which it was first observed */
    final Map<String, Long> firstAt = new LinkedHashMap<>();
    /**
     * fault -> the decision at which it was first activated (kept apart from the features, which guide search: for
     * diagnosis, see {@link Contrast})
     */
    final Map<String, Long> activatedAt = new LinkedHashMap<>();
    private java.util.function.Consumer<accord.api.ProtocolModifiers.Faults.Fault> onActivated;
    /** if set, run at the run's first activation of any fault (e.g. to describe the state then: {@link ActivationState}) */
    @javax.annotation.Nullable Runnable onFirstActivation;

    /**
     * @param decision the number of decisions made so far
     */
    public RunFeatures(LongSupplier decision, BiConsumer<Branch, TxnId> listener)
    {
        this.decision = decision;
        this.listener = listener;
    }

    /**
     * Start collecting the branches taken by the simulation (until {@link #stop})
     */
    public void start()
    {
        Coverage.install();
        current = this;
        onActivated = fault -> {
            boolean first = activatedAt.isEmpty();
            activatedAt.putIfAbsent(fault.name(), decision.getAsLong());
            if (first && onFirstActivation != null)
                onFirstActivation.run();
        };
        accord.api.ProtocolModifiers.Faults.onActivated = onActivated;
    }

    public void stop()
    {
        if (current == this)
            current = null;
        if (accord.api.ProtocolModifiers.Faults.onActivated == onActivated)
            accord.api.ProtocolModifiers.Faults.onActivated = null;
    }

    public void label(TxnId txnId, String label)
    {
        labels.put(txnId, label);
    }

    /** a proof case reached ({@link RecoveryConformance}, if case features are enabled), as feature {@code CASE:<name>} */
    public void onCase(String name)
    {
        firstAt.putIfAbsent("CASE:" + name, decision.getAsLong());
    }

    /** if set, also notified of every branch taken (e.g. {@link Cells}) */
    @Nullable BiConsumer<Branch, TxnId> alsoOnBranch;

    @Override
    public void on(Branch branch, @Nullable TxnId txnId)
    {
        listener.accept(branch, txnId);
        if (alsoOnBranch != null) alsoOnBranch.accept(branch, txnId);
        String label = txnId == null ? null : labels.get(txnId);
        firstAt.putIfAbsent((label == null ? "T?" : label) + ':' + branch, decision.getAsLong());
    }
}
