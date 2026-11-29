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

import java.util.regex.Pattern;
import javax.annotation.Nullable;

import accord.local.Node;
import accord.primitives.TxnId;

/**
 * Something a {@link DirectedSimulation.Director} may choose to make happen in a {@link DirectedSimulation}.
 * Each choice offers one or more {@link Verb}s; e.g. an in-flight message may be delivered, dropped or failed.
 *
 * Choices are identified within a run by {@link #seq}, which is assigned in creation order and is therefore
 * deterministic for a given sequence of decisions.
 */
public abstract class Choice
{
    public enum Kind
    {
        /** a message (request or reply) that is in flight between two nodes, or from a client */
        MESSAGE,
        /** a coordinator awaiting a reply to a specific request; may be timed out or marked slow */
        AWAITING_REPLY,
        /** a timeout registered with a node's {@link accord.api.Timeouts} */
        LOCAL_TIMEOUT,
        /** a progress log entry with a scheduled timer */
        PROGRESS_LOG,
        /** a flow the director starts itself (see {@link DirectedSimulation.StartChoice}) */
        START
    }

    public enum Verb
    {
        DELIVER, DROP, FAIL, TIMEOUT, SLOW, FIRE, RUN
    }

    public final long seq;

    protected Choice(long seq)
    {
        this.seq = seq;
    }

    public abstract Kind kind();
    public abstract Verb[] verbs();

    /** the node at which the choice takes effect */
    public abstract Node.Id node();

    /** the transaction the choice primarily relates to, if known */
    public abstract @Nullable TxnId txnId();

    abstract void apply(Verb verb);

    public boolean permits(Verb verb)
    {
        for (Verb v : verbs())
        {
            if (v == verb)
                return true;
        }
        return false;
    }

    public abstract String describe();

    /** the identity hash codes of objects without their own toString, which differ between runs */
    private static final Pattern IDENTITY_HASH = Pattern.compile("(?<=[A-Za-z0-9_$])@[0-9a-f]{4,8}\\b");

    /**
     * @return {@link #describe()}, omitting any identity hash codes so that descriptions of decisions are reproducible
     */
    @Override
    public String toString()
    {
        return IDENTITY_HASH.matcher(describe()).replaceAll("");
    }
}
