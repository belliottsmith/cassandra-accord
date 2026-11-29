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

import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import accord.api.Timeouts;
import accord.local.Node;
import accord.primitives.TxnId;

/**
 * A {@link Timeouts} implementation that never fires by itself; every registered timeout is instead offered
 * to the {@link DirectedSimulation.Director} as a {@link Choice.Kind#LOCAL_TIMEOUT} choice.
 */
public class DirectedTimeouts implements Timeouts
{
    public class LocalTimeout extends Choice implements RegisteredTimeout
    {
        final Timeout timeout;
        boolean yielded;

        LocalTimeout(long seq, Timeout timeout)
        {
            super(seq);
            this.timeout = timeout;
        }

        @Override public Kind kind() { return Kind.LOCAL_TIMEOUT; }
        @Override public Verb[] verbs() { return FIRE; }
        @Override public Node.Id node() { return node; }
        @Override public @Nullable TxnId txnId() { return null; }

        @Override
        void apply(Verb verb)
        {
            if (registry.remove(this))
                timeout.timeout();
        }

        @Override
        public void cancel()
        {
            registry.remove(this);
        }

        public Timeout timeout()
        {
            return timeout;
        }

        @Override
        public String describe()
        {
            return "Timeout{" + node + ':' + timeout.getClass().getSimpleName() + '}';
        }
    }

    private static final Choice.Verb[] FIRE = new Choice.Verb[] { Choice.Verb.FIRE };

    final Node.Id node;
    final DirectedSimulation.Registry<LocalTimeout> registry;

    public DirectedTimeouts(Node.Id node, DirectedSimulation.Registry<LocalTimeout> registry)
    {
        this.node = node;
        this.registry = registry;
    }

    @Override
    public RegisteredTimeout registerAt(Timeout timeout, long deadline, TimeUnit units)
    {
        LocalTimeout result = new LocalTimeout(registry.nextSeq(), timeout);
        registry.add(result);
        return result;
    }

    @Override
    public void maybeNotify()
    {
    }
}
