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

package accord.impl.basic;

import javax.annotation.Nullable;

import accord.api.ProgressLog;
import accord.impl.progresslog.DefaultProgressLog;
import accord.impl.progresslog.TxnState;
import accord.impl.progresslog.TxnStateKind;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.SafeCommandStore;

public class TestProgressLogs implements ProgressLog.Factory
{
    static class TestProgressLog extends DefaultProgressLog
    {
        private static final RecurringPendingRunnable RECURRING = new RecurringPendingRunnable(-1, null, null, null, null, true){};
        final boolean frozenTimers;

        protected TestProgressLog(Node node, CommandStore commandStore, boolean frozenTimers)
        {
            super(node, commandStore);
            this.frozenTimers = frozenTimers;
        }

        @Override
        protected long nowMicros()
        {
            return frozenTimers ? FROZEN_NOW_MICROS : super.nowMicros();
        }

        @Override
        public void accept(@Nullable SafeCommandStore safeStore)
        {
            Pending prev = Pending.Global.activeOrigin();
            // progress log work is not recurring, even if a recurring timer runs it; a non-recurring root may be kept
            if (!(prev instanceof Pending.Root))
                Pending.Global.setNoActiveOrigin();
            try
            {
                super.accept(safeStore);
            }
            finally
            {
                Pending.Global.unsafeSetActiveOrigin(prev);
            }
        }

        @Override
        protected void run(TxnStateKind runKind, TxnState run, SafeCommandStore safeStore, SafeCommand safeCommand)
        {
            if (run.txnId.isSystemTxn())
            {
                Pending prev = Pending.Global.activeOrigin();
                Pending.Global.unsafeSetActiveOrigin(RECURRING);
                try
                {
                    super.run(runKind, run, safeStore, safeCommand);
                }
                finally
                {
                    Pending.Global.unsafeSetActiveOrigin(prev);
                }
            }
            else
            {
                super.run(runKind, run, safeStore, safeCommand);
            }
        }
    }

    /**
     * The timer clock used by progress logs with frozen timers: entries never expire by themselves, and are run only
     * by explicit decision (via {@link DefaultProgressLog#unsafeRunNow}), e.g. in a directed simulation.
     * We use a large power of two so that it aligns with the epoch of any timer bucket.
     */
    public static final long FROZEN_NOW_MICROS = 1L << 40;

    final Node node;
    final boolean frozenTimers;

    public TestProgressLogs(Node node)
    {
        this(node, false);
    }

    /**
     * @param frozenTimers if true, timers never expire by themselves (see {@link #FROZEN_NOW_MICROS})
     */
    public TestProgressLogs(Node node, boolean frozenTimers)
    {
        this.node = node;
        this.frozenTimers = frozenTimers;
    }

    @Override
    public DefaultProgressLog create(CommandStore commandStore)
    {
        return new TestProgressLog(node, commandStore, frozenTimers);
    }
}
