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

import accord.utils.Invariants;

public interface Pending
{
    Pending origin();

    /**
     * A root origin that is not recurring, which work that would otherwise have no origin ({@link Global#NONE}) may
     * keep (see {@link accord.impl.basic.TestProgressLogs}), so that observers may attribute work to the event that began
     * it (e.g. a directed simulation's decision); equivalent to {@link Global#NONE} for the simulation itself
     */
    interface Root extends Pending {}

    // a slightly hacky but easy way to track transitive recurring tasks
    class Global
    {
        public static final Pending NONE = () -> null;
        private static final ThreadLocal<Pending> activeOrigin = new ThreadLocal<>();

        public static void setActiveOrigin(Pending newActive)
        {
            Invariants.require(activeOrigin.get() == null);
            activeOrigin.set(newActive.origin());
            Invariants.require(activeOrigin.get() != null);
        }

        public static void unsafeSetActiveOrigin(Pending newActiveOrigin)
        {
            activeOrigin.set(newActiveOrigin);
        }

        public static void clearActiveOrigin()
        {
            activeOrigin.set(null);
        }

        public static void setNoActiveOrigin()
        {
            activeOrigin.set(NONE);
        }

        public static Pending activeOrigin()
        {
            return Invariants.nonNull(activeOrigin.get());
        }

        /**
         * @return the active origin, or null if none is set (e.g. for observers that may be called outside any task)
         */
        public static @Nullable Pending activeOriginOrNull()
        {
            return activeOrigin.get();
        }
    }
}
