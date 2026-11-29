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
 * A validation of the cluster's state, registered with a {@link DirectedSimulation} (see
 * {@link DirectedSimulation#addOracle}). An oracle may also observe messages by registering with the
 * {@link DirectedNetwork} as a {@link DirectedNetwork.Listener}.
 */
public interface Oracle
{
    /**
     * Validate the cluster's state, throwing an {@link AssertionError} if it is invalid. Invoked periodically (with no
     * local work pending), and at the end of each run.
     */
    void check();

    /**
     * Invoked before each decision, once local work has drained (e.g. to observe local state that is not visible
     * to the network)
     */
    default void beforeDecision() {}
}
