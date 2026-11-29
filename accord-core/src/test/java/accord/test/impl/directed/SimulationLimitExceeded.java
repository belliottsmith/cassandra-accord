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
 * Thrown when a run exceeds one of its limits (decisions, clock advances, idle clock advances or CPU time).
 * This is not a detection, though it may indicate a liveness (or harness) issue, so search tools skip such runs
 * and report them separately.
 */
public class SimulationLimitExceeded extends RuntimeException
{
    public SimulationLimitExceeded(String message)
    {
        super(message);
    }
}
