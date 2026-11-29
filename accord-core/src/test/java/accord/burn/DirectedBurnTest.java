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

package accord.burn;

import org.junit.jupiter.api.Test;

import accord.test.impl.directed.DirectedBurn;

/**
 * Runs the directed burn test (see {@link DirectedBurn}).
 *
 * This lives alongside {@link BurnTest} (rather than with the rest of the directed burn test) so that, like
 * {@link BurnTest}, it is ordinarily initialised before other tests in the same JVM have used
 * {@link accord.api.ProtocolModifiers}, which {@link BurnTestBase} configures on initialisation.
 */
public class DirectedBurnTest extends BurnTestBase
{
    @Test
    public void testOne()
    {
        DirectedBurn.run(System.nanoTime());
    }

    @Test
    public void testTimelinesClassified()
    {
        DirectedBurn.assertTimelinesClassified(System.nanoTime());
    }

    @Test
    public void testScheduleMutationsReproducible()
    {
        DirectedBurn.assertScheduleMutationsReproducible(System.nanoTime());
    }

    @Test
    public void testPerturbedSchedulesRun()
    {
        DirectedBurn.assertPerturbedSchedulesRun(System.nanoTime(), 40);
    }

    @Test
    public void testFetchGateTailDoesNotStarve()
    {
        DirectedBurn.assertFetchGateTailDoesNotStarve();
    }

    @Test
    public void testReproducible()
    {
        DirectedBurn.assertReproducible(System.nanoTime());
    }

    @Test
    public void testIsolatedFromEarlierRuns()
    {
        DirectedBurn.assertIsolated(System.nanoTime());
    }

    @Test
    public void testRoundKeysStable()
    {
        DirectedBurn.assertRoundKeysStable(System.nanoTime());
    }

    @Test
    public void testAnchorMutationsRun()
    {
        DirectedBurn.assertAnchorMutationsRun(System.nanoTime());
    }

    @Test
    public void testLevelsMaterialised()
    {
        DirectedBurn.assertLevelsMaterialised(System.nanoTime());
    }

    @Test
    public void testReproducersComplete()
    {
        DirectedBurn.assertReproducersComplete(System.nanoTime());
    }
}
