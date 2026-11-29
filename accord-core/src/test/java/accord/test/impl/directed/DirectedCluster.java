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

import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import accord.api.MessageSink;
import accord.api.Timeouts;
import accord.impl.basic.Cluster;
import accord.impl.basic.Packet;
import accord.impl.basic.PendingQueue;
import accord.local.Node;
import accord.local.Node.Id;
import accord.local.TimeService;
import accord.local.UniqueTimeService;
import accord.messages.Message;
import accord.topology.TopologyRandomizer;
import accord.test.impl.directed.DirectedSimulation.Director;
import accord.test.impl.directed.DirectedSimulation.Registry;

/**
 * Runs a {@link Cluster} as a {@link DirectedSimulation}: supplies each node with a {@link DirectedNetwork} message
 * sink, {@link DirectedTimeouts} and {@link DirectedUniqueTimes}, validates {@link ReplicaAgreement} periodically,
 * and runs startup with one director, then the client workload with whatever director {@code beforeWorkload} installs.
 */
public class DirectedCluster implements Cluster.Directed
{
    final Director startupDirector;
    final DirectedUniqueTimes.Policy uniqueTimes;
    final BooleanSupplier isWorkComplete;
    final int maxSteps;
    final Consumer<DirectedSimulation> beforeWorkload;
    final OracleStats stats;

    /** if set (before the nodes are created), the nodes' sorters consult the run's sources once installed (see {@link accord.test.impl.directed.schedule.Sources}) */
    public @javax.annotation.Nullable accord.test.impl.directed.schedule.Sources.Holder sorters;
    DirectedNetwork network;
    Registry<DirectedTimeouts.LocalTimeout> timeouts;
    DirectedSimulation simulation;
    boolean workloadStarted;

    /**
     * @param uniqueTimes the policy for issuing every node's TxnIds, executeAts and Ballots
     * @param isWorkComplete true once every client request has received a reply
     * @param beforeWorkload configures the simulation (e.g. sets its director) once startup is complete
     * @param stats to count what {@link ReplicaAgreement} examines
     */
    public DirectedCluster(Director startupDirector, DirectedUniqueTimes.Policy uniqueTimes, BooleanSupplier isWorkComplete, int maxSteps, Consumer<DirectedSimulation> beforeWorkload, OracleStats stats)
    {
        this.stats = stats;
        this.startupDirector = startupDirector;
        this.uniqueTimes = uniqueTimes;
        this.isWorkComplete = isWorkComplete;
        this.maxSteps = maxSteps;
        this.beforeWorkload = beforeWorkload;
    }

    @Override
    public void init(PendingQueue pending, Runnable checkFailures, Map<Id, Node> nodes, Consumer<Packet> clientReplies, Consumer<Message> onMessage)
    {
        Registry.Sequence sequence = new Registry.Sequence();
        network = new DirectedNetwork(sequence, nodes::get, clientReplies, onMessage);
        timeouts = new Registry<>(sequence);
        simulation = new DirectedSimulation(pending, checkFailures, nodes, network, timeouts, isWorkComplete, maxSteps);
        simulation.addOracle(new ReplicaAgreement(nodes.values(), stats));
    }

    @Override
    public MessageSink messageSink(Id node)
    {
        return network.create(node);
    }

    @Override
    public Timeouts timeouts(Id node)
    {
        return new DirectedTimeouts(node, timeouts);
    }

    @Override
    public accord.api.TopologySorter.Supplier sorter(Id node)
    {
        return sorters == null ? accord.impl.SizeOfIntersectionSorter.SUPPLIER : sorters.supplier(node);
    }

    @Override
    public UniqueTimeService uniqueTimes(Id node, TimeService time)
    {
        return new DirectedUniqueTimes(node, time::now, uniqueTimes);
    }

    @Override
    public void topologyChanges(TopologyRandomizer topologies)
    {
        simulation.topologies = topologies;
    }

    @Override
    public void submit(Packet request)
    {
        network.submit(request);
    }

    @Override
    public void startup()
    {
        simulation.runUntilQuiescent(startupDirector);
    }

    @Override
    public void run()
    {
        if (!workloadStarted)
        {
            workloadStarted = true;
            beforeWorkload.accept(simulation);
        }
        simulation.run();
    }
}
