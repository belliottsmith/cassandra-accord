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

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.impl.InMemoryCommandStore;
import accord.impl.basic.DelayedCommandStores;
import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Command;
import accord.local.Node;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;

/**
 * Inspection of the commands held by each node's command stores, bypassing the protocol: for validating, steering and
 * describing the state of a (single threaded) simulation.
 */
public final class LocalCommands
{
    private LocalCommands() {}

    public interface Visitor
    {
        void visit(Node node, DelayedCommandStore store, TxnId txnId, Command command);
    }

    public static List<DelayedCommandStore> stores(Node node)
    {
        return ((DelayedCommandStores) node.commandStores()).unsafeStores();
    }

    /**
     * @return the store's command for {@code txnId}, or null if it has none
     */
    public static @Nullable Command get(DelayedCommandStore store, TxnId txnId)
    {
        InMemoryCommandStore.GlobalCommand global = store.unsafeCommands().get(txnId);
        return global == null ? null : global.value();
    }

    /**
     * Visit every command of every store
     */
    public static void forEach(Iterable<Node> nodes, Visitor visitor)
    {
        for (Node node : nodes)
        {
            for (DelayedCommandStore store : stores(node))
            {
                for (Map.Entry<TxnId, InMemoryCommandStore.GlobalCommand> e : store.unsafeCommands().entrySet())
                {
                    Command command = e.getValue().value();
                    if (command != null)
                        visitor.visit(node, store, e.getKey(), command);
                }
            }
        }
    }

    /**
     * Visit the command for {@code txnId} of every store that has one
     */
    public static void forEach(Iterable<Node> nodes, TxnId txnId, Visitor visitor)
    {
        for (Node node : nodes)
        {
            for (DelayedCommandStore store : stores(node))
            {
                Command command = get(store, txnId);
                if (command != null)
                    visitor.visit(node, store, txnId, command);
            }
        }
    }

    /**
     * @return the first command for {@code txnId} on {@code node} satisfying {@code test}, or null if none
     */
    public static @Nullable Command find(Node node, TxnId txnId, Predicate<? super Command> test)
    {
        for (DelayedCommandStore store : stores(node))
        {
            Command command = get(store, txnId);
            if (command != null && test.test(command))
                return command;
        }
        return null;
    }

    /**
     * @return the first command for {@code txnId} on any node satisfying {@code test}, or null if none
     */
    public static @Nullable Command find(Iterable<Node> nodes, TxnId txnId, Predicate<? super Command> test)
    {
        for (Node node : nodes)
        {
            Command command = find(node, txnId, test);
            if (command != null)
                return command;
        }
        return null;
    }

    public static boolean anyMatch(Iterable<Node> nodes, TxnId txnId, Predicate<? super Command> test)
    {
        return find(nodes, txnId, test) != null;
    }

    /**
     * @return the executeAt decided for the transaction, as known to any replica, or null if not known to be decided to execute
     */
    public static @Nullable Timestamp decidedExecuteAt(Iterable<Node> nodes, TxnId txnId)
    {
        Command command = find(nodes, txnId, c -> c.known().isExecuteAtKnown());
        return command == null ? null : command.executeAt();
    }

    public static boolean isInvalidated(Iterable<Node> nodes, TxnId txnId)
    {
        return anyMatch(nodes, txnId, c -> c.known().isInvalidated());
    }

    /**
     * @return true if any replica has committed {@code txnId} with {@code dep} as a dependency
     */
    public static boolean hasCommittedDep(Iterable<Node> nodes, TxnId txnId, TxnId dep)
    {
        return anyMatch(nodes, txnId, c -> c.hasBeen(Status.Committed) && c.partialDeps() != null && c.partialDeps().contains(dep));
    }

    /**
     * Describe the state of a transaction on every node, for debugging: the command state in each command store
     * that knows of it, and any active coordinations
     */
    public static String describe(Iterable<Node> nodes, TxnId txnId)
    {
        StringBuilder sb = new StringBuilder();
        for (Node node : nodes)
        {
            for (DelayedCommandStore store : stores(node))
            {
                Command command = get(store, txnId);
                if (command == null)
                    continue;

                sb.append("\n\t").append(node.id()).append(':').append(store.id()).append(' ').append(command.saveStatus())
                  .append(" executeAt=").append(command.executeAt()).append(" durability=").append(command.durability());
                if (Scenario.DESCRIBE_ALL)
                    sb.append(" promised=").append(command.promised()).append(" accepted=").append(command.acceptedOrCommitted());
                if (command.hasBeen(Status.Stable) && !command.hasBeen(Status.Truncated))
                    sb.append(" waitingOn=").append(command.asCommitted().waitingOn());
            }
            node.coordinations().forEach(txnId, coordination -> sb.append("\n\t").append(node.id()).append(" coordinating ").append(coordination));
        }
        return sb.toString();
    }

    /**
     * Describe the dependencies of a transaction on every node that knows of it, for debugging
     */
    public static String describeWithDeps(Iterable<Node> nodes, TxnId txnId)
    {
        StringBuilder sb = new StringBuilder();
        forEach(nodes, txnId, (node, store, ignore, command) -> {
            sb.append("\n\t").append(node.id()).append(':').append(store.id()).append(' ').append(command.saveStatus())
              .append(" executeAt=").append(command.executeAt())
              .append(" owns=").append(command.participants() == null ? null : command.participants().owns())
              .append(" deps=").append(command.partialDeps());
        });
        return sb.toString();
    }
}
