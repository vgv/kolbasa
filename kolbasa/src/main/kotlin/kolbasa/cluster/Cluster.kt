package kolbasa.cluster

import kolbasa.cluster.admin.ClusterHelpers
import kolbasa.cluster.schema.ShardCopies
import kolbasa.cluster.schema.ShardMap
import kolbasa.producer.ShardId
import kolbasa.queue.Queue
import kolbasa.schema.Node
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaHelpers
import java.util.*
import java.util.function.Supplier
import javax.sql.DataSource

/**
 * One kolbasa cluster – the set of PostgreSQL nodes your queues are spread over.
 *
 * In a cluster every queue is split into 1024 shards, and each shard belongs to one node. The map of "which node
 * owns which shard" is kept in the database, not in your code, and it changes when shards are moved between nodes.
 * This object holds a [DataSource] for every node and a local copy of that map. [ClusterTopologyUpdater] keeps the
 * copy fresh. [ClusterProducer], [ClusterConsumer], [ClusterMutator] and [ClusterInspector] use it to find the
 * right node for every call.
 *
 * Create one instance per cluster, at application startup, and share it. It is a long-lived object: it holds the
 * shard map, and reading that map talks to every node. Do not create it per request, per queue or per call. The
 * four classes above are cheap to create, but they are best created once as well.
 *
 * A new instance knows nothing about the nodes yet. Before you use any of the four classes, start a
 * [ClusterTopologyUpdater] on the cluster: it reads the shard map now and keeps it fresh. If you skip this step,
 * every call to them fails with `The cluster topology hasn't been read yet`.
 *
 * Growing the cluster needs nothing from your code beyond the node list itself. A new node is set up first, the way
 * every node is: [ClusterAdmin.initCluster][kolbasa.cluster.admin.ClusterAdmin.initCluster] gives it its id and its
 * copy of the shard map. Build the [Cluster] with a function that returns the current nodes, and a node added to that
 * list is picked up by the next topology update: your queues are created on it, and shards can then be migrated to it.
 *
 * Queues work the same way. Build the [Cluster] with a function that returns the current queues, and a queue added
 * to that list is created on every node by the next topology update. To use it at once, call [updateTopology] right
 * after you add it.
 *
 * ## Usage Example
 *
 * ```kotlin
 * // One DataSource per node
 * val cluster = Cluster(listOf(nodeA, nodeB, nodeC), listOf(orders, customers))
 *
 * // Read the shard map now, and keep it fresh in the background
 * val updater = ClusterTopologyUpdater(cluster)
 * updater.start()
 *
 * val producer: Producer = ClusterProducer(cluster)
 * val consumer: Consumer = ClusterConsumer(cluster)
 *
 * // From here on nothing is cluster-specific – the same interfaces, the same calls
 * producer.send(orders, "message")
 * val messages = consumer.receive(orders, 100)
 * ```
 *
 * The same from Java:
 *
 * ```java
 * var cluster = new Cluster(List.of(nodeA, nodeB, nodeC), List.of(orders, customers));
 *
 * var updater = new ClusterTopologyUpdater(cluster);
 * updater.start();
 *
 * Producer producer = new ClusterProducer(cluster);
 * Consumer consumer = new ClusterConsumer(cluster);
 *
 * producer.send(orders, "message");
 * var messages = consumer.receive(orders, 100);
 * ```
 *
 * This KDoc covers the API only. The model behind it – how a shard is owned by a node, how ownership moves from one
 * node to another, what the internal `q__shard` table holds, and what to do when you add or remove a node – is
 * described in
 * [Cluster architecture](https://github.com/vgv/kolbasa/blob/main/docs/Cluster%20architecture.md).
 *
 * @constructor Creates a cluster whose nodes and queues are read from two functions. Both are called again on every
 * topology update, so use this form when nodes or queues can be added while the application runs. If only one of
 * the lists changes, return the other one as is: `Cluster({ currentNodes() }, { listOf(orders, customers) })`.
 * @param dataSourcesProvider returns the [DataSource] of every node of this cluster. It must never return an empty list –
 * a topology update over an empty list fails with `Data sources list is empty`.
 * @param queuesProvider returns the queues to create or update on every node of the cluster. Kolbasa does this during
 * a topology update, so a node or a queue added later gets its schema on its own – within one refresh interval, or
 * at once if you call [updateTopology]. An empty list means "manage routing only, the schema is mine": nothing here
 * touches your tables, and creating them stays your job, with
 * [SchemaHelpers.createOrUpdateQueues][kolbasa.schema.SchemaHelpers.createOrUpdateQueues].
 */
class Cluster(
    private val dataSourcesProvider: Supplier<List<DataSource>>,
    private val queuesProvider: Supplier<List<Queue<*>>>
) {

    /**
     * Creates a cluster over a fixed list of nodes and a fixed list of queues.
     *
     * Use this form when both lists are known at startup and do not change while the application runs. Adding a node
     * or a queue later means restarting the application with the longer list. To add them without a restart, use the
     * primary constructor.
     *
     * @param dataSources the [DataSource] of every node of this cluster, at least one
     * @param queues queues to create or update on every node, see the primary constructor for the details. An empty
     * list means "the schema is mine".
     */
    constructor(
        dataSources: List<DataSource>,
        queues: List<Queue<*>>
    ) : this({ dataSources }, { queues })

    @Volatile
    private var topology: ClusterTopology? = null

    // The nodes and queues the schema was last generated for
    private var schemaGeneratedFor: SchemaKey = SchemaKey(emptySet(), emptySet())

    /**
     * Reads the cluster topology once, right now, and returns when it is done.
     *
     * One call reads the id of every node, reads the shard ownership map, and – if the cluster has queues –
     * creates or updates them on every node. Every node keeps a copy of the map, and for every shard the newest row of
     * all the copies wins. At the end, every node gets the rows its copy lacks.
     *
     * Most applications never call this directly: [ClusterTopologyUpdater] calls it on a schedule. Call it yourself
     * when you have your own scheduler, or when you want the new topology at a known moment instead of waiting for the
     * next scheduled run – after shards were moved between nodes, for example, or in a test.
     *
     * The method is synchronized, so calls from several threads run one after another. It talks to every node, so it
     * is not cheap – do not call it per message.
     *
     * It returns what the schema update did on every node, see [ClusterSchemaResult]. READ IT: a statement that fails
     * doesn't throw, the same as in [SchemaHelpers.createOrUpdateQueues]. The short check is `failedStatements == 0`.
     * After a failure the new topology is in use anyway, and every next update runs the schema again, until all
     * statements go through.
     *
     * Other failures throw, a node that is down for example, or a shard map that can't be read. Then the old topology
     * stays. The one exception is a node that can't take the rows of the shard map: that is the last step, so the new
     * topology is already in use when the method throws, and the next update tries again.
     *
     * Every node must have its id, and the cluster its shard map, before the first update, see
     * [ClusterAdmin.initCluster][kolbasa.cluster.admin.ClusterAdmin.initCluster]. A node without an id, two nodes with
     * the same id, no shard map, or a shard that no node has a row for make the method throw before it writes anything.
     */
    @Synchronized
    fun updateTopology(): ClusterSchemaResult {
        val dataSources = dataSourcesProvider.get()
        check(dataSources.isNotEmpty()) {
            "Data sources list is empty"
        }
        val queues = queuesProvider.get()

        val nodes = ClusterHelpers.readClusterNodes(dataSources)
        // A node that holds exactly our map isn't read, only its md5
        val shardMap = ShardCopies.read(nodes, topology?.shards ?: emptyMap(), topology?.shardsFingerprint)
        checkComplete(shardMap)
        val shardMapWithAllCopies = createMissingCopies(nodes, shardMap)
        val schemaResult = updateSchema(nodes, queues)

        val newTopology = ClusterTopology(nodes.mapKeys { it.key.id }, shardMapWithAllCopies.mergedShards)
        if (newTopology != topology) {
            topology = newTopology
        }

        // Last: a node that can't take the rows must not keep the new topology out
        ShardCopies.repair(nodes, shardMapWithAllCopies)

        return schemaResult
    }

    /**
     * Whether the cluster topology has been read at least once, by [updateTopology] or [ClusterTopologyUpdater.start].
     * Until then, every call to a [ClusterProducer], [ClusterConsumer], [ClusterMutator] or [ClusterInspector] fails.
     */
    fun hasTopology(): Boolean {
        return topology != null
    }

    internal fun getTopology(): ClusterTopology {
        return checkNotNull(topology) {
            "The cluster topology hasn't been read yet. Call updateTopology() or ClusterTopologyUpdater.start() first"
        }
    }

    // A shard without a node can't be routed. Only an operator knows which node holds its messages, if any
    private fun checkComplete(shardMap: ShardMap) {
        check(shardMap.mergedShards.isNotEmpty()) {
            "There is no shard map on any node. " + ClusterHelpers.INITIALIZE_CLUSTER_HINT
        }

        val shardsWithoutRow = shardMap.shardsWithoutRow()
        check(shardsWithoutRow.isEmpty()) {
            "The shard map is not complete: ${shardsWithoutRow.size} of ${ShardId.SHARD_COUNT} shards have no row " +
                "on any node. Check the cluster"
        }
    }

    // TEMPORARY: the migration from kolbasa 0.240.0, which kept the shard map on one node only. A node without a copy
    // gets an empty shard table here, and the repair at the end of the update fills it. Remove it once every cluster
    // has run this version
    private fun createMissingCopies(nodes: SortedMap<Node, DataSource>, shardMap: ShardMap): ShardMap {
        val nodesWithoutCopy = sortedMapOf<Node, DataSource>()
        for ((node, dataSource) in nodes) {
            if (node !in shardMap.copies) {
                nodesWithoutCopy[node] = dataSource
            }
        }

        if (nodesWithoutCopy.isEmpty()) {
            return shardMap
        }

        ShardCopies.createTables(nodesWithoutCopy)

        val copies = sortedMapOf<Node, Map<ShardId, Shard>>()
        copies.putAll(shardMap.copies)
        for (node in nodesWithoutCopy.keys) {
            copies[node] = emptyMap()
        }
        return ShardMap(shardMap.mergedShards, copies)
    }

    private fun updateSchema(nodes: SortedMap<Node, DataSource>, queues: List<Queue<*>>): ClusterSchemaResult {
        // No queues: the schema is the user's job, nothing here touches it
        if (queues.isEmpty()) {
            return ClusterSchemaResult(emptyMap())
        }

        val schemaKey = SchemaKey(nodes.keys.map { it.id }.toSet(), queues.toSet())
        if (schemaKey == schemaGeneratedFor) {
            return ClusterSchemaResult(emptyMap())
        }

        // Something has changed: the whole schema, on every node
        val result = ClusterSchemaResult(
            nodes.entries.associate { (node, dataSource) ->
                node.id to SchemaHelpers.createOrUpdateQueues(dataSource, queues)
            }
        )

        // Remember the key only when every statement went through. Otherwise the next update runs the schema again,
        // and executes only what is still missing. A node that throws skips this line too
        if (result.failedStatements == 0) {
            schemaGeneratedFor = schemaKey
        }

        return result
    }

    // What the schema was generated for
    private data class SchemaKey(val nodes: Set<NodeId>, val queues: Set<Queue<*>>)
}
