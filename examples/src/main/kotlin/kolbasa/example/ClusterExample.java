package kolbasa.example;

import kolbasa.cluster.Cluster;
import kolbasa.cluster.ClusterConsumer;
import kolbasa.cluster.ClusterProducer;
import kolbasa.cluster.ClusterTopologyUpdater;
import kolbasa.cluster.ShardStrategy;
import kolbasa.cluster.admin.ClusterAdmin;
import kolbasa.inspector.CountOptions;
import kolbasa.inspector.datasource.DatabaseInspector;
import kolbasa.producer.ProducerOptions;
import kolbasa.queue.PredefinedDataTypes;
import kolbasa.queue.Queue;

import java.util.List;

class ClusterExample {

    public static void main(String[] args) {
        // Imitate three PostgreSQL servers: the nodes of one cluster
        var nodes = List.of(
            ExamplesDataSourceProvider.getDataSource(),
            ExamplesDataSourceProvider.getDataSource(),
            ExamplesDataSourceProvider.getDataSource()
        );

        var queue = Queue.of("orders", PredefinedDataTypes.String);

        // -------------------------------------------------------------------------------------------
        // Set the cluster up: every node gets its id, node-0001, node-0002 and node-0003, and the cluster gets its
        // shard map, which says what node holds what shard. On a cluster that is set up already this does nothing, so
        // it can run at every start. Databases that already hold messages need more care: read
        // ClusterAdmin.planInitCluster(nodes) first, see docs/Cluster architecture.md
        ClusterAdmin.initCluster(nodes);

        // -------------------------------------------------------------------------------------------
        // The cluster creates the queue on every node and knows what node holds what shard. The updater reads it
        // again every minute, and start() reads it the first time, right now. In an application the updater lives as
        // long as the application
        var cluster = new Cluster(nodes, List.of(queue));
        var updater = new ClusterTopologyUpdater(cluster);
        updater.start();

        // -------------------------------------------------------------------------------------------
        // Send 1000 orders, one send per order: a send picks one shard for all its messages, so a batch would go to
        // one node. Every send goes to a random shard here, so the orders spread over the nodes. By default a producer
        // sends to one shard for a while, see ShardStrategy
        var orderCount = 1000;
        var producer = new ClusterProducer(cluster, ProducerOptions.DEFAULT, ShardStrategy.Random.INSTANCE);
        for (int i = 1; i <= orderCount; i++) {
            producer.send(queue, "order " + i);
        }

        // How many orders every node holds. 100 percent reads the whole table, so the count is exact. That is fine for
        // 1000 messages: to watch a big queue, count a sample, see CountOptions
        var exactCount = CountOptions.builder().samplePercent(100f).build();
        for (int i = 0; i < nodes.size(); i++) {
            var count = new DatabaseInspector(nodes.get(i)).count(queue, exactCount).total();
            System.out.println("Node " + (i + 1) + " holds " + count + " orders");
        }

        // -------------------------------------------------------------------------------------------
        // Every receive() reads from one node, picked at random, so ask until all the orders are in. A real
        // application gives the consumer to a QueueWorker instead, see QueueWorkerExample
        var consumer = new ClusterConsumer(cluster);
        var received = 0;
        while (received < orderCount) {
            var orders = consumer.receive(queue, 100);
            consumer.delete(queue, orders);
            received += orders.size();
        }
        System.out.println("Received and deleted " + received + " orders");

        // -------------------------------------------------------------------------------------------
        // An application closes the updater when it stops
        updater.close();
    }
}
