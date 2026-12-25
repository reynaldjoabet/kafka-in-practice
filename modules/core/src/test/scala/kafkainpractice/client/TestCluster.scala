package kafkainpractice.client

import org.apache.kafka.common.test.{KafkaClusterTestKit, TestKitNodes}

/**
  * A real single-node KRaft cluster in this JVM. The cats and ZIO modules test against it too.
  */
object TestCluster {

  // Effect runtimes treat LinkageError (e.g. a class missing from the test classpath) as fatal:
  // cats-effect shuts its runtime down, which leaves munit waiting forever. Rethrow it as a plain
  // failure.
  def start(): KafkaClusterTestKit =
    try {
      val nodes = TestKitNodes
        .Builder()
        .setCombined(true)
        .setNumBrokerNodes(1)
        .setNumControllerNodes(1)
        .build()
      val kit = KafkaClusterTestKit
        .Builder(nodes)
        // One broker, so the internal topics can only have one replica.
        .setConfigProp("offsets.topic.replication.factor", "1")
        .setConfigProp("offsets.topic.num.partitions", "1")
        .setConfigProp("transaction.state.log.replication.factor", "1")
        .setConfigProp("transaction.state.log.min.isr", "1")
        .setConfigProp("group.initial.rebalance.delay.ms", "0")
        .build()
      kit.format()
      kit.startup()
      kit.waitForReadyBrokers()
      kit
    } catch {
      case e: LinkageError => throw RuntimeException("Could not start the test cluster", e)
    }

}
