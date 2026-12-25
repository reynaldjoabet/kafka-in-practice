package kafkainpractice.examples

import kafkainpractice.client.*
import org.apache.kafka.clients.producer.ProducerRecord
import zio.*
import zio.kafka.serde.Serde
import zio.logging.backend.SLF4J

// Run against a local broker (build.sbt sets KAFKA_BOOTSTRAP_SERVERS to localhost:9092):
//   sbt --client "zio/runMain kafkainpractice.examples.ProduceOrders"
//   sbt --client "zio/runMain kafkainpractice.examples.ConsumeOrders"
// KafkaConnectionConfig lists the variables for a cluster with TLS and SASL.

private val ordersTopic = "orders"

private val slf4jLogging: ULayer[Unit] = Runtime.removeDefaultLoggers >>> SLF4J.slf4j

object ProduceOrders extends ZIOAppDefault {

  override val bootstrap: ULayer[Unit] = slf4jLogging

  // Keyed by customer, so all orders of one customer land in one partition, in order.
  private val orders = Chunk.fromIterable(1 to 100).map { i =>
    ProducerRecord(ordersTopic, s"customer-${i % 10}", s"order-$i")
  }

  def run: Task[Unit] =
    ZIO
      .serviceWithZIO[EventProducer[String, String]](_.sendAll(orders))
      .flatMap(acks => ZIO.logInfo("Orders acknowledged") @@ LogContext.kv("count" -> acks.size))
      .provide(
        KafkaConnectionConfig.layer(clientId = "orders-producer"),
        ZLayer.fromFunction(ProducerConfig(_)),
        EventProducer.layer(Serde.string, Serde.string)
      )

}

object ConsumeOrders extends ZIOAppDefault {

  override val bootstrap: ULayer[Unit] = slf4jLogging

  // Kubernetes kills the process 30 seconds after SIGTERM. In-flight records get 20 of them, and
  // closing the clients the rest.
  override def gracefulShutdownTimeout: Duration = 28.seconds

  private def config(connection: KafkaConnection) = ConsumerConfig(
    connection,
    groupId = "billing",
    topics = NonEmptyChunk(ordersTopic),
    deadLetterTopic = Some(s"$ordersTopic.billing.dlq"),
    shutdownTimeout = 20.seconds
  )

  def run: Task[Unit] =
    ZIO
      .serviceWithZIO[EventConsumer[String, String]] {
        _.run { record =>
          ZIO.logInfo("Billing an order") @@
            LogContext.kv("customer" -> record.key, "order" -> record.value)
        }
      }
      .provide(
        KafkaConnectionConfig.layer(clientId = "orders-billing"),
        ZLayer.fromFunction(config),
        EventConsumer.layer(Serde.string, Serde.string)
      )

}
