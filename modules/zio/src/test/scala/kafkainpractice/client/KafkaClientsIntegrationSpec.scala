package kafkainpractice.client

import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.duration.DurationInt as ScalaDurationInt
import scala.jdk.CollectionConverters.*

import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.test.KafkaClusterTestKit
import zio.*
import zio.kafka.consumer.{Consumer, ConsumerSettings, Subscription}
import zio.kafka.consumer.Consumer.{AutoOffsetStrategy, OffsetRetrieval}
import zio.kafka.serde.{Deserializer, Serde, Serializer}
import zio.stream.ZStream
import zio.test.*

/**
  * Runs the producer and consumer against a real single-node KRaft cluster in this JVM: the
  * scenarios of the cats module's spec, and what is specific to the ZIO version.
  */
object KafkaClientsIntegrationSpec extends ZIOSpecDefault {

  private val cluster: TaskLayer[KafkaClusterTestKit] =
    ZLayer.scoped(
      ZIO.acquireRelease(ZIO.attemptBlocking(TestCluster.start()))(kit =>
        ZIO.attemptBlocking(kit.close()).orDie
      )
    )

  private def unique(prefix: String): UIO[String] =
    ZIO.succeed(s"$prefix-${java.util.UUID.randomUUID()}")

  private def connection(clientId: String): URIO[KafkaClusterTestKit, KafkaConnection] =
    ZIO.serviceWith[KafkaClusterTestKit](kit => KafkaConnection(kit.bootstrapServers(), clientId))

  private def withAdmin[A](f: Admin => A): RIO[KafkaClusterTestKit, A] =
    ZIO.serviceWithZIO[KafkaClusterTestKit] { kit =>
      ZIO.scoped(
        ZIO
          .fromAutoCloseable(ZIO.attemptBlocking(kit.admin()))
          .flatMap(a => ZIO.attemptBlocking(f(a)))
      )
    }

  private def createTopic(name: String, partitions: Int) =
    withAdmin(_.createTopics(List(NewTopic(name, partitions, 1.toShort)).asJava).all().get()).unit

  private def committed(group: String): RIO[KafkaClusterTestKit, Long] =
    withAdmin(
      _.listConsumerGroupOffsets(group)
        .partitionsToOffsetAndMetadata()
        .get()
        .asScala
        .values
        .flatMap(Option(_))
        .map(_.offset)
        .sum
    )

  private def produce(topic: String, records: (String, String)*) =
    ZIO.scoped {
      for {
        connection <- connection("producer")
        producer   <- EventProducer.make(ProducerConfig(connection), Serde.string, Serde.string)
        _          <- producer.sendAll(
               Chunk.fromIterable(records).map((k, v) => ProducerRecord(topic, k, v))
             )
      } yield ()
    }

  private def consumerConfig(topic: String, group: String, dlq: Option[String] = None) =
    connection("consumer").map(
      ConsumerConfig(
        _,
        groupId = group,
        topics = NonEmptyChunk(topic),
        revokeTimeout = 1.second,
        commitWithin = 200.millis,
        retry = RetryPolicy(
          maxRetries = 2,
          initialBackoff = ScalaDurationInt(5).millis,
          maxBackoff = ScalaDurationInt(20).millis
        ),
        deadLetterTopic = dlq
      )
    )

  /**
    * Runs the consumer in the background until `done` holds, then stops it gracefully.
    */
  private def consumeUntil[R, V](
      config: ConsumerConfig,
      values: Deserializer[Any, V],
      done: RIO[R, Boolean]
  )(handler: ConsumerRecord[String, V] => IO[HandlerError, Unit]): RIO[R, Unit] =
    ZIO.scoped[R] {
      for {
        consumer <- EventConsumer.make(config, Serde.string, values)
        fiber    <- consumer.run(handler).fork
        _        <- waitFor(done).raceFirst(
               fiber.join *> ZIO.fail(IllegalStateException("The consumer stopped by itself"))
             )
        _ <- fiber.interrupt
      } yield ()
    }

  private def waitFor[R](condition: RIO[R, Boolean]): RIO[R, Unit] =
    condition
      .repeat(Schedule.spaced(100.millis) *> Schedule.recurUntil[Boolean](identity))
      .timeoutFail(IllegalStateException("The condition did not hold within 60 seconds"))(
        60.seconds
      )
      .unit

  private def readAll(topic: String, count: Int) =
    ZIO.scoped {
      for {
        connection <- connection("reader")
        group      <- unique("reader")
        consumer   <- Consumer.make(
                      ConsumerSettings(List(connection.bootstrapServers))
                        .withGroupId(group)
                        .withOffsetRetrieval(OffsetRetrieval.Auto(AutoOffsetStrategy.Earliest))
                    )
        records <- consumer
                     .plainStream(Subscription.topics(topic), Serde.string, Serde.string)
                     .map(_.record)
                     .take(count.toLong)
                     .runCollect
                     .timeoutFail(IllegalStateException(s"No $count records in $topic"))(60.seconds)
      } yield records
    }

  private def header(record: ConsumerRecord[?, ?], key: String): Option[String] =
    Option(record.headers.lastHeader(key)).map(h => String(h.value, UTF_8))

  def spec = suite("EventProducer and EventConsumer")(
    test("delivers every record, in order per key, and commits through the end") {
      val records = (1 to 300).map(i => s"customer-${i % 7}" -> i.toString)
      for {
        topic  <- unique("orders")
        group  <- unique("billing")
        _      <- createTopic(topic, partitions = 3)
        _      <- produce(topic, records*)
        seen   <- Ref.make(Chunk.empty[(String, String)])
        config <- consumerConfig(topic, group)
        _      <- consumeUntil(config, Serde.string, seen.get.map(_.size >= records.size)) { r =>
               seen.update(_ :+ (r.key -> r.value))
             }
        handled <- seen.get
        offsets <- committed(group)
      } yield assertTrue(
        handled.size == records.size,
        handled.toList.groupMap(_._1)(_._2) == records.toList.groupMap(_._1)(_._2),
        offsets == records.size.toLong
      )
    },
    test("records that cannot be processed go to the dead-letter topic") {
      // "bad" cannot be decoded. The handler always fails on "fail", refuses "invalid", crashes on
      // "bug" and fails "flaky" twice.
      val values = Serde.string.mapZIO {
        case "bad" => ZIO.fail(IllegalArgumentException("not a payment"))
        case value => ZIO.succeed(value)
      }
      for {
        topic <- unique("payments")
        group <- unique("ledger")
        dlq    = s"$topic.dlq"
        _     <- createTopic(topic, partitions = 1)
        _     <- produce(
               topic,
               "a" -> "ok-1",
               "b" -> "bad",
               "c" -> "fail",
               "d" -> "invalid",
               "e" -> "bug",
               "f" -> "flaky",
               "g" -> "ok-2"
             )
        attempts <- Ref.make(Map.empty[String, Int])
        done     <- Ref.make(Set.empty[String])
        config   <- consumerConfig(topic, group, Some(dlq))
        _        <- consumeUntil(config, values, done.get.map(_ == Set("ok-1", "flaky", "ok-2"))) { r =>
               attempts
                 .updateAndGet(m => m.updated(r.value, m.getOrElse(r.value, 0) + 1))
                 .map(_(r.value))
                 .flatMap { n =>
                   r.value match {
                     case "fail" =>
                       ZIO.fail(HandlerError.Retryable(RuntimeException("downstream unavailable")))
                     case "invalid" =>
                       ZIO.fail(HandlerError.Permanent(RuntimeException("negative amount")))
                     case "bug"            => throw IllegalStateException("bug in the handler")
                     case "flaky" if n < 3 =>
                       ZIO.fail(HandlerError.Retryable(RuntimeException("timeout")))
                     case value => done.update(_ + value)
                   }
                 }
             }
        tries   <- attempts.get
        dead    <- readAll(dlq, 4)
        offsets <- committed(group)
      } yield assertTrue(
        tries == Map(
          "ok-1"    -> 1,
          "fail"    -> 3,
          "invalid" -> 1,
          "bug"     -> 1,
          "flaky"   -> 3,
          "ok-2"    -> 1
        ),
        // The original key and value are kept.
        dead.map(r => r.key -> r.value) ==
          Chunk("b" -> "bad", "c" -> "fail", "d" -> "invalid", "e" -> "bug"),
        dead.map(header(_, DeadLetterHeaders.Stage)) ==
          Chunk(Some("Decode"), Some("Handler"), Some("Handler"), Some("Handler")),
        dead.map(header(_, DeadLetterHeaders.Attempts)) ==
          Chunk(Some("1"), Some("3"), Some("1"), Some("1")),
        header(dead(1), DeadLetterHeaders.Topic).contains(topic),
        header(dead(1), DeadLetterHeaders.Offset).contains("2"),
        header(dead(1), DeadLetterHeaders.ExceptionMsg).contains("downstream unavailable"),
        offsets == 7L
      )
    },
    test("without a dead-letter topic a failing record stops the consumer and is not committed") {
      for {
        topic   <- unique("shipments")
        group   <- unique("warehouse")
        _       <- createTopic(topic, partitions = 1)
        _       <- produce(topic, "a" -> "ok-1", "b" -> "ok-2", "c" -> "poison", "d" -> "ok-3")
        handled <- Ref.make(Chunk.empty[String])
        config  <- consumerConfig(topic, group)
        result  <- ZIO.scoped {
                    EventConsumer
                      .make(config, Serde.string, Serde.string)
                      .flatMap(_.run { r =>
                        if (r.value == "poison")
                          ZIO.fail(HandlerError.Retryable(RuntimeException("cannot ship")))
                        else handled.update(_ :+ r.value)
                      })
                      .either
                  }
        seen    <- handled.get
        offsets <- committed(group)
      } yield assertTrue(
        result.left.toOption
          .collect { case e: ConsumerError.RecordRejected =>
            (e.offset, e.attempts)
          }
          .contains((2L, 3)),
        seen == Chunk("ok-1", "ok-2"),
        offsets <= 2L
      )
    },
    test("stopping finishes the record in progress and commits it") {
      for {
        topic    <- unique("invoices")
        group    <- unique("mailer")
        _        <- createTopic(topic, partitions = 1)
        _        <- produce(topic, "a" -> "slow")
        started  <- Promise.make[Nothing, Unit]
        finish   <- Promise.make[Nothing, Unit]
        finished <- Ref.make(false)
        config   <- consumerConfig(topic, group)
        _        <- ZIO.scoped {
               for {
                 consumer <- EventConsumer.make(config, Serde.string, Serde.string)
                 fiber    <- consumer
                            .run(_ => started.succeed(()) *> finish.await *> finished.set(true))
                            .fork
                 _        <- started.await
                 stopping <- fiber.interrupt.fork
                 _        <- finish.succeed(())
                 _        <- stopping.join
               } yield ()
             }
        done    <- finished.get
        offsets <- committed(group)
      } yield assertTrue(done, offsets == 1L)
    },
    test("stopping gives up on a stuck handler after the shutdown timeout, without committing") {
      for {
        topic   <- unique("reports")
        group   <- unique("printer")
        _       <- createTopic(topic, partitions = 1)
        _       <- produce(topic, "a" -> "stuck")
        started <- Promise.make[Nothing, Unit]
        config  <- consumerConfig(topic, group).map(_.copy(shutdownTimeout = 500.millis))
        elapsed <- ZIO.scoped {
                     for {
                       consumer <- EventConsumer.make(config, Serde.string, Serde.string)
                       fiber    <- consumer.run(_ => started.succeed(()) *> ZIO.never).fork
                       _        <- started.await
                       timed    <- fiber.interrupt.timed
                     } yield timed._1
                   }
        offsets <- committed(group)
      } yield assertTrue(elapsed >= 500.millis, elapsed < 20.seconds, offsets == 0L)
    },
    test("the pipeline sends every chunk and keeps the order") {
      ZIO.scoped {
        for {
          topic      <- unique("clicks")
          _          <- createTopic(topic, partitions = 1)
          connection <- connection("producer")
          producer   <- EventProducer.make(ProducerConfig(connection), Serde.string, Serde.string)
          acks       <- ZStream
                    .fromIterable(1 to 1000)
                    .rechunk(10)
                    .map(i => ProducerRecord(topic, "page", i.toString))
                    .via(producer.pipeline())
                    .runCollect
          records <- readAll(topic, 1000)
        } yield assertTrue(
          acks.map(_.offset) == Chunk.fromIterable(0L until 1000L),
          records.map(_.value) == Chunk.fromIterable(1 to 1000).map(_.toString)
        )
      }
    },
    test("a value that cannot be serialized is reported as such and nothing is sent") {
      val failing = Serializer[Any, String]((_, _, _) => ZIO.fail(RuntimeException("no schema")))
      ZIO.scoped {
        for {
          topic      <- unique("schemas")
          connection <- connection("producer")
          producer   <- EventProducer.make(ProducerConfig(connection), Serde.string, failing)
          result     <- producer.send(topic, "key", "value").either
        } yield assertTrue(result.left.toOption.exists {
          case _: ProducerError.NotSerializable => true
          case _: ProducerError.NotAcknowledged => false
        })
      }
    }
  ).provideShared(cluster) @@ TestAspect.withLiveClock @@ TestAspect.timeout(3.minutes)

}
