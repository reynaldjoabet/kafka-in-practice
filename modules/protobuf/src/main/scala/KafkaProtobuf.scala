import scala.concurrent.duration._

import cats.effect.{IO, IOApp}
import cats.effect.kernel.Sync
import fs2.*
import fs2.kafka.*

import com.google.protobuf.CodedInputStream
import model.addressbook.Person
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.common.errors.TopicExistsException
import org.typelevel.log4cats.slf4j.Slf4jFactory
import org.typelevel.log4cats.slf4j.Slf4jLogger
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.SelfAwareStructuredLogger

object KafkaProtobuf extends IOApp.Simple {

  val logger: SelfAwareStructuredLogger[IO] = Slf4jLogger.getLogger[IO]

  val logger2 = Slf4jLogger.getLoggerFromName[IO]("log4cats")

  private trait FLogger { outer =>

    implicit def unsafeLogger[F[_]: Sync]: SelfAwareStructuredLogger[F] =
      Slf4jLogger.getLoggerFromClass[F](outer.getClass)

  }

  implicit def unsafeLogger[F[_]: Sync]: SelfAwareStructuredLogger[F] = Slf4jLogger.getLogger[F]
  import org.typelevel.log4cats.slf4j.loggerFactoryforSync

  implicit val logger6: SelfAwareStructuredLogger[IO] = LoggerFactory[IO].getLogger

  trait Logging {
    val logger: SelfAwareStructuredLogger[IO] = Slf4jLogger.getLoggerFromClass[IO](getClass)
    // val slf4jLogger                  = LoggerFactory.getLogger(getClass)
  }

  private val logger7: SelfAwareStructuredLogger[IO] =
    Slf4jFactory.create[IO].getLoggerFromClass(classOf[KafkaMain.type])

  implicit def unsafeLogger: IO[SelfAwareStructuredLogger[IO]] = Slf4jLogger.create[IO]

  Slf4jLogger.fromName[IO]("example")

  def run: IO[Unit] = {
    def processRecord(record: ConsumerRecord[String, Array[Byte]]): IO[Unit] = {
      val person = Person.parseFrom(CodedInputStream.newInstance(record.value))
      IO(println(s"Processing person: $person"))
    }

    val consumerSettings =
      ConsumerSettings[IO, String, Array[Byte]]
        .withAutoOffsetReset(AutoOffsetReset.Earliest)
        .withBootstrapServers("localhost:9092")
        .withGroupId("group")

    val producerSettings =
      ProducerSettings[IO, String, Array[Byte]].withBootstrapServers(
        "localhost:9092"
      )

    def createTopic: IO[Unit] = {
      val adminClientSettings: AdminClientSettings = AdminClientSettings(
        "localhost:9092"
      )

      KafkaAdminClient
        .resource[IO](adminClientSettings)
        .use {
          _.createTopic(new NewTopic("topic", 1, 1.toShort))
            .recoverWith { case _: TopicExistsException =>
              IO(println(s"Topic already exists"))
            }
        }
    }

    val protoPersonEvents = List(
      Person("Alice", 42, Some("alice@test.com")),
      Person("Bob", 55, Some("bob@test.com")),
      Person("Mallory", 77)
    )

    val records =
      protoPersonEvents.map(p => ProducerRecord("topic", "key", p.toByteArray))
    def producePersonProtoEvents: Stream[IO, Unit] =
      KafkaProducer
        .stream(producerSettings)
        .flatMap { producer =>
          Stream
            .emits(protoPersonEvents)
            .evalTap(p => IO(println(s"Producing person: $p")))
            .evalMap(p => producer.produceOne_("topic", "key", p.toByteArray).flatten.void)
            .metered(1.seconds)
        }

    //  type ProducerRecords[K, V] = Chunk[ProducerRecord[K, V]]

    def producePersonProtoEventss: Stream[IO, IO[ProducerResult[String, Array[Byte]]]] =
      KafkaProducer
        .stream(producerSettings)
        .flatMap { producer =>
          Stream
            .emits(protoPersonEvents)
            .map(p => ProducerRecord("topic", "key", p.toByteArray))
            .chunkN(5)
            .evalTap(p => IO(println(s"Producing person: $p")))
            .evalMap(chunk => producer.produce(ProducerRecords(chunk)))
            .metered(1.seconds)
        }

    def producePersonProtoEventss2: Stream[IO, IO[ProducerResult[String, Array[Byte]]]] =
      KafkaProducer
        .stream(producerSettings)
        .flatMap { producer =>
          Stream
            .emits(protoPersonEvents)
            .map(p => ProducerRecord("topic", "key", p.toByteArray))
            .chunks // Chunks are used for batching processing, making it more efficient when producing data to Kafka in bulk.
            // .chunkN(5)
            .evalMap(chunk =>
              producer
                .produce(ProducerRecords(chunk))
                .productL(chunk.traverse { producerRecord =>
                  logger.trace(
                    s"Published: topic=${producerRecord.topic}, value=${producerRecord.value}"
                  )
                })
            )
            .metered(1.seconds)
        }

    def consumePersonEvents: Stream[IO, Unit] =
      KafkaConsumer
        .stream(consumerSettings)
        .subscribeTo("topic")
        .records
        .mapAsync(25) { committable =>
          processRecord(committable.record).as(committable.offset)
        }
        .through(commitBatchWithin(1, 1.seconds))

    val stream =
      Stream.eval(createTopic) ++ producePersonProtoEvents.concurrently(
        consumePersonEvents
      )

    stream.compile.drain
  }

}
