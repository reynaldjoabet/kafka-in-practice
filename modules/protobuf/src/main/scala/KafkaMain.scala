import cats.effect.{ExitCode, IO, IOApp, ResourceIO}
import cats.syntax.all.{toContravariantOps, toShow}
import cats.Show
import fs2.{Chunk, Stream}
import fs2.kafka.*
import fs2.kafka.{KafkaConsumer, KafkaProducer, ProducerRecord, ValueDeserializer, ValueSerializer}
import fs2.kafka.{ValueDeserializer, ValueSerializer}
import fs2.kafka.consumer.KafkaConsumeChunk
import fs2.kafka.consumer.MkConsumer
import fs2.kafka.producer.MkProducer
import fs2.kafka.vulcan.{AvroSettings, SchemaRegistryClientSettings}
import fs2.kafka.vulcan.{avroDeserializer, avroSerializer, AvroSettings}

import org.typelevel.log4cats.slf4j.Slf4jFactory
import org.typelevel.log4cats.SelfAwareStructuredLogger
import _root_.vulcan.generic.*
import _root_.vulcan.Codec
import KafkaFs2Consumer.*
import KafkaFs2Producer.*

object KafkaMain extends IOApp {

  def productToProductWithAliases(
      productIdToAliases: Int => IO[List[String]]
  )(
      product: KplerProduct
  ): IO[KplerProductWithAliases] = ???

  private val logger: SelfAwareStructuredLogger[IO] =
    Slf4jFactory.create[IO].getLoggerFromClass(classOf[KafkaMain.type])

  override def run(args: List[String]): IO[ExitCode] = {

    val avroSettings: AvroSettings[IO] = AvroSettings(
      SchemaRegistryClientSettings[IO]("http://localhost:8081")
    )

    given ResourceIO[ValueDeserializer[IO, KplerProduct]] =
      Serdes.valueDeserializer(avroSettings)

    // val valueDeserializer: ResourceIO[ValueDeserializer[IO, KplerProduct]] =
    //   Serdes.valueDeserializer(avroSettings)

    given ResourceIO[ValueSerializer[IO, KplerProductWithAliases]] =
      Serdes.valueSerializer(avroSettings)

    val consumer: Stream[IO, KafkaConsumer[IO, Int, Either[Throwable, KplerProduct]]] =
      nonFailingConsumer[Int, KplerProduct]

    val producer: ResourceIO[KafkaProducer[IO, Int, KplerProductWithAliases]] =
      producerResource[Int, KplerProductWithAliases]

    val productToAliases: Int => IO[List[String]] =
      productId =>
        IO.pure(
          (for (i <- 0.until(2)) yield s"alias $i of product $productId").toList
        )

    producer.use { producer =>
      consumer.compile.resource.lastOrError.use { subscribed =>
        subscribed.consumeChunk { chunk =>
          Stream
            .foldable(chunk)
            .evalTap(logIfError(logger.error))
            .collect(rightValueOnly)
            .map(_.value)
            .evalMap(productToProductWithAliases(productToAliases))
            .map(withAlias => ProducerRecord("kata-fs2.output", withAlias.id, withAlias))
            .compile
            .to(Chunk)
            .flatTap(producer.produce)
            .as(KafkaConsumeChunk.CommitNow)
        }
      }
    }
  }

}

object KafkaFs2Consumer {

  private type ValueDeserializeError = Throwable

  given consumerRecordShow[K, V]: Show[ConsumerRecord[K, V]] = Show[String].contramap { record =>
    Seq(
      Some("topic"                                       -> record.topic),
      Some("partition"                                   -> record.partition.toString),
      Some("offset"                                      -> record.offset.toString),
      Option.when(record.timestamp.nonEmpty)("timestamp" -> record.timestamp.toString)
    ).flatten.toMap.show
  }

  def nonFailingConsumer[K, V](using
      keyDeserializer: ResourceIO[KeyDeserializer[IO, K]],
      valueDeserializer: ResourceIO[ValueDeserializer[IO, V]],
      mkConsumer: MkConsumer[IO]
  ): fs2.Stream[IO, KafkaConsumer[IO, K, Either[ValueDeserializeError, V]]] =
    KafkaConsumer
      .stream(
        ConsumerSettings[IO, K, Either[ValueDeserializeError, V]](
          keyDeserializer,
          valueDeserializer.map(_.attempt)
        )
          .withBootstrapServers("localhost:9092")
          .withAutoOffsetReset(AutoOffsetReset.Earliest)
          .withGroupId("KplerProduct to KplerProductWithAliases")
      )
      .subscribeTo("kata-fs2.input")

  def nonFailingConsumedStream[K, V](using
      keyDeserializer: ResourceIO[KeyDeserializer[IO, K]],
      valueDeserializer: ResourceIO[ValueDeserializer[IO, V]],
      mkConsumer: MkConsumer[IO]
  ): fs2.Stream[IO, ConsumerRecord[K, Either[ValueDeserializeError, V]]] =
    nonFailingConsumer[K, V].flatMap(_.records).map(_.record)

  def logIfError[K, V](
      logFunction: ValueDeserializeError => (=> String) => IO[Unit]
  )(record: ConsumerRecord[K, Either[ValueDeserializeError, V]]): IO[Unit] =
    record.value match {

      case Left(error) =>
        logFunction(error)(s"Some error occurred while reading the record at: ${record.show}")
      case Right(_) => IO.unit
    }

  def rightValueOnly[K, V]: PartialFunction[
    ConsumerRecord[K, Either[ValueDeserializeError, V]],
    ConsumerRecord[K, V]
  ] = { record =>
    record.value match {
      case Right(value) =>
        ConsumerRecord(
          record.topic,
          record.partition,
          record.offset,
          record.key,
          value
        )
    }
  }

}

object KafkaFs2Producer {

  def producerResource[K, V](using
      keySerializer: ResourceIO[KeySerializer[IO, K]],
      valueSerializer: ResourceIO[ValueSerializer[IO, V]],
      mkProducer: MkProducer[IO]
  ): ResourceIO[KafkaProducer[IO, K, V]] = KafkaProducer
    .resource(
      ProducerSettings[IO, K, V]
        .withBootstrapServers("localhost:9092")
        .withClientId("KplerProduct to KplerProductWithAliases")
    )

}

object Serdes {

  def valueDeserializer[A: Codec](
      avroSettings: AvroSettings[IO]
  ): ResourceIO[ValueDeserializer[IO, A]] =
    avroDeserializer.forValue(avroSettings)

  def valueSerializer[A: Codec](
      avroSettings: AvroSettings[IO]
  ): ResourceIO[ValueSerializer[IO, A]] =
    avroSerializer.forValue(avroSettings)

}
