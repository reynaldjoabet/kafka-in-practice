package kafkainpractice.client

import org.apache.kafka.clients.producer.{
  ProducerConfig as KafkaProducerConfig,
  ProducerRecord,
  RecordMetadata
}
import zio.*
import zio.kafka.producer.{Producer, ProducerSettings}
import zio.kafka.serde.Serializer
import zio.stream.{ZPipeline, ZStream}

/**
  * Producer tuning. The defaults favour durability and ordering first, then throughput.
  *
  * @param linger
  *   how long a partition's batch may wait for more records before it is sent. A few milliseconds
  *   of delay buys much larger batches
  * @param batchSizeBytes
  *   upper bound on one partition's batch
  * @param compression
  *   applied per batch, so it pays off together with `linger`
  * @param deliveryTimeout
  *   total time Kafka may spend delivering a record, retries included. This is the bound on
  *   retries: the client retries transient errors on its own until this runs out, so the
  *   application should not add its own retry loop on top
  * @param requestTimeout
  *   how long to wait for one produce request. Must be well below `deliveryTimeout`
  * @param closeTimeout
  *   how long shutdown waits for buffered records to be delivered
  */
final case class ProducerConfig(
    connection: KafkaConnection,
    linger: Duration = 10.millis,
    batchSizeBytes: Int = 64 * 1024,
    compression: Compression = Compression.Lz4,
    deliveryTimeout: Duration = 2.minutes,
    requestTimeout: Duration = 30.seconds,
    closeTimeout: Duration = 30.seconds,
    extraProperties: Map[String, String] = Map.empty
)

enum ProducerError(message: String, cause: Throwable) extends Exception(message, cause) {

  /**
    * A key or value could not be turned into bytes. Nothing was sent, and trying again cannot help.
    */
  case NotSerializable(topic: String, reason: Throwable)
      extends ProducerError(s"Could not serialize a record for $topic", reason)

  /**
    * Kafka did not acknowledge every record. Some of them may have been written.
    */
  case NotAcknowledged(reason: Throwable)
      extends ProducerError("Kafka did not acknowledge the records", reason)

}

/**
  * A fiber-safe producer. Create one per application and share it: each instance owns a buffer, an
  * I/O thread and connections to every broker it writes to.
  *
  * Every `send` method returns only after the brokers have acknowledged the records, so a
  * successful result means the records are durably written (`acks=all`).
  */
final class EventProducer[K, V] private (
    producer: Producer,
    keySerializer: Serializer[Any, K],
    valueSerializer: Serializer[Any, V]
) {

  /**
    * Sends one record and waits for it to be acknowledged.
    */
  def send(record: ProducerRecord[K, V]): IO[ProducerError, RecordMetadata] =
    serialize(record).flatMap(producer.produce(_).mapError(ProducerError.NotAcknowledged(_)))

  def send(topic: String, key: K, value: V): IO[ProducerError, RecordMetadata] =
    send(ProducerRecord(topic, key, value))

  /**
    * Sends records together and waits for all of them. Records for the same partition keep their
    * relative order. Fails if any record fails.
    */
  def sendAll(records: Chunk[ProducerRecord[K, V]]): IO[ProducerError, Chunk[RecordMetadata]] =
    enqueue(records).flatten

  /**
    * Buffers the records and returns an effect that waits for their acknowledgement.
    *
    * Use this to keep several sends in flight: enqueue many, then wait. Waiting on each record
    * before sending the next limits throughput to one round trip per record.
    */
  def enqueue(
      records: Chunk[ProducerRecord[K, V]]
  ): IO[ProducerError, IO[ProducerError, Chunk[RecordMetadata]]] =
    ZIO
      .foreach(records)(serialize)
      .flatMap(producer.produceChunkAsync(_).mapError(ProducerError.NotAcknowledged(_)))
      .map(_.mapError(ProducerError.NotAcknowledged(_)))

  /**
    * Sends each incoming chunk as a batch and emits the results in input order.
    *
    * @param maxInFlight
    *   how many chunks may wait for their acknowledgement. zio-kafka's own `produceAll` waits for
    *   each chunk before it sends the next
    */
  def pipeline(
      maxInFlight: Int = 16
  ): ZPipeline[Any, ProducerError, ProducerRecord[K, V], RecordMetadata] =
    ZPipeline.fromFunction { (records: ZStream[Any, Nothing, ProducerRecord[K, V]]) =>
      records.chunks.mapZIO(enqueue).buffer(maxInFlight).mapZIO(identity).flattenChunks
    }

  private def serialize(
      record: ProducerRecord[K, V]
  ): IO[ProducerError, ProducerRecord[Array[Byte], Array[Byte]]] =
    (for {
      key   <- keySerializer.serialize(record.topic, record.headers, record.key)
      value <- valueSerializer.serialize(record.topic, record.headers, record.value)
    } yield ProducerRecord(
      record.topic,
      record.partition,
      record.timestamp,
      key,
      value,
      record.headers
    )).mapError(ProducerError.NotSerializable(record.topic, _))

}

object EventProducer {

  /**
    * The producer is flushed and closed when the scope ends.
    */
  def make[K, V](
      config: ProducerConfig,
      keySerializer: Serializer[Any, K],
      valueSerializer: Serializer[Any, V]
  ): RIO[Scope, EventProducer[K, V]] =
    Producer.make(settings(config)).map(EventProducer(_, keySerializer, valueSerializer))

  // Asks for the tag of the whole type: building it from `K: Tag, V: Tag` here fails to compile
  // with -Xcheck-macros.
  def layer[K, V](
      keySerializer: Serializer[Any, K],
      valueSerializer: Serializer[Any, V]
  )(using Tag[EventProducer[K, V]]): RLayer[ProducerConfig, EventProducer[K, V]] =
    ZLayer.scoped(ZIO.serviceWithZIO[ProducerConfig](make(_, keySerializer, valueSerializer)))

  def settings(config: ProducerConfig): ProducerSettings =
    ProducerSettings()
      .withProperties(config.connection.properties)
      .withProperty(
        KafkaProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
        config.connection.bootstrapServers
      )
      .withClientId(config.connection.clientId)
      // Wait for every in-sync replica. With min.insync.replicas=2 on the topic, an
      // acknowledged record survives the loss of any one broker.
      .withProperty(KafkaProducerConfig.ACKS_CONFIG, "all")
      // The broker drops retried duplicates by producer id and sequence number, and keeps
      // batches in order even with several requests in flight. Kafka requires acks=all and at
      // most 5 in-flight requests per connection for this.
      .withIdempotence(true)
      .withProperty(KafkaProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5")
      .withLinger(config.linger)
      .withProperty(KafkaProducerConfig.BATCH_SIZE_CONFIG, config.batchSizeBytes.toString)
      .withProperty(KafkaProducerConfig.COMPRESSION_TYPE_CONFIG, config.compression.configValue)
      .withProperty(
        KafkaProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,
        config.requestTimeout.toMillis.toString
      )
      .withProperty(
        KafkaProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,
        config.deliveryTimeout.toMillis.toString
      )
      .withCloseTimeout(config.closeTimeout)
      .withProperties(config.extraProperties)

}
