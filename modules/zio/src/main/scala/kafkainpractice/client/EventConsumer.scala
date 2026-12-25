package kafkainpractice.client

import org.apache.kafka.clients.consumer.{
  ConsumerConfig as KafkaConsumerConfig,
  ConsumerRecord,
  CooperativeStickyAssignor
}
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.internals.RecordHeaders
import zio.*
import zio.kafka.consumer.{
  CommittableRecord,
  Consumer,
  ConsumerSettings,
  Offset,
  OffsetBatch,
  Subscription
}
import zio.kafka.consumer.Consumer.{AutoOffsetStrategy, OffsetRetrieval}
import zio.kafka.producer.Producer
import zio.kafka.serde.{Deserializer, Serde}
import zio.stream.ZSink

/**
  * Consumer tuning.
  *
  * @param groupId
  *   consumers with the same group id split the topics' partitions between them
  * @param groupInstanceId
  *   a stable, unique id per instance (e.g. the pod name in a StatefulSet) enables static
  *   membership (KIP-345): a restart within `sessionTimeout` gets its partitions back without a
  *   rebalance
  * @param autoOffsetReset
  *   where a group with no committed offset starts. zio-kafka's default is `Latest`, which skips
  *   what was written before the group's first start, so this defaults to the beginning of the log
  * @param readCommitted
  *   skip records from aborted transactions and wait for open transactions to finish. Has no cost
  *   on topics without transactional producers
  * @param maxPollRecords
  *   records returned per poll, and so the size of the chunks the streams see. A partition moves to
  *   another consumer only after its current chunk is processed, so smaller chunks make rebalances
  *   and shutdowns shorter
  * @param maxPollInterval
  *   zio-kafka polls on its own fiber, so slow processing does not hit this limit; it only guards
  *   against a stuck polling fiber
  * @param revokeTimeout
  *   how long a rebalance waits for the chunk in progress on a partition that moves away. If it is
  *   exceeded, the next consumer processes those records again. No partition gets new records while
  *   it waits. A consumer that stops because a record failed also takes this long to leave the
  *   group, because the commit zio-kafka waits for never comes
  * @param maxStreamPullInterval
  *   zio-kafka stops the whole consumer when a partition has records waiting but its stream asks
  *   for none of them for this long. The stream asks once per chunk, so this must be longer than
  *   processing `maxPollRecords` records takes, with every retry. zio-kafka's default is
  *   `maxPollInterval`, which a chunk of failing records can exceed
  * @param sessionTimeout
  *   how long the group coordinator waits for a heartbeat before it removes this member
  * @param commitEvery
  *   commit after this many processed records, or after `commitWithin`, whichever comes first
  * @param retry
  *   retries for a failing handler, per record
  * @param deadLetterTopic
  *   where records go when they cannot be decoded or the handler gives up on them. Without one,
  *   such a record stops the consumer, so it is never skipped silently
  * @param shutdownTimeout
  *   how long a graceful shutdown waits for in-flight records before it gives up
  */
final case class ConsumerConfig(
    connection: KafkaConnection,
    groupId: String,
    topics: NonEmptyChunk[String],
    groupInstanceId: Option[String] = None,
    autoOffsetReset: AutoOffsetStrategy = AutoOffsetStrategy.Earliest,
    readCommitted: Boolean = true,
    maxPollRecords: Int = 100,
    maxPollInterval: Duration = 5.minutes,
    revokeTimeout: Duration = 15.seconds,
    maxStreamPullInterval: Duration = 30.minutes,
    sessionTimeout: Duration = 45.seconds,
    commitEvery: Int = 500,
    commitWithin: Duration = 5.seconds,
    retry: RetryPolicy = RetryPolicy(),
    deadLetterTopic: Option[String] = None,
    shutdownTimeout: Duration = 30.seconds,
    extraProperties: Map[String, String] = Map.empty
)

/**
  * What a handler fails with. The handler knows whether trying again can help, so it says so
  * instead of leaving the consumer to guess from the exception.
  */
enum HandlerError(val reason: Throwable) {

  /**
    * May succeed later, e.g. a timeout. Retried by the consumer's [[RetryPolicy]].
    */
  case Retryable(override val reason: Throwable) extends HandlerError(reason)

  /**
    * Fails the same way every time, e.g. an invalid order. Given up on immediately.
    */
  case Permanent(override val reason: Throwable) extends HandlerError(reason)

}

/**
  * Why the consumer stopped by itself.
  */
enum ConsumerError(message: String, cause: Throwable) extends Exception(message, cause) {

  /**
    * A record could not be processed and there is no dead-letter topic to send it to.
    */
  case RecordRejected(
      topic: String,
      partition: Int,
      offset: Long,
      attempts: Int,
      reason: Throwable
  ) extends ConsumerError(
        s"Giving up on $topic-$partition@$offset after $attempts attempt(s)",
        reason
      )

  /**
    * A record could not be written to the dead-letter topic. Its offset is not committed.
    */
  case DeadLetterNotSent(deadLetterTopic: String, reason: Throwable)
      extends ConsumerError(s"Could not write a record to $deadLetterTopic", reason)

  /**
    * Subscribing, fetching or committing failed.
    */
  case KafkaFailed(reason: Throwable) extends ConsumerError("The Kafka consumer failed", reason)

}

/**
  * At-least-once consumer.
  *
  *   - Each assigned partition is processed by its own stream, so records of one partition are
  *     handled in order, one at a time, while partitions run in parallel.
  *   - An offset is committed only after its record was handled or dead-lettered. Commits are
  *     batched (`commitEvery` / `commitWithin`).
  *   - The consumer reads raw bytes and decodes them itself, so a record that cannot be decoded
  *     reaches the dead-letter topic unchanged instead of failing the stream.
  *   - On interruption (e.g. SIGTERM through `ZIOApp`), it stops fetching, finishes the records
  *     already handed to a stream, commits their offsets and only then leaves the group.
  *
  * At-least-once means a record can be handled more than once: after a crash, or after a rebalance
  * that moves a partition before its last offsets were committed. Make the handler idempotent, for
  * example by keying writes on topic, partition and offset or on a business id.
  */
final class EventConsumer[K, V] private (
    config: ConsumerConfig,
    keyDeserializer: Deserializer[Any, K],
    valueDeserializer: Deserializer[Any, V],
    deadLetters: Option[(String, Producer)]
) {

  import EventConsumer.*

  /**
    * Consumes until interrupted or until a record fails without a dead-letter topic.
    *
    * A defect in the handler (a thrown exception, a bug) is treated as [[HandlerError.Permanent]]:
    * it costs one record, not the consumer.
    */
  def run[R](
      handler: ConsumerRecord[K, V] => ZIO[R, HandlerError, Unit]
  ): ZIO[R, ConsumerError, Unit] =
    ZIO.scoped[R] {
      Consumer.make(settings(config)).mapError(ConsumerError.KafkaFailed(_)).flatMap { consumer =>
        // forkScoped, not fork: ZIO interrupts the children of an interrupted fiber at once, which
        // would cut off the records in progress. The scope ends only after stopGracefully.
        ZIO.uninterruptibleMask { restore =>
          restore(consume(consumer, handler)).forkScoped.flatMap { fiber =>
            restore(fiber.join).onInterrupt(stopGracefully(consumer, fiber))
          }
        }
      }
    } @@ LogContext.kv("groupId" -> config.groupId)

  private def consume[R](
      consumer: Consumer,
      handler: ConsumerRecord[K, V] => ZIO[R, HandlerError, Unit]
  ): ZIO[R, ConsumerError, Unit] =
    consumer
      .partitionedStream(
        Subscription.Topics(config.topics.toSet),
        Serde.byteArray,
        Serde.byteArray
      )
      .flatMapPar(Int.MaxValue) { (_, records) =>
        records.mapZIO(record => process(record, handler).as(record.offset))
      }
      .aggregateAsyncWithin(offsetBatches(config.commitEvery), Schedule.fixed(config.commitWithin))
      .mapZIO(_.commitOrRetry(commitRetry))
      .runDrain
      .mapError {
        case error: ConsumerError => error
        case error                => ConsumerError.KafkaFailed(error)
      }

  // stopConsumption ends the streams once the records already fetched are processed; the last
  // offsets are then committed before the consumer is closed.
  private def stopGracefully(
      consumer: Consumer,
      fiber: Fiber[ConsumerError, Unit]
  ): UIO[Unit] =
    ZIO.logInfo("Stopping the consumer") *>
      consumer.stopConsumption *>
      // This runs as a finalizer, where nothing can be interrupted unless it says so, and a
      // timeout has to interrupt what it waits for.
      fiber.await.interruptible.timeout(config.shutdownTimeout).flatMap {
        case Some(Exit.Success(_))     => ZIO.logInfo("Consumer stopped")
        case Some(Exit.Failure(cause)) => ZIO.logErrorCause("Consumer failed while stopping", cause)
        case None                      =>
          ZIO.logWarning("In-flight records not finished in time; they will be redelivered") @@
            LogContext.kv("timeout" -> config.shutdownTimeout.render) *>
            fiber.interrupt.unit
      }

  private def process[R](
      raw: CommittableRecord[Array[Byte], Array[Byte]],
      handler: ConsumerRecord[K, V] => ZIO[R, HandlerError, Unit]
  ): ZIO[R, ConsumerError, Unit] =
    decode(raw).foldZIO(
      // Decoding is deterministic, so retrying cannot help.
      error => deadLetter(raw.record, DeadLetterStage.Decode, error, attempts = 1),
      record =>
        handle(record, handler).catchAll { (error, attempts) =>
          deadLetter(raw.record, DeadLetterStage.Handler, error.reason, attempts)
        }
    ) @@ LogContext.kv(
      "topic"     -> raw.record.topic,
      "partition" -> raw.partition,
      "offset"    -> raw.offset.offset
    )

  private def decode(
      raw: CommittableRecord[Array[Byte], Array[Byte]]
  ): Task[ConsumerRecord[K, V]] =
    raw
      .deserializeWith(keyDeserializer, valueDeserializer)
      .map(_.record)
      .catchAllDefect(ZIO.fail(_))

  /**
    * Runs the handler with its retries. On giving up, fails with the last error and the number of
    * attempts made.
    */
  private def handle[R](
      record: ConsumerRecord[K, V],
      handler: ConsumerRecord[K, V] => ZIO[R, HandlerError, Unit]
  ): ZIO[R, (HandlerError, Int), Unit] =
    Ref.make(0).flatMap { attempts =>
      val attempt = attempts.update(_ + 1) *>
        ZIO
          .suspendSucceed(handler(record))
          .catchAllDefect(defect => ZIO.fail(HandlerError.Permanent(defect)))
      attempt
        .retry(retrySchedule)
        .catchAll(error => attempts.get.flatMap(count => ZIO.fail(error -> count)))
    }

  private val retrySchedule: Schedule[Any, HandlerError, Any] =
    (Schedule.identity[HandlerError] && config.retry.schedule)
      .whileInput[HandlerError] {
        case HandlerError.Retryable(_) => true
        case HandlerError.Permanent(_) => false
      }
      .onDecision {
        case (_, (error, retry), Schedule.Decision.Continue(_)) =>
          ZIO.logWarningCause("Handler failed, trying again", Cause.fail(error.reason)) @@
            LogContext.kv("retry" -> retry, "maxRetries" -> config.retry.maxRetries)
        case _ => ZIO.unit
      }

  private def deadLetter(
      raw: ConsumerRecord[Array[Byte], Array[Byte]],
      stage: DeadLetterStage,
      error: Throwable,
      attempts: Int
  ): IO[ConsumerError, Unit] =
    deadLetters match {
      case Some((topic, producer)) =>
        val reason = DeadLetter(
          raw.topic,
          raw.partition,
          raw.offset,
          // Kafka uses -1 for a record without a timestamp.
          Option.when(raw.timestamp >= 0)(raw.timestamp),
          config.groupId,
          stage,
          attempts,
          error
        )
        val headers = RecordHeaders(raw.headers)
        reason.headers.foreach((key, value) => headers.add(key, value))
        val record =
          ProducerRecord[Array[Byte], Array[Byte]](topic, null, raw.key, raw.value, headers)
        ZIO.logErrorCause("Sending a record to the dead-letter topic", Cause.fail(error)) @@
          LogContext.kv("deadLetterTopic" -> topic, "stage" -> stage, "attempts" -> attempts) *>
          // Waits for the acknowledgement: the source offset is committed right after this.
          producer.produce(record).mapError(ConsumerError.DeadLetterNotSent(topic, _)).unit
      case None =>
        ZIO.fail(
          ConsumerError.RecordRejected(raw.topic, raw.partition, raw.offset, attempts, error)
        )
    }

}

object EventConsumer {

  private val commitTimeout: Duration = 15.seconds

  // Commits fail for a short time during a rebalance or a coordinator change. Only errors Kafka
  // calls retriable are retried (see OffsetBatch.commitOrRetry).
  private val commitRetry: Schedule[Any, Any, Any] =
    (Schedule.exponential(200.millis) || Schedule.spaced(2.seconds)).jittered && Schedule.recurs(5)

  private def offsetBatches(size: Int): ZSink[Any, Nothing, Offset, Offset, OffsetBatch] =
    ZSink.foldUntil(OffsetBatch.empty, size.toLong)(_.add(_))

  /**
    * Builds the consumer. With a dead-letter topic it also opens a producer, which is closed when
    * the scope ends.
    *
    * @param producer
    *   settings of the dead-letter producer. By default it uses the consumer's connection
    */
  def make[K, V](
      config: ConsumerConfig,
      keyDeserializer: Deserializer[Any, K],
      valueDeserializer: Deserializer[Any, V],
      producer: Option[ProducerConfig] = None
  ): RIO[Scope, EventConsumer[K, V]] =
    ZIO
      .foreach(config.deadLetterTopic) { topic =>
        val producerConfig = producer.getOrElse(
          ProducerConfig(config.connection.copy(clientId = s"${config.connection.clientId}-dlq"))
        )
        Producer.make(EventProducer.settings(producerConfig)).map(topic -> _)
      }
      .map(EventConsumer(config, keyDeserializer, valueDeserializer, _))

  // Asks for the tag of the whole type: building it from `K: Tag, V: Tag` here fails to compile
  // with -Xcheck-macros.
  def layer[K, V](
      keyDeserializer: Deserializer[Any, K],
      valueDeserializer: Deserializer[Any, V]
  )(using Tag[EventConsumer[K, V]]): RLayer[ConsumerConfig, EventConsumer[K, V]] =
    ZLayer.scoped(ZIO.serviceWithZIO[ConsumerConfig](make(_, keyDeserializer, valueDeserializer)))

  def settings(config: ConsumerConfig): ConsumerSettings = {
    val base = ConsumerSettings()
      .withProperties(config.connection.properties)
      .withProperty(
        KafkaConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
        config.connection.bootstrapServers
      )
      .withClientId(config.connection.clientId)
      .withGroupId(config.groupId)
      .withOffsetRetrieval(OffsetRetrieval.Auto(config.autoOffsetReset))
      .withReadCommitted(config.readCommitted)
      .withMaxPollRecords(config.maxPollRecords)
      .withMaxPollInterval(config.maxPollInterval)
      .withMaxStreamPullInterval(config.maxStreamPullInterval)
      .withProperty(
        KafkaConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,
        config.sessionTimeout.toMillis.toString
      )
      // Hold a rebalance until the records in progress on revoked partitions are processed and
      // committed, so the next consumer does not process them again.
      .withRebalanceSafeCommits(true)
      // zio-kafka keeps commitTimeout of this for the last commit. Its default for the whole is 3/5
      // of maxPollInterval: 3 minutes, longer than an orchestrator waits for a shutdown.
      .withCommitTimeout(commitTimeout)
      .withMaxRebalanceDuration(config.revokeTimeout + commitTimeout)
      // Incremental rebalancing: only the partitions that move are revoked, the others keep
      // being processed through the rebalance. Safe commits would otherwise select the range
      // assignor, which revokes everything. (Only a transactional producer needs that.)
      .withProperty(
        KafkaConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
        classOf[CooperativeStickyAssignor].getName
      )
      .withProperties(config.extraProperties)
    config.groupInstanceId.fold(base)(base.withGroupInstanceId)
  }

}
