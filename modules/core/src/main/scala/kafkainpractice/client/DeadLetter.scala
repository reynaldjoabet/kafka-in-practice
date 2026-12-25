package kafkainpractice.client

import java.nio.charset.StandardCharsets.UTF_8

/**
  * The step at which a record failed.
  */
enum DeadLetterStage derives CanEqual {
  case Decode, Handler
}

/**
  * Why a record was dead-lettered and where it came from.
  *
  * @param timestamp
  *   the record's timestamp in epoch milliseconds, if it has one
  */
final case class DeadLetter(
    topic: String,
    partition: Int,
    offset: Long,
    timestamp: Option[Long],
    consumerGroup: String,
    stage: DeadLetterStage,
    attempts: Int,
    error: Throwable
) {

  /**
    * The headers to add to the dead-lettered record. Both consumers use them, so their dead-letter
    * topics can be read and replayed by the same tools.
    */
  def headers: List[(String, Array[Byte])] =
    (List(
      DeadLetterHeaders.Topic          -> topic,
      DeadLetterHeaders.Partition      -> partition.toString,
      DeadLetterHeaders.Offset         -> offset.toString,
      DeadLetterHeaders.ConsumerGroup  -> consumerGroup,
      DeadLetterHeaders.Stage          -> stage.toString,
      DeadLetterHeaders.Attempts       -> attempts.toString,
      DeadLetterHeaders.ExceptionClass -> error.getClass.getName,
      DeadLetterHeaders.ExceptionMsg   -> Option(error.getMessage).getOrElse("")
    ) ++ timestamp.map(millis => DeadLetterHeaders.Timestamp -> millis.toString))
      .map((key, value) => key -> value.getBytes(UTF_8))

}

/**
  * Headers added to a dead-lettered record. The original key, value and headers are kept byte for
  * byte, so the record can be inspected or replayed to the source topic.
  */
object DeadLetterHeaders {

  val Topic          = "dlq.original.topic"
  val Partition      = "dlq.original.partition"
  val Offset         = "dlq.original.offset"
  val Timestamp      = "dlq.original.timestamp"
  val ConsumerGroup  = "dlq.consumer.group"
  val Stage          = "dlq.failure.stage"
  val Attempts       = "dlq.failure.attempts"
  val ExceptionClass = "dlq.exception.class"
  val ExceptionMsg   = "dlq.exception.message"

}
