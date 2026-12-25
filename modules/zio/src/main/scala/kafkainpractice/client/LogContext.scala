package kafkainpractice.client

import zio.*

/**
  * Details of a log message as key/value annotations, so the message itself stays constant and logs
  * can be searched and grouped.
  */
object LogContext {

  def kv(pairs: (String, Any)*): ZIOAspect[Nothing, Any, Nothing, Any, Nothing, Any] =
    ZIOAspect.annotated(pairs.map((key, value) => key -> value.toString)*)

}
