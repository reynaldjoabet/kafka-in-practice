package kafkainpractice.client

import zio.*

extension (policy: RetryPolicy) {

  /**
    * The policy as a ZIO schedule. Its output is the number of the retry that comes next, starting
    * at 1.
    */
  def schedule: Schedule[Any, Any, Long] =
    Schedule
      .recurs(policy.maxRetries)
      .map(_ + 1)
      .addDelayZIO { retry =>
        val cap = policy.backoffCap(retry.toInt)
        Random.nextLongBounded(cap.toNanos + 1).map(Duration.fromNanos)
      }

}
