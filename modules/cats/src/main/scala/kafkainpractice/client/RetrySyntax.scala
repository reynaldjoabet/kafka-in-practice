package kafkainpractice.client

import scala.concurrent.duration.*

import cats.effect.std.Random
import cats.effect.Temporal
import cats.syntax.all.*

extension (policy: RetryPolicy) {

  /**
    * Runs `fa`, retrying failures that `retryable` accepts. Calls `onRetry` with the attempt number
    * and error before each wait. On giving up, raises the last error together with the number of
    * attempts made.
    */
  def retry[F[_]: {Temporal, Random}, A](
      fa: F[A],
      retryable: Throwable => Boolean,
      onRetry: (Int, Throwable) => F[Unit]
  ): F[Either[(Throwable, Int), A]] = {
    def go(attempt: Int): F[Either[(Throwable, Int), A]] =
      fa.attempt.flatMap {
        case Right(a)                                                => a.asRight.pure
        case Left(e) if attempt <= policy.maxRetries && retryable(e) =>
          val cap = policy.backoffCap(attempt)
          onRetry(attempt, e) >>
            Random[F].betweenLong(0L, cap.toNanos + 1).flatMap(n => Temporal[F].sleep(n.nanos)) >>
            go(attempt + 1)
        case Left(e) => (e, attempt).asLeft.pure
      }
    go(1)
  }

}
