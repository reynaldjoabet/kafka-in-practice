package kafkainpractice.client

import scala.concurrent.duration.DurationInt as ScalaDurationInt

import zio.*
import zio.test.*

object RetrySyntaxSpec extends ZIOSpecDefault {

  private val policy = RetryPolicy(
    maxRetries = 3,
    initialBackoff = ScalaDurationInt(100).millis,
    maxBackoff = ScalaDurationInt(300).millis
  )

  def spec = suite("RetryPolicy.schedule")(
    test("retries maxRetries times and waits no longer than the caps together") {
      for {
        attempts <- Ref.make(0)
        fiber    <- (attempts.update(_ + 1) *> ZIO.fail("down")).retry(policy.schedule).either.fork
        // 100 + 200 + 300 ms
        _      <- TestClock.adjust(600.millis)
        result <- fiber.join
        n      <- attempts.get
      } yield assertTrue(result == Left("down"), n == 4)
    },
    test("the jitter spreads the first retry between zero and its cap") {
      for {
        delays <- ZIO.foreach(1 to 200)(_ =>
                    policy.schedule.delays.run(java.time.OffsetDateTime.MIN, List(()))
                  )
      } yield assertTrue(
        delays.flatten.forall(_ <= 100.millis),
        delays.flatten.toSet.size > 100
      )
    }
  )

}
