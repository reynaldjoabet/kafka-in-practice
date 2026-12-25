package kafkainpractice.client

import scala.concurrent.duration.*

import cats.effect.kernel.Ref
import cats.effect.std.Random
import cats.effect.IO

import munit.CatsEffectSuite

class RetrySyntaxSpec extends CatsEffectSuite {

  test("retries until the action succeeds") {
    val policy = RetryPolicy(maxRetries = 5, initialBackoff = 1.milli, maxBackoff = 2.millis)
    for {
      given Random[IO] <- Random.scalaUtilRandom[IO]
      calls            <- Ref[IO].of(0)
      action            =
        calls.updateAndGet(_ + 1).flatMap(n => IO.raiseWhen(n < 3)(Exception(s"fail $n")))
      result <- policy.retry(action, _ => true, (_, _) => IO.unit)
      n      <- calls.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(n, 3)
    }
  }

  test("gives up after maxRetries and reports the number of attempts") {
    val policy = RetryPolicy(maxRetries = 2, initialBackoff = 1.milli, maxBackoff = 2.millis)
    for {
      given Random[IO] <- Random.scalaUtilRandom[IO]
      result           <-
        policy.retry(IO.raiseError[Unit](Exception("boom")), _ => true, (_, _) => IO.unit)
    } yield assertEquals(
      result.left.map { case (e, attempts) => (e.getMessage, attempts) },
      Left(("boom", 3))
    )
  }

  test("does not retry errors the predicate rejects") {
    val policy = RetryPolicy(maxRetries = 5, initialBackoff = 1.milli, maxBackoff = 2.millis)
    for {
      given Random[IO] <- Random.scalaUtilRandom[IO]
      result           <- policy.retry(
                  IO.raiseError[Unit](IllegalArgumentException()),
                  _ => false,
                  (_, _) => IO.unit
                )
    } yield assertEquals(result.left.map(_._2), Left(1))
  }

}
