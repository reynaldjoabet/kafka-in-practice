package kafkainpractice.client

import scala.concurrent.duration.*

class RetryPolicySpec extends munit.FunSuite {

  test("backoff doubles from the initial value and stops at the maximum") {
    val policy = RetryPolicy(maxRetries = 100, initialBackoff = 100.millis, maxBackoff = 1.second)
    assertEquals(
      (1 to 6).map(policy.backoffCap).toList,
      List(100.millis, 200.millis, 400.millis, 800.millis, 1.second, 1.second)
    )
  }

  test("backoff does not overflow for very high attempt numbers") {
    val policy = RetryPolicy(maxRetries = Int.MaxValue, initialBackoff = 1.day, maxBackoff = 7.days)
    assertEquals(policy.backoffCap(10_000), 7.days)
  }

}
