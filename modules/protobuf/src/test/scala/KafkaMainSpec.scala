import cats.effect.IO

class KafkaMainSpec extends munit.CatsEffectSuite {

  private val product = KplerProduct(42, "Coffee")

  test("enrich a product using its id and preserve alias order") {
    KafkaMain
      .productToProductWithAliases(id => IO.pure(List(s"item-$id", "café")))(product)
      .assertEquals(KplerProductWithAliases(42, "Coffee", List("item-42", "café")))
  }

  test("propagate lookup failures before publishing") {
    val failure = new RuntimeException("lookup failed")
    KafkaMain
      .productToProductWithAliases(_ => IO.raiseError(failure))(product)
      .attempt
      .assertEquals(Left(failure))
  }

}
