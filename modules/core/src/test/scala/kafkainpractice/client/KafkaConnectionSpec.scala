package kafkainpractice.client

class KafkaConnectionSpec extends munit.FunSuite {

  test("printing a connection shows which security settings are set, but not their values") {
    val printed = KafkaConnection(
      "broker:9092",
      clientId = "billing",
      security = Map("sasl.jaas.config" -> "password=\"hunter2\"")
    ).toString
    assert(printed.contains("sasl.jaas.config"), printed)
    assert(!printed.contains("hunter2"), printed)
  }

}
