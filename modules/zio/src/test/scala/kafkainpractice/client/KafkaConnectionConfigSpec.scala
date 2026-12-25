package kafkainpractice.client

import zio.*
import zio.test.*

object KafkaConnectionConfigSpec extends ZIOSpecDefault {

  private def load(settings: (String, String)*) =
    ConfigProvider.fromMap(settings.toMap).load(KafkaConnectionConfig.config("billing"))

  def spec = suite("KafkaConnectionConfig")(
    test("reads the security settings under Kafka's own names") {
      load(
        "KAFKA_BOOTSTRAP_SERVERS" -> "broker-1:9093",
        "KAFKA_SECURITY_PROTOCOL" -> "SASL_SSL",
        "KAFKA_SASL_JAAS_CONFIG"  -> "login required;"
      ).map { connection =>
        assertTrue(
          connection.bootstrapServers == "broker-1:9093",
          connection.security == Map(
            "security.protocol" -> "SASL_SSL",
            "sasl.jaas.config"  -> "login required;"
          )
        )
      }
    },
    test("fails without bootstrap servers instead of assuming some") {
      load("KAFKA_SECURITY_PROTOCOL" -> "SASL_SSL").either.map(r => assertTrue(r.isLeft))
    }
  )

}
