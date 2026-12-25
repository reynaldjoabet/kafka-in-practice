package kafkainpractice.client

import zio.*

/**
  * Reads a [[KafkaConnection]] from the application's configuration, by default environment
  * variables:
  *
  *   - `KAFKA_BOOTSTRAP_SERVERS`: required
  *   - `KAFKA_CLIENT_RACK`
  *   - `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_JAAS_CONFIG`
  *   - `KAFKA_SSL_TRUSTSTORE_TYPE`, `KAFKA_SSL_TRUSTSTORE_LOCATION`
  *
  * A variable that is not set leaves Kafka's own default in place.
  */
object KafkaConnectionConfig {

  def config(clientId: String): Config[KafkaConnection] =
    (Config.string("KAFKA_BOOTSTRAP_SERVERS") ++
      Config.string("KAFKA_CLIENT_RACK").optional ++
      security).map { (bootstrapServers, clientRack, security) =>
      KafkaConnection(bootstrapServers, clientId, clientRack, security)
    }

  def layer(clientId: String): Layer[Config.Error, KafkaConnection] =
    ZLayer.fromZIO(ZIO.config(config(clientId)))

  private def security: Config[Map[String, String]] =
    (Config.string("KAFKA_SECURITY_PROTOCOL").optional ++
      Config.string("KAFKA_SASL_MECHANISM").optional ++
      // Contains the password.
      Config.secret("KAFKA_SASL_JAAS_CONFIG").optional ++
      Config.string("KAFKA_SSL_TRUSTSTORE_TYPE").optional ++
      Config.string("KAFKA_SSL_TRUSTSTORE_LOCATION").optional).map {
      (protocol, mechanism, jaasConfig, truststoreType, truststoreLocation) =>
        List(
          "security.protocol"       -> protocol,
          "sasl.mechanism"          -> mechanism,
          "sasl.jaas.config"        -> jaasConfig.map(_.value.mkString),
          "ssl.truststore.type"     -> truststoreType,
          "ssl.truststore.location" -> truststoreLocation
        ).collect { case (key, Some(value)) => key -> value }.toMap
    }

}
