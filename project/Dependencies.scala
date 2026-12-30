import sbt._

object Dependencies {

  private object Versions {

    val kafka           = "4.4.0"
    val fs2Kafka        = "4.3.0"
    val jackson         = "3.3.1"
    val log4cats        = "2.8.0"
    val logback         = "1.6.10"
    val munit           = "1.3.7"
    val munitCatsEffect = "2.2.1"
    val fs2KafkaOtel4s  = "0.4.0"
    val otel4s          = "1.3.0"
    // The OpenTelemetry Java SDK. All io.opentelemetry artifacts must share one version.
    val openTelemetry = "1.69.1"
    // Test only: needed by the Kafka test kit's TLS helpers.
    val bouncyCastle    = "1.87"
    val zio             = "2.1.28"
    val zioKafka        = "4.2.0"
    val zioLoggingSlf4j = "2.5.5"

  }

  // Named explicitly so that both modules use the same client as the test cluster.
  private val kafkaClients = "org.apache.kafka" % "kafka-clients" % Versions.kafka

  private val logback = "ch.qos.logback" % "logback-classic" % Versions.logback

  private val munit = "org.scalameta" %% "munit" % Versions.munit % Test

  val fs2Kafka = Seq(
    kafkaClients,
    "org.typelevel" %% "fs2-kafka" % Versions.fs2Kafka
  )

  val protobuf = Seq(
    "com.github.fd4s"      %% "fs2-kafka-vulcan"     % "3.6.0",
    "com.github.fd4s"      %% "vulcan-generic"       % "1.11.1",
    "com.thesamet.scalapb" %% "scalapb-runtime-grpc" % scalapb.compiler.Version.scalapbVersion,
    "com.thesamet.scalapb" %% "scalapb-runtime"      % scalapb.compiler.Version.scalapbVersion % "protobuf"
  )

  val zioKafka = Seq(
    kafkaClients,
    "dev.zio" %% "zio"         % Versions.zio,
    "dev.zio" %% "zio-streams" % Versions.zio,
    "dev.zio" %% "zio-kafka"   % Versions.zioKafka
  )

  val json = Seq(
    "tools.jackson.core" % "jackson-databind" % Versions.jackson
  )

  val catsLogging = Seq(
    "org.typelevel" %% "log4cats-slf4j" % Versions.log4cats,
    logback
  )

  val zioLogging = Seq(
    "dev.zio" %% "zio-logging-slf4j2" % Versions.zioLoggingSlf4j,
    logback
  )

  // Tracing: OpenTelemetry spans for fs2-kafka producers and consumers (fs2-kafka-otel4s), the
  // otel4s backend on the OpenTelemetry Java SDK, and the OTLP exporter the SDK is auto-configured
  // with (OTEL_* environment variables). The testkit keeps spans in memory for assertions.
  val tracing = Seq(
    "io.github.irevive" %% "fs2-kafka-otel4s-trace"                    % Versions.fs2KafkaOtel4s,
    "org.typelevel"     %% "otel4s-oteljava"                           % Versions.otel4s,
    "io.opentelemetry"   % "opentelemetry-sdk-extension-autoconfigure" % Versions.openTelemetry,
    "io.opentelemetry"   % "opentelemetry-exporter-otlp"               % Versions.openTelemetry,
    "org.typelevel"     %% "otel4s-oteljava-testkit"                   % Versions.otel4s % Test
  )

  val testing = Seq(munit)

  val catsTesting = Seq(
    munit,
    "org.typelevel" %% "munit-cats-effect" % Versions.munitCatsEffect % Test
  )

  val zioTesting = Seq(
    "dev.zio" %% "zio-test"     % Versions.zio % Test,
    "dev.zio" %% "zio-test-sbt" % Versions.zio % Test
  )

  // An in-JVM KRaft cluster (the one Kafka's own integration tests use), so the client tests
  // run against a real broker without Docker. It needs helpers from the kafka-clients test
  // fixtures (org.apache.kafka.test.TestUtils), which in turn need Bouncy Castle.
  val kafkaTestKit = Seq(
    "org.apache.kafka"  % "kafka-test-common-runtime" % Versions.kafka        % Test,
    ("org.apache.kafka" % "kafka-clients"             % Versions.kafka        % Test).classifier("test-fixtures"),
    "org.bouncycastle"  % "bcpkix-jdk18on"            % Versions.bouncyCastle % Test
  )

}
