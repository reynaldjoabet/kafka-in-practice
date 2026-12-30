ThisBuild / scalaVersion := "3.9.0"
ThisBuild / version      := "0.1.0-SNAPSHOT"

ThisBuild / scalacOptions := Seq(
  "-encoding",
  "UTF-8",
  "-no-indent",
  "-deprecation",
  "-feature",
  "-unchecked",
  // "-Werror",
  // "-Wunused:all",
  "-Wvalue-discard",
  "-Wnonunit-statement",
  "-language:strictEquality",
  "-Xcheck-macros",
  "-Xmax-inlines:64"
)

lazy val root = (project in file("."))
  .aggregate(core, cats, zio, protobuf)
  .settings(
    name           := "kafka-in-practice",
    publish / skip := true
  )

// What both clients share, without an effect library: connection settings, retry policy,
// dead-letter headers. Its tests hold the in-JVM Kafka cluster the other modules test against.
lazy val core = (project in file("modules/core"))
  .settings(
    name                 := "kafka-in-practice-core",
    libraryDependencies ++= Dependencies.testing ++ Dependencies.kafkaTestKit,
    forkedTests
  )

// Producer, consumer and examples on cats-effect and fs2-kafka, with OpenTelemetry tracing.
lazy val cats = (project in file("modules/cats"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(
    name                 := "kafka-in-practice-cats",
    libraryDependencies ++=
      Dependencies.fs2Kafka ++
        Dependencies.json ++
        Dependencies.catsLogging ++
        Dependencies.tracing ++
        Dependencies.catsTesting,
    forkedTests
  )

// The same producer, consumer and examples on ZIO and zio-kafka. The class names and the package
// are those of the cats module on purpose: an application depends on one of the two, never both.
lazy val zio = (project in file("modules/zio"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(
    name                 := "kafka-in-practice-zio",
    libraryDependencies ++=
      Dependencies.zioKafka ++ Dependencies.zioLogging ++ Dependencies.zioTesting,
    forkedTests,
    // The examples have no default address, so nothing in the code points at a local broker.
    // An example started from sbt gets one here.
    run / fork    := true,
    run / envVars := Map("KAFKA_BOOTSTRAP_SERVERS" -> "localhost:9092") ++
      sys.env.filter((name, _) => name.startsWith("KAFKA_"))
  )

// The test broker runs inside the test JVM; fork so it gets its own heap and is torn down with
// the forked JVM.
lazy val forkedTests = Seq(Test / fork := true)

semanticdbEnabled := true

lazy val sbtForkSettings = Seq(
  fork                := true,
  run / baseDirectory := (ThisBuild / baseDirectory).value,
  run / envVars       := sys.env,
  run / javaOptions  ++= sys.props.collect {
    case (key, value) if key.startsWith("env.") => s"-D$key=$value"
  }.toSeq
)

lazy val protobuf = (project in file("modules/protobuf"))
  .settings(
    name := "kafka-in-practice-protobuf",
    // ScalaPB compares generated messages with default instances without CanEqual evidence.
    scalacOptions        -= "-language:strictEquality",
    scalacOptions        += "-Wconf:src=.*/src_managed/main/scalapb/.*:s",
    resolvers            += "Confluent".at("https://packages.confluent.io/maven/"),
    Compile / PB.targets := Seq(scalapb.gen() -> (Compile / sourceManaged).value / "scalapb"),
    libraryDependencies ++= Dependencies.protobuf ++ Dependencies.catsLogging ++ Dependencies.catsTesting
  )
