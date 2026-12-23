name := "pekko-tutorial"

version := "1.0"

scalaVersion := "3.9.0"

val pekkoVersion = "2.0.0"
val pekkoHTTPVersion = "2.0.1"
val pekkoConnectorVersion = "2.0.0"
val pekkoConnectorKafkaVersion = "2.0.0"

val kafkaVersion = "4.4.0"
val artemisVersion = "2.57.0"
val testContainersVersion = "1.21.4"
val keycloakVersion = "26.3.2"
val keycloakClientVersion = "26.0.13"
val sttpVersion = "3.11.0"
val influxdbVersion = "7.1.0"
val awsClientVersion = "2.47.4"
val gatlingVersion = "3.17.0"
val circeVersion = "0.14.17"

val langchain4jVersion = "1.25.0"
val langchain4jEmbeddingsVersion = "1.23.0-beta33"
val mcpSdkVersion = "2.0.0"
val doclingJavaVersion = "0.5.1"

libraryDependencies ++= Seq(
  "org.scala-lang.modules" %% "scala-parallel-collections" % "1.3.0",

  "org.apache.pekko" %% "pekko-stream" % pekkoVersion,
  "org.apache.pekko" %% "pekko-stream-typed" % pekkoVersion,
  "org.apache.pekko" %% "pekko-actor" % pekkoVersion,
  "org.apache.pekko" %% "pekko-actor-typed" % pekkoVersion,
  "org.apache.pekko" %% "pekko-slf4j" % pekkoVersion,
  // Allows a gRPC client to switch between discovering services via DNS
  // Doc: https://pekko.apache.org/docs/pekko-grpc/current/client/configuration.html
  "org.apache.pekko" %% "pekko-discovery" % pekkoVersion,

  "org.apache.pekko" %% "pekko-http" % pekkoHTTPVersion,
  // JSON (un)marshalling support for pekko-http
  "org.apache.pekko" %% "pekko-http-spray-json" % pekkoHTTPVersion,
  "org.apache.pekko" %% "pekko-http-xml" % pekkoHTTPVersion,

  "io.circe" %% "circe-core" % circeVersion,
  "io.circe" %% "circe-generic" % circeVersion,
  "io.circe" %% "circe-parser" % circeVersion,

  // sttp wraps around pekko-http to allow for concise clients
  "com.softwaremill.sttp.client3" %% "core" % sttpVersion,
  "com.softwaremill.sttp.client3" %% "pekko-http-backend" % sttpVersion,

  "org.apache.pekko" %% "pekko-connectors-jakartams" % pekkoConnectorVersion,
  "jakarta.jms" % "jakarta.jms-api" % "3.1.0",
  "jakarta.xml.bind" % "jakarta.xml.bind-api" % "4.0.6",
  "jakarta.annotation" % "jakarta.annotation-api" % "3.0.0",
  "org.apache.activemq" % "artemis-jakarta-server" % artemisVersion,
  "org.apache.activemq" % "artemis-jakarta-client" % artemisVersion,

  "org.bouncycastle" % "bcprov-jdk18on" % "1.87",

  "org.apache.pekko" %% "pekko-connectors-kafka" % pekkoConnectorKafkaVersion,
  // Kafka does not publish its Scala module for Scala 3.
  ("org.apache.kafka" %% "kafka" % kafkaVersion)
    .cross(CrossVersion.for3Use2_13),
  "org.apache.kafka" % "kafka-streams" % kafkaVersion,
  "io.github.embeddedkafka" %% "embedded-kafka" % kafkaVersion,

  "org.apache.pekko" %% "pekko-connectors-sse" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-file" % pekkoConnectorVersion,
  // Pin latest sshj lib to get more robust behaviour on "large" data sets in SftpEcho
  "com.hierynomus" % "sshj" % "0.50.0",
  "org.apache.pekko" %% "pekko-connectors-xml" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-ftp" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-elasticsearch" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-mqtt-streaming" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-mqtt" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-amqp" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-slick" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-csv" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-s3" % pekkoConnectorVersion,
  "org.apache.pekko" %% "pekko-connectors-dynamodb" % pekkoConnectorVersion,

  "org.apache.pekko" %% "pekko-connectors-kinesis" % pekkoConnectorVersion,
  "software.amazon.awssdk" % "kinesis" % awsClientVersion,
  "software.amazon.awssdk" % "apache-client" % awsClientVersion,

  "org.apache.pekko" %% "pekko-connectors-sqs" % pekkoConnectorVersion,
  "software.amazon.awssdk" % "sqs" % awsClientVersion,

  // InfluxDB does not publish its Scala client for Scala 3.
  ("com.influxdb" %% "influxdb-client-scala" % influxdbVersion)
    .cross(CrossVersion.for3Use2_13)
    .excludeAll(ExclusionRule(organization = "org.apache.pekko")),
  "com.influxdb" % "flux-dsl" % influxdbVersion,
  "org.influxdb" % "influxdb-java" % "2.24",

  "ca.uhn.hapi" % "hapi-base" % "2.3",
  "ca.uhn.hapi" % "hapi-structures-v23" % "2.3",
  "ca.uhn.hapi" % "hapi-structures-v24" % "2.3",
  "ca.uhn.hapi" % "hapi-structures-v25" % "2.3",
  "ca.uhn.hapi" % "hapi-structures-v281" % "2.3",

  "org.apache.tika" % "tika-core" % "3.4.0",
  "org.apache.tika" % "tika-parsers-standard-package" % "3.4.0",
  "org.apache.pdfbox" % "pdfbox" % "3.0.7",
  "org.apache.opennlp" % "opennlp-tools" % "2.5.14",
  "org.apache.httpcomponents.client5" % "httpclient5" % "5.6.6",
  "org.apache.httpcomponents.core5" % "httpcore5" % "5.5.1",
  "org.apache.httpcomponents.core5" % "httpcore5-h2" % "5.5.1",
  "commons-io" % "commons-io" % "2.20.0",
  "org.apache.commons" % "commons-lang3" % "3.22.0",
  "com.sksamuel.avro4s" %% "avro4s-core" % "5.0.15",

  "org.apache.camel" % "camel-core" % "4.24.0",
  "org.apache.camel" % "camel-seda" % "4.24.0",
  "org.apache.camel" % "camel-reactive-streams" % "4.24.0",
  "io.projectreactor" % "reactor-core" % "3.8.10",
  "io.reactivex.rxjava3" % "rxjava" % "3.1.12",

  "com.github.blemale" %% "scaffeine" % "5.3.0",
  "ch.qos.logback" % "logback-classic" % "1.5.18",
  "com.crobox.clickhouse" %% "client" % "2.0.0",
  "com.clickhouse" % "clickhouse-jdbc" % "0.9.8" % Test,

  "org.testcontainers" % "testcontainers" % testContainersVersion,
  "org.testcontainers" % "elasticsearch" % testContainersVersion,
  "org.testcontainers" % "rabbitmq" % testContainersVersion,
  "org.testcontainers" % "postgresql" % testContainersVersion,
  "org.testcontainers" % "influxdb" % testContainersVersion,
  "org.testcontainers" % "toxiproxy" % testContainersVersion,

  "org.testcontainers" % "clickhouse" % testContainersVersion,

  "org.opensearch" % "opensearch-testcontainers" % "2.1.2",
  "com.github.dasniko" % "testcontainers-keycloak" % "3.8.0",
  "eu.rekawek.toxiproxy" % "toxiproxy-java" % "2.1.7",
  "org.testcontainers" % "junit-jupiter" % testContainersVersion % Test,
  "org.junit.jupiter" % "junit-jupiter-engine" % "5.9.2" % Test,
  "org.junit.jupiter" % "junit-jupiter-api" % "5.9.2" % Test,

  "org.keycloak" % "keycloak-core" % keycloakVersion,
  "org.keycloak" % "keycloak-admin-client" % keycloakClientVersion,

  "org.postgresql" % "postgresql" % "42.7.15",
  ("io.zonky.test.postgres" % "embedded-postgres-binaries-bom" % "17.12.0" % Test).pomOnly(),
  "io.zonky.test" % "embedded-postgres" % "2.1.0" % Test,

  "org.scalatest" %% "scalatest" % "3.2.18" % Test,
  "org.apache.pekko" %% "pekko-testkit" % pekkoVersion % Test,
  "org.apache.pekko" %% "pekko-http-testkit" % pekkoHTTPVersion % Test,
  "org.assertj" % "assertj-core" % "3.25.3" % Test,
  "com.microsoft.playwright" % "playwright" % "1.66.0" % Test,

  "dev.langchain4j" % "langchain4j" % langchain4jVersion,
  "dev.langchain4j" % "langchain4j-open-ai" % langchain4jVersion,
  "dev.langchain4j" % "langchain4j-anthropic" % langchain4jVersion,
  "dev.langchain4j" % "langchain4j-cohere" % langchain4jEmbeddingsVersion,
  "dev.langchain4j" % "langchain4j-pgvector" % langchain4jEmbeddingsVersion,
  "dev.langchain4j" % "langchain4j-embeddings-bge-small-en-v15-q" % langchain4jEmbeddingsVersion,
  "dev.langchain4j" % "langchain4j-embeddings-all-minilm-l6-v2-q" % langchain4jEmbeddingsVersion,

  "io.modelcontextprotocol.sdk" % "mcp-core" % mcpSdkVersion,
  "io.modelcontextprotocol.sdk" % "mcp-json-jackson2" % mcpSdkVersion,

  "ai.docling" % "docling-serve-api" % doclingJavaVersion,
  "ai.docling" % "docling-serve-client" % doclingJavaVersion,

  // CLI output formatting
  "xyz.matthieucourt" %% "layoutz" % "0.7.0",

  // https://docs.gatling.io/reference/integrations/build-tools/sbt-plugin
  "io.gatling" % "gatling-core" % gatlingVersion,
  "io.gatling.highcharts" % "gatling-charts-highcharts" % gatlingVersion,
  "io.gatling" % "gatling-test-framework" % gatlingVersion
)

excludeDependencies += ExclusionRule("com.typesafe.scala-logging", "scala-logging_2.13")

// Pin because sbt 2 resolves the javax-era 1.3.3 via artemis-pom
dependencyOverrides += "jakarta.transaction" % "jakarta.transaction-api" % "2.0.1"
// Pin because sbt 2 otherwise resolves org.json 20231013 instead of 20250107
dependencyOverrides += "org.json" % "json" % "20261213"

resolvers += "repository.jboss.org-public" at "https://repository.jboss.org/nexus/content/groups/public"

scalacOptions += "-deprecation"
scalacOptions += "-feature"

run / fork := true

Test / parallelExecution := false

enablePlugins(GatlingPlugin)

// Generates the gRPC stubs from src/main/protobuf
// https://pekko.apache.org/docs/pekko-grpc/current/buildtools/sbt.html
enablePlugins(PekkoGrpcPlugin)

libraryDependencySchemes ++= Seq(
  "org.apache.pekko" %% "pekko-actor" % "always",
  "org.apache.pekko" %% "pekko-actor-typed" % "always",
  "org.apache.pekko" %% "pekko-stream" % "always",
  "org.apache.pekko" %% "pekko-stream-typed" % "always",
  "org.apache.pekko" %% "pekko-http" % "always",
  "org.apache.pekko" %% "pekko-http-xml" % "always",
  "org.apache.pekko" %% "pekko-http-spray-json" % "always"
)
