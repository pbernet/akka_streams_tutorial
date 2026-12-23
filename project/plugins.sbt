// The built-in "dependencyTree" task is usually enough
// https://www.scala-sbt.org/1.x/docs/sbt-1.4-Release-Notes.html#sbt-dependency-graph+is+in-sourced
//addDependencyTreePlugin

// https://docs.gatling.io/reference/integrations/build-tools/sbt-plugin
addSbtPlugin("io.gatling" % "gatling-sbt" % "4.22.0")

// https://pekko.apache.org/docs/pekko-grpc/current/buildtools/sbt.html
addSbtPlugin("org.apache.pekko" % "pekko-grpc-sbt-plugin" % "2.0.0")
