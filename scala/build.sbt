ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := "2.13.12"
ThisBuild / organization := "io.github.alexjbush"

// Spark 4.0.0 requires Scala 2.13
lazy val root = (project in file("."))
  .settings(
    name := "spark4-streaming-joins",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql"                  % "4.0.0" % Provided,
      "org.apache.spark" %% "spark-streaming"            % "4.0.0" % Provided,
      "org.scalatest"    %% "scalatest"                  % "3.2.18" % Test,
      // Provide Spark for tests
      "org.apache.spark" %% "spark-sql"                  % "4.0.0" % Test,
    ),
    // Fork test JVM so Spark can set system properties without interference
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "-Dspark.driver.host=localhost",
      // RocksDB state store is required for transformWithState
      "-Dspark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    ),
    // Allow duplicate keys in merged JARs
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", _*) => MergeStrategy.discard
      case _                        => MergeStrategy.first
    },
  )
