name := "spark-take-home"
version := "0.1.0"
scalaVersion := "2.13.14"

val sparkVersion = "3.5.8"

libraryDependencies ++= Seq(
  // "provided,test" puts the jar on the compile classpath as provided (not
  // bundled) AND on the test classpath so local-mode SparkSession tests work.
  "org.apache.spark" %% "spark-core"   % sparkVersion % "provided,test",
  "org.apache.spark" %% "spark-sql"    % sparkVersion % "provided,test",
  "org.apache.spark" %% "spark-graphx" % sparkVersion % "provided,test",

  "com.holdenkarau"  %% "spark-testing-base" % "3.5.3_2.1.3" % Test,
)

// Don't run tests in parallel — Spark local mode doesn't like it
Test / parallelExecution := false

scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
)
