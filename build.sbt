
name := "CropYieldPipelineScala"

version := "0.1"

scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.0",
  "org.apache.spark" %% "spark-sql" % "3.5.0",
  //"org.apache.spark" %% "spark-mllib" % "3.5.0"
  "org.knowm.xchart" %  "xchart"     % "3.8.6"
)
 