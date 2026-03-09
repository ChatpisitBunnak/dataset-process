scalaVersion := "2.13.12"
name := "FPEtlPipeline"
version := "1.0"

// นำเข้า library สำหรับการทำ Parallelism
libraryDependencies += "org.scala-lang.modules" %% "scala-parallel-collections" % "1.0.4"