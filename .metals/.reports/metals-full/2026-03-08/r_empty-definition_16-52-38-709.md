error id: file:///C:/peem/FPEtlPipeline/src/main/scala/pipeline/ETLPipeline.scala:println.
file:///C:/peem/FPEtlPipeline/src/main/scala/pipeline/ETLPipeline.scala
empty definition using pc, found symbol in pc: println.
empty definition using semanticdb
empty definition using fallback
non-local guesses:
	 -scala/collection/parallel/CollectionConverters.writer.println.
	 -scala/collection/parallel/CollectionConverters.writer.println#
	 -scala/collection/parallel/CollectionConverters.writer.println().
	 -writer/println.
	 -writer/println#
	 -writer/println().
	 -scala/Predef.writer.println.
	 -scala/Predef.writer.println#
	 -scala/Predef.writer.println().
offset: 3531
uri: file:///C:/peem/FPEtlPipeline/src/main/scala/pipeline/ETLPipeline.scala
text:
```scala
package pipeline

import scala.util.{Try, Success, Failure}
import scala.io.Source
import scala.collection.parallel.CollectionConverters._
import java.io.PrintWriter
import java.io.File

// ==========================================
// 1. Data Models
// ==========================================
case class DigitalHabit(
  screenTimeHours: Double,
  socialMediaPlatforms: Int,
  hoursOnTikTok: Double,
  sleepHours: Double,
  stressLevel: Int,
  moodScore: Int
)

case class EnrichedDigitalHabit(
  screenTimeHours: Double,
  socialMediaPlatforms: Int,
  hoursOnTikTok: Double,
  sleepHours: Double,
  stressLevel: Int,
  moodScore: Int,
  riskScore: Double,
  tiktokRatio: Double,
  wellnessCategory: String
)

object ETLPipeline {

  // ==========================================
  // 2. Pure Functions (Business Logic)
  // ==========================================
  
  // Logic 1: คำนวณความเสี่ยง (จำลองงานหนักเพื่อเทส Benchmark)
  def calculateRiskScore(screen: Double, stress: Int, sleep: Double): Double = {
    val baseScore = 
      (1 to 1000).map(_ => Math.pow(screen + stress, 1.5)).sum / 1000

    val sleepPenalty =
      if (sleep < 5.0) 1.2
      else 1.0

    baseScore * sleepPenalty
  }

  // Logic 2: คำนวณสัดส่วนการเล่น TikTok
  def calculateTikTokRatio(tiktok: Double, screen: Double): Double = {
    if (screen > 0) tiktok / screen 
    else 0.0
  }

  // Logic 3: จัดกลุ่มสุขภาพจิตและการนอน
  def categorizeWellness(sleep: Double, mood: Int): String = {
    if (sleep >= 7.0 && mood >= 7) "Good"
    else if (sleep >= 5.0 && mood >= 5) "Moderate"
    else "Poor"
  }

  // ==========================================
  // 3. Transformation & Validation (Pipeline HOFs)
  // ==========================================

  def parseRecord(line: String): Either[String, DigitalHabit] = {
    val cols = line.split(",").map(_.trim)
    if (cols.length != 6) {
      Left(s"Incomplete data format: $line")
    } else {
      Try {
        DigitalHabit(
          cols(0).toDouble, cols(1).toInt, cols(2).toDouble,
          cols(3).toDouble, cols(4).toInt, cols(5).toInt
        )
      } match {
        case Success(habit) => Right(habit)
        case Failure(_) => Left(s"Invalid data type encountered: $line")
      }
    }
  }

  def validate(habit: DigitalHabit): Option[DigitalHabit] = {
    if (habit.screenTimeHours >= 0 && habit.sleepHours >= 0 && habit.stressLevel >= 0) Some(habit) 
    else None
  }

  // ฟังก์ชันหลักที่ทำหน้าที่ Compose (ประกอบ) Pure Functions ย่อยๆ เข้าด้วยกัน
  def enrichData(habit: DigitalHabit): EnrichedDigitalHabit = {
    EnrichedDigitalHabit(
      screenTimeHours = habit.screenTimeHours,
      socialMediaPlatforms = habit.socialMediaPlatforms,
      hoursOnTikTok = habit.hoursOnTikTok,
      sleepHours = habit.sleepHours,
      stressLevel = habit.stressLevel,
      moodScore = habit.moodScore,
      riskScore = calculateRiskScore(habit.screenTimeHours, habit.stressLevel, habit.sleepHours),
      tiktokRatio = calculateTikTokRatio(habit.hoursOnTikTok, habit.screenTimeHours),
      wellnessCategory = categorizeWellness(habit.sleepHours, habit.moodScore)
    )
  }

  // ==========================================
  // 4. I/O Operations (Load & Save)
  // ==========================================

  def saveToCSV(data: List[EnrichedDigitalHabit], outputPath: String): Unit = {
    val writer = new PrintWriter(new File(outputPath))
    writer.print@@ln("screenTimeHours,socialMediaPlatforms,hoursOnTikTok,sleepHours,stressLevel,moodScore,riskScore,tiktokRatio,wellnessCategory")
    data.foreach { h =>
      writer.println(s"${h.screenTimeHours},${h.socialMediaPlatforms},${h.hoursOnTikTok},${h.sleepHours},${h.stressLevel},${h.moodScore},${h.riskScore},${h.tiktokRatio},${h.wellnessCategory}")
    }
    writer.close()
  }

  def benchmark[R](block: => R): (R, Long) = {
    val t0 = System.nanoTime()
    val result = block
    val t1 = System.nanoTime()
    (result, (t1 - t0) / 1000000) 
  }

  // ==========================================
  // 5. Main Execution
  // ==========================================
  def main(args: Array[String]): Unit = {
    val filePath = "digital_habits_vs_mental_health.csv"
    
    // --- EXTRACT ---
    // ใช้ try-finally เพื่อให้มั่นใจว่าไฟล์ถูกปิดเสมอ ป้องกัน Resource Leak
    val source = Source.fromFile(filePath)
    val linesTry = Try {
      source.getLines().drop(1).toList 
    }
    val lines = linesTry.getOrElse(List.empty)
    source.close() // ปิดไฟล์เมื่ออ่านจบ

    // --- TRANSFORM & CLEAN (Chaining HOFs) ---
    val parsedData = lines.map(parseRecord)
    
    val badData = parsedData.collect { case Left(error) => error }
    val goodDataRaw = parsedData.collect { case Right(habit) => habit }
    val cleanData = goodDataRaw.flatMap(validate)

    println("=== Data Extraction & Cleaning Report ===")
    println(s"Total records parsed: ${lines.length}")
    println(s"Valid clean records: ${cleanData.length}")
    println(s"Bad/Invalid records: ${badData.length}")

  // --- SEQUENTIAL PIPELINE ---
  println("\n=== Sequential Processing ===")

  val (seqResult, seqTime) = benchmark {
    cleanData.map(enrichData)
  }

  val seqOutput = "processed_sequential.csv"
  saveToCSV(seqResult, seqOutput)

  println(s"Sequential file saved to: $seqOutput")
  println(s"Sequential Processing Time: $seqTime ms")


  // --- PARALLEL PIPELINE ---
  println("\n=== Parallel Processing ===")

  val (parResult, parTime) = benchmark {
    cleanData.par.map(enrichData).toList
  }

  val parOutput = "processed_parallel.csv"
  saveToCSV(parResult, parOutput)

  println(s"Parallel file saved to: $parOutput")
  println(s"Parallel Processing Time: $parTime ms")

  println(s"\nTotal Records Processed: ${cleanData.length}")
    
  }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: println.