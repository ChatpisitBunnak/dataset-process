error id: file:///C:/peem/FPEtlPipeline/src/main/scala/pipeline/ETLPipeline.scala:scala/collection/immutable/List#collect().
file:///C:/peem/FPEtlPipeline/src/main/scala/pipeline/ETLPipeline.scala
empty definition using pc, found symbol in pc: scala/collection/immutable/List#collect().
empty definition using semanticdb
empty definition using fallback
non-local guesses:
	 -scala/collection/parallel/CollectionConverters.validated.collect.
	 -scala/collection/parallel/CollectionConverters.validated.collect#
	 -scala/collection/parallel/CollectionConverters.validated.collect().
	 -validated/collect.
	 -validated/collect#
	 -validated/collect().
	 -scala/Predef.validated.collect.
	 -scala/Predef.validated.collect#
	 -scala/Predef.validated.collect().
offset: 4502
uri: file:///C:/peem/FPEtlPipeline/src/main/scala/pipeline/ETLPipeline.scala
text:
```scala
package pipeline
import scala.util.{Try, Success, Failure}
import scala.io.Source
import scala.collection.parallel.CollectionConverters._
import java.io.PrintWriter
import java.io.File

// 1. Data Models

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

  // 2. Pure Functions (Business Logic)
  
  // คำนวณความเสี่ยง (จำลองงานหนักเพื่อเทส Benchmark)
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

  // 3. Transformation & Validation (Pipeline HOFs)

  def parseRecord(line: String): Either[String, DigitalHabit] = {
    val cols = line.split(",").map(_.trim)
    if (cols.length != 6) {
      Left(s"Incomplete data format: $line")
    } else {
      Try {
        DigitalHabit(
          cols(0).toDouble, 
          cols(1).toInt, 
          cols(2).toDouble,
          cols(3).toDouble, 
          cols(4).toInt, 
          cols(5).toInt
        )
      } match {
        case Success(habit) => Right(habit)
        case Failure(_) => Left(s"Invalid data type encountered: $line")
      }
    }
  }

  def validate(habit: DigitalHabit): Option[DigitalHabit] = {
    if (habit.screenTimeHours >= 0 &&
        habit.sleepHours >= 0 && 
        habit.stressLevel >= 0) 
        Some(habit) 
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

  // 4. Save CSV
  def saveToCSV(data: List[EnrichedDigitalHabit], outputPath: String): Unit = {
    val writer = new PrintWriter(new File(outputPath))
    writer.println("screenTimeHours,socialMediaPlatforms,hoursOnTikTok,sleepHours,stressLevel,moodScore,riskScore,tiktokRatio,wellnessCategory")
    data.foreach { h =>
      writer.println(s"${h.screenTimeHours},${h.socialMediaPlatforms},${h.hoursOnTikTok},${h.sleepHours},${h.stressLevel},${h.moodScore},${h.riskScore},${h.tiktokRatio},${h.wellnessCategory}")
    }
    writer.close()
  }

  // 5. Main Execution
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
    
    val badParseData = parsedData.collect { case Left(error) => error }
    val goodDataRaw = parsedData.collect { case Right(habit) => habit }
    val validated = goodDataRaw.map { habit =>
      validate(habit) match {
        case Some(h) => Right(h)
        case None => Left(s"Invalid values (negative numbers): $habit")
      }
    }
    val validationErrors = validated.colle@@ct { case Left(err) => err }
    val cleanData = validated.collect { case Right(h) => h }
    val badData = badParseData ++ validationErrors

    println(s"Total records parsed: ${lines.length}")
    println(s"Valid clean records: ${cleanData.length}")
    println(s"Bad/Invalid records: ${badData.length}")

    // --- SEQUENTIAL PIPELINE ---
    val startTimeSeq = System.currentTimeMillis()
    val seqResult = cleanData.map(enrichData)
    val endTimeSeq = System.currentTimeMillis()
    val seqTime = endTimeSeq - startTimeSeq

    val seqOutput = "processed_sequential.csv"
    saveToCSV(seqResult, seqOutput)

    println("")
    println(s"Sequential file saved to: $seqOutput")
    println(s"Sequential Processing Time: $seqTime ms")

    // --- PARALLEL PIPELINE ---
    val startTimePar = System.currentTimeMillis()
    val parResult = cleanData.par.map(enrichData).toList
    val endTimePar = System.currentTimeMillis()
    val parTime = endTimePar - startTimePar

    val parOutput = "processed_parallel.csv"
    saveToCSV(parResult, parOutput)

    println("")
    println(s"Parallel file saved to: $parOutput")
    println(s"Parallel Processing Time: $parTime ms")
  }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: scala/collection/immutable/List#collect().