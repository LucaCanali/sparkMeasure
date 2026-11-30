package ch.cern.sparkmeasure

import org.apache.spark.sql.SparkSession

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterAll

import scala.util.Properties

class StageMetricsTest extends AnyFunSuite with BeforeAndAfterAll {

  var spark: SparkSession = _

  override def beforeAll(): Unit = {
    if (Properties.versionNumberString.startsWith("2.12")) {
      spark = SparkSession.builder()
        .master("local[*]")
        .appName("testSparkMeasure")
        .config("spark.jars", "target/scala-2.12/*.jar")
        .getOrCreate()
    } else if (Properties.versionNumberString.startsWith("2.13")) {
      spark = SparkSession.builder()
        .master("local[*]")
        .appName("testSparkMeasure")
        .config("spark.jars", "target/scala-2.13/*.jar")
        .getOrCreate()
    }
  }

  override def afterAll(): Unit = {
    spark.stop()
  }

  test("test StageMetrics") {
    val stageMetrics = StageMetrics(spark)
    stageMetrics.runAndMeasure {
      spark.sql("select count(*) from range(100) cross join range(100) cross join range(100)").show()
    }
    val metrics = stageMetrics.aggregateStageMetrics()
    assert(metrics("numStages") > 1)
  }

  test("empty stage windows report zero elapsed time") {
    val stageMetrics = StageMetrics(spark)
    stageMetrics.removeListener()
    stageMetrics.begin()
    stageMetrics.end()

    assert(stageMetrics.aggregateStageMetrics()("elapsedTime") == 0L)
    assert(stageMetrics.report().contains("Average number of active tasks => 0.0"))

    stageMetrics.createStageMetricsDF()
    val row = stageMetrics.aggregateStageMetrics("PerfStageMetrics").first()
    val elapsedTimeIndex = row.fieldIndex("elapsedTime")
    assert(!row.isNullAt(elapsedTimeIndex))
    assert(row.getLong(elapsedTimeIndex) == 0L)
  }

  test("zero-duration stages can be reported and both aggregations sum peak execution memory") {
    val stageMetrics = StageMetrics(spark)
    stageMetrics.removeListener()
    stageMetrics.beginSnapshot = 100L
    stageMetrics.endSnapshot = 100L
    val stage = StageVals(
      jobId = 1, jobGroup = null, stageId = 1, name = "stage",
      submissionTime = 100L, completionTime = 100L, stageDuration = 0L, numTasks = 1,
      executorRunTime = 1L, executorCpuTime = 0L, executorDeserializeTime = 0L,
      executorDeserializeCpuTime = 0L, resultSerializationTime = 0L, jvmGCTime = 0L, resultSize = 0L,
      diskBytesSpilled = 0L, memoryBytesSpilled = 0L, peakExecutionMemory = 100L,
      recordsRead = 0L, bytesRead = 0L, recordsWritten = 0L, bytesWritten = 0L,
      shuffleFetchWaitTime = 0L, shuffleTotalBytesRead = 0L, shuffleTotalBlocksFetched = 0L,
      shuffleLocalBlocksFetched = 0L, shuffleRemoteBlocksFetched = 0L, shuffleLocalBytesRead = 0L,
      shuffleRemoteBytesRead = 0L, shuffleRemoteBytesReadToDisk = 0L, shuffleRecordsRead = 0L,
      shuffleWriteTime = 0L, shuffleBytesWritten = 0L, shuffleRecordsWritten = 0L
    )
    stageMetrics.listenerStage.stageMetricsData += stage
    stageMetrics.listenerStage.stageMetricsData += stage.copy(stageId = 2, peakExecutionMemory = 200L)

    val metrics = stageMetrics.aggregateStageMetrics()
    assert(metrics("elapsedTime") == 0L)
    assert(metrics("peakExecutionMemory") == 300L)
    assert(stageMetrics.report().contains("Average number of active tasks => 0.0"))

    stageMetrics.createStageMetricsDF()
    val row = stageMetrics.aggregateStageMetrics("PerfStageMetrics").first()
    assert(row.getAs[Long]("peakExecutionMemory") == 300L)
  }

}
