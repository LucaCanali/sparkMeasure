package ch.cern.sparkmeasure

import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerStageCompleted}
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

  test("stage metrics survive a missed job start or missing job properties") {
    val events = new LinkedBlockingQueue[SparkListenerStageCompleted]()
    val capture = new SparkListener {
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
        events.offer(event)
      }
    }
    spark.sparkContext.addSparkListener(capture)
    try {
      spark.range(10).count()
      val event = events.poll(10, TimeUnit.SECONDS)
      assert(event != null)
      val recorder = new StageInfoRecorderListener(false, Array.empty[String])
      recorder.onStageCompleted(event)
      val stage = recorder.stageMetricsData.head
      assert(stage.jobId == -1)
      assert(stage.jobGroup == null)
      assert(stage.stageId == event.stageInfo.stageId)
      assert(stage.numTasks == event.stageInfo.numTasks)

      val start = SparkListenerJobStart(1, 0L, Seq(event.stageInfo), null)
      recorder.onJobStart(start)
      recorder.onStageCompleted(event)
      assert(recorder.stageMetricsData.last == stage.copy(jobId = 1))

      val properties = new java.util.Properties()
      properties.setProperty("spark.jobGroup.id", "test-group")
      recorder.onJobStart(start.copy(jobId = 2, properties = properties))
      recorder.onStageCompleted(event)
      assert(recorder.stageMetricsData.last == stage.copy(jobId = 2, jobGroup = "test-group"))
    } finally {
      spark.sparkContext.removeSparkListener(capture)
    }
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
