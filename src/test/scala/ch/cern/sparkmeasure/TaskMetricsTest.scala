package ch.cern.sparkmeasure

import org.apache.spark.TaskKilled
import org.apache.spark.scheduler.{SparkListenerTaskEnd, TaskInfo, TaskLocality}
import org.apache.spark.sql.SparkSession

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterAll

import scala.util.Properties

class TaskMetricsTest extends AnyFunSuite with BeforeAndAfterAll {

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

  test("test TaskMetrics") {
    val taskMetrics = TaskMetrics(spark)
    taskMetrics.runAndMeasure {
      spark.sql("select count(*) from range(100) cross join range(100) cross join range(100)").show()
    }
    val metrics = taskMetrics.aggregateTaskMetrics()
    assert(metrics("numTasks") > 1)
  }

  test("task-end events without resource metrics still contribute their outcome and duration") {
    val taskMetrics = TaskMetrics(spark)
    taskMetrics.removeListener()
    taskMetrics.beginSnapshot = 100L
    taskMetrics.endSnapshot = 120L
    val taskInfo = new TaskInfo(
      taskId = 1L, index = 0, attemptNumber = 0, partitionId = 0, launchTime = 100L,
      executorId = "executor", host = "host", taskLocality = TaskLocality.PROCESS_LOCAL,
      speculative = true
    )
    taskInfo.finishTime = 120L
    taskInfo.killed = true
    taskMetrics.listenerTask.onTaskEnd(SparkListenerTaskEnd(
      stageId = 1, stageAttemptId = 0, taskType = "ResultTask", reason = TaskKilled("cancelled"),
      taskInfo = taskInfo, taskExecutorMetrics = null, taskMetrics = null
    ))

    val task = taskMetrics.listenerTask.taskMetricsData.head
    assert(task.index == 1L)
    assert(task.jobId == -1)
    assert(!task.successful)
    assert(task.duration == 20L)
    val metrics = taskMetrics.aggregateTaskMetrics()
    assert(metrics("numTasks") == 1L)
    assert(metrics("successful tasks") == 0L)
    assert(metrics("speculative tasks") == 1L)
    assert(metrics("taskDuration") == 20L)
    assert(metrics("schedulerDelayTime") == 0L)
    assert(metrics("executorRunTime") == 0L)
  }

  test("both task aggregations sum peak execution memory") {
    val taskMetrics = TaskMetrics(spark)
    taskMetrics.removeListener()
    taskMetrics.beginSnapshot = 100L
    taskMetrics.endSnapshot = 120L
    val task = TaskVals(
      jobId = 1, jobGroup = null, stageId = 1, index = 1L, launchTime = 100L, finishTime = 110L,
      duration = 10L, schedulerDelay = 0L, executorId = "executor", host = "host", taskLocality = 0,
      speculative = false, gettingResultTime = 0L, successful = true,
      executorRunTime = 0L, executorCpuTime = 0L, executorDeserializeTime = 0L,
      executorDeserializeCpuTime = 0L, resultSerializationTime = 0L, jvmGCTime = 0L, resultSize = 0L,
      diskBytesSpilled = 0L, memoryBytesSpilled = 0L, peakExecutionMemory = 100L,
      recordsRead = 0L, bytesRead = 0L, recordsWritten = 0L, bytesWritten = 0L,
      shuffleFetchWaitTime = 0L, shuffleTotalBytesRead = 0L, shuffleTotalBlocksFetched = 0L,
      shuffleLocalBlocksFetched = 0L, shuffleRemoteBlocksFetched = 0L, shuffleLocalBytesRead = 0L,
      shuffleRemoteBytesRead = 0L, shuffleRemoteBytesReadToDisk = 0L, shuffleRecordsRead = 0L,
      shuffleWriteTime = 0L, shuffleBytesWritten = 0L, shuffleRecordsWritten = 0L
    )
    taskMetrics.listenerTask.taskMetricsData += task
    taskMetrics.listenerTask.taskMetricsData += task.copy(index = 2L, peakExecutionMemory = 200L)

    assert(taskMetrics.aggregateTaskMetrics()("peakExecutionMemory") == 300L)
    taskMetrics.createTaskMetricsDF()
    val row = taskMetrics.aggregateTaskMetrics("PerfTaskMetrics").first()
    assert(row.getAs[Long]("peakExecutionMemory") == 300L)
  }

}
