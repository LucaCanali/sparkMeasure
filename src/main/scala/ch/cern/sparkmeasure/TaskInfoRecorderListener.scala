package ch.cern.sparkmeasure

import java.util.function.ToLongFunction

import org.apache.spark.executor.{TaskMetrics => SparkTaskMetrics}
import org.apache.spark.scheduler._

import scala.collection.mutable.{HashMap, ListBuffer}

// Contains the list of task metrics and other measurements of interest at the Task level, as a case class
case class TaskVals(jobId: Int, jobGroup: String, stageId: Int, index: Long, launchTime: Long, finishTime: Long,
                    duration: Long, schedulerDelay: Long, executorId: String, host: String, taskLocality: Int,
                    speculative: Boolean, gettingResultTime: Long, successful: Boolean,
                    executorRunTime: Long, executorCpuTime: Long,
                    executorDeserializeTime: Long, executorDeserializeCpuTime: Long,
                    resultSerializationTime: Long, jvmGCTime: Long, resultSize: Long,
                    diskBytesSpilled: Long, memoryBytesSpilled: Long, peakExecutionMemory: Long, recordsRead: Long,
                    bytesRead: Long, recordsWritten: Long, bytesWritten: Long,
                    shuffleFetchWaitTime: Long, shuffleTotalBytesRead: Long, shuffleTotalBlocksFetched: Long,
                    shuffleLocalBlocksFetched: Long, shuffleRemoteBlocksFetched: Long, shuffleLocalBytesRead: Long,
                    shuffleRemoteBytesRead: Long, shuffleRemoteBytesReadToDisk: Long, shuffleRecordsRead: Long,
                    shuffleWriteTime: Long, shuffleBytesWritten: Long, shuffleRecordsWritten: Long)


/**
 * TaskInfoRecorderListener: this listener gathers metrics with Task execution granularity
 * It is based on the Spark Listener interface
 * Task metrics are stored in memory and use to produce a report that aggregates resource consumption
 * they can also be consumed "raw" (transformed into a DataFrame and/or saved to a file)
 */
class TaskInfoRecorderListener() extends SparkListener {

  val taskMetricsData: ListBuffer[TaskVals] = ListBuffer.empty[TaskVals]
  val StageIdtoJobId: HashMap[Int, Int] = HashMap.empty[Int, Int]
  val StageIdtoJobGroup: HashMap[Int, String] = HashMap.empty[Int, String]

  // Collects information made available at job start
  override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
    jobStart.stageIds.foreach(stageId => StageIdtoJobId += (stageId -> jobStart.jobId))
    val group = Option(jobStart.properties).map(_.getProperty("spark.jobGroup.id")).orNull
    if (group != null) {
      jobStart.stageIds.foreach(stageId => StageIdtoJobGroup += (stageId -> group))
    }
  }

  /**
    * This methods fires at the end of each Task and collects metrics flattened into the taskMetricsData ListBuffer
    * Note all times are in ms, cpu time and shufflewrite are originally in nanosec, thus in the code are divided by 1e6
    */
  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    val taskInfo = taskEnd.taskInfo
    val taskMetrics = taskEnd.taskMetrics

    // Spark can finish a task attempt without reporting its resource metrics.
    def resourceMetric(read: ToLongFunction[SparkTaskMetrics]): Long = {
      if (taskMetrics == null) 0L else read.applyAsLong(taskMetrics)
    }

    val gettingResultTime = {
      if (taskInfo.gettingResultTime == 0L) 0L
      else taskInfo.finishTime - taskInfo.gettingResultTime
    }
    val duration = taskInfo.finishTime - taskInfo.launchTime
    val jobId = StageIdtoJobId.getOrElse(taskEnd.stageId, -1)
    val group = StageIdtoJobGroup.getOrElse(taskEnd.stageId, null)
    val executorRunTime = resourceMetric(_.executorRunTime)
    val executorDeserializeTime = resourceMetric(_.executorDeserializeTime)
    val resultSerializationTime = resourceMetric(_.resultSerializationTime)
    val schedulerDelay = {
      if (taskMetrics == null) 0L
      else math.max(0L, duration - executorRunTime - executorDeserializeTime -
        resultSerializationTime - gettingResultTime)
    }
    val currentTask = TaskVals(
      jobId = jobId, jobGroup = group, stageId = taskEnd.stageId, index = taskInfo.taskId,
      launchTime = taskInfo.launchTime, finishTime = taskInfo.finishTime, duration = duration,
      schedulerDelay = schedulerDelay, executorId = taskInfo.executorId, host = taskInfo.host,
      taskLocality = Utils.encodeTaskLocality(taskInfo.taskLocality),
      speculative = taskInfo.speculative, gettingResultTime = gettingResultTime, successful = taskInfo.successful,
      executorRunTime = executorRunTime, executorCpuTime = resourceMetric(_.executorCpuTime) / 1000000,
      executorDeserializeTime = executorDeserializeTime,
      executorDeserializeCpuTime = resourceMetric(_.executorDeserializeCpuTime) / 1000000,
      resultSerializationTime = resultSerializationTime, jvmGCTime = resourceMetric(_.jvmGCTime),
      resultSize = resourceMetric(_.resultSize), diskBytesSpilled = resourceMetric(_.diskBytesSpilled),
      memoryBytesSpilled = resourceMetric(_.memoryBytesSpilled),
      peakExecutionMemory = resourceMetric(_.peakExecutionMemory),
      recordsRead = resourceMetric(_.inputMetrics.recordsRead), bytesRead = resourceMetric(_.inputMetrics.bytesRead),
      recordsWritten = resourceMetric(_.outputMetrics.recordsWritten),
      bytesWritten = resourceMetric(_.outputMetrics.bytesWritten),
      shuffleFetchWaitTime = resourceMetric(_.shuffleReadMetrics.fetchWaitTime),
      shuffleTotalBytesRead = resourceMetric(_.shuffleReadMetrics.totalBytesRead),
      shuffleTotalBlocksFetched = resourceMetric(_.shuffleReadMetrics.totalBlocksFetched),
      shuffleLocalBlocksFetched = resourceMetric(_.shuffleReadMetrics.localBlocksFetched),
      shuffleRemoteBlocksFetched = resourceMetric(_.shuffleReadMetrics.remoteBlocksFetched),
      shuffleLocalBytesRead = resourceMetric(_.shuffleReadMetrics.localBytesRead),
      shuffleRemoteBytesRead = resourceMetric(_.shuffleReadMetrics.remoteBytesRead),
      shuffleRemoteBytesReadToDisk = resourceMetric(_.shuffleReadMetrics.remoteBytesReadToDisk),
      shuffleRecordsRead = resourceMetric(_.shuffleReadMetrics.recordsRead),
      shuffleWriteTime = resourceMetric(_.shuffleWriteMetrics.writeTime) / 1000000,
      shuffleBytesWritten = resourceMetric(_.shuffleWriteMetrics.bytesWritten),
      shuffleRecordsWritten = resourceMetric(_.shuffleWriteMetrics.recordsWritten)
    )
    taskMetricsData += currentTask

  }
}
