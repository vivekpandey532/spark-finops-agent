package com.finops.agent.listener

import com.finops.agent.engine.RecommendationEngine
import com.finops.agent.model._
import com.finops.agent.report.ReportWriter
import org.apache.spark.scheduler._
import org.apache.spark.{SparkConf, SparkContext}

import java.io.File
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters._

/**
 * Non-blocking, thread-safe SparkListener that collects per-stage metrics
 * and emits a FinOps JSON report when the application ends.
 *
 * Attach via: --conf spark.extraListeners=com.finops.agent.listener.FinOpsOptimizerListener
 */
class FinOpsOptimizerListener extends SparkListener {

  private val stageMetrics = new ConcurrentHashMap[Int, StageMetrics]()

  @volatile private var appId: String   = "unknown"
  @volatile private var appName: String = "unknown"
  @volatile private var conf: SparkConf = new SparkConf()

  override def onApplicationStart(event: SparkListenerApplicationStart): Unit = {
    appId   = event.appId.getOrElse("unknown")
    appName = event.appName
  }

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
    val stageId  = event.stageId
    val duration = event.taskInfo.duration

    stageMetrics.compute(stageId, (_, existing) => {
      val prev = Option(existing).getOrElse(StageMetrics(stageId, 0L, 0L, Seq.empty))
      prev.copy(taskDurationsMs = prev.taskDurationsMs :+ duration)
    })
  }

  override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
    val info    = event.stageInfo
    val stageId = info.stageId
    val accum   = info.taskMetrics

    if (accum == null) return

    val peakMem     = accum.peakExecutionMemory
    val diskSpilled = accum.diskBytesSpilled

    stageMetrics.compute(stageId, (_, existing) => {
      val taskDurations = Option(existing).map(_.taskDurationsMs).getOrElse(Seq.empty)
      StageMetrics(stageId, peakMem, diskSpilled, taskDurations)
    })
  }

  override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit = {
    try { conf = SparkContext.getOrCreate().getConf } catch { case _: Exception => }
    val executorMemory  = parseMemoryString(conf.get("spark.executor.memory", "1g"))
    val allMetrics      = stageMetrics.values().asScala.toSeq
    val recommendations = RecommendationEngine.analyze(allMetrics, executorMemory)

    val report = FinOpsReport(appId, appName, executorMemory, allMetrics.size, recommendations)
    val json   = ReportWriter.toJson(report)

    val outputDir = new File("output")
    if (!outputDir.exists()) outputDir.mkdirs()
    val outputPath = conf.get("spark.finops.report.path", s"output/finops-report-$appId.json")
    ReportWriter.writeToFile(json, outputPath)

    // scalastyle:off println
    println(s"\n===== Spark FinOps Report =====\n$json\n===============================")
    println(s"Report written to: $outputPath")
    // scalastyle:on println
  }

  private def parseMemoryString(mem: String): Long = {
    val trimmed = mem.trim.toLowerCase
    val (num, multiplier) = trimmed.last match {
      case 'g' => (trimmed.dropRight(1).toDouble, 1024L * 1024 * 1024)
      case 'm' => (trimmed.dropRight(1).toDouble, 1024L * 1024)
      case 'k' => (trimmed.dropRight(1).toDouble, 1024L)
      case 't' => (trimmed.dropRight(1).toDouble, 1024L * 1024 * 1024 * 1024)
      case _   => (trimmed.toDouble, 1L)
    }
    (num * multiplier).toLong
  }
}
