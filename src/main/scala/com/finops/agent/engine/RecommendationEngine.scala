package com.finops.agent.engine

import com.finops.agent.model._

object RecommendationEngine {

  private val MemoryUsageThreshold = 0.40
  private val SkewMultiplier       = 2.0

  def analyze(metrics: Seq[StageMetrics], executorMemoryBytes: Long): Seq[Recommendation] =
    metrics.flatMap { m =>
      detectMemoryWaste(m, executorMemoryBytes) ++
      detectDataSkew(m) ++
      detectComputeWaste(m)
    }

  def detectMemoryWaste(m: StageMetrics, executorMemoryBytes: Long): Option[Recommendation] = {
    if (executorMemoryBytes <= 0 || m.peakExecutionMemoryBytes <= 0) return None
    val usageRatio = m.peakExecutionMemoryBytes.toDouble / executorMemoryBytes
    if (usageRatio < MemoryUsageThreshold) Some(
      Recommendation(
        MemoryWaste, m.stageId, severity = "HIGH",
        message = f"Memory usage ${usageRatio * 100}%.1f%% < 40%%. Reduce executor memory to save cost.",
        detail = Map(
          "peakMemoryBytes"     -> m.peakExecutionMemoryBytes.toString,
          "executorMemoryBytes" -> executorMemoryBytes.toString,
          "usageRatio"          -> f"$usageRatio%.4f"
        )
      )
    ) else None
  }

  def detectDataSkew(m: StageMetrics): Option[Recommendation] = {
    if (m.taskDurationsMs.size < 2) return None
    val sorted = m.taskDurationsMs.sorted
    val median = sorted(sorted.size / 2)
    val maxDuration = sorted.last
    if (median > 0 && maxDuration > SkewMultiplier * median) Some(
      Recommendation(
        DataSkew, m.stageId, severity = "MEDIUM",
        message = s"Task skew detected: max ${maxDuration}ms > 2x median ${median}ms. Consider salting or repartitioning.",
        detail = Map(
          "maxTaskDurationMs"    -> maxDuration.toString,
          "medianTaskDurationMs" -> median.toString,
          "skewRatio"            -> f"${maxDuration.toDouble / median}%.2f"
        )
      )
    ) else None
  }

  def detectComputeWaste(m: StageMetrics): Option[Recommendation] =
    if (m.diskBytesSpilled > 0) Some(
      Recommendation(
        ComputeWaste, m.stageId, severity = "HIGH",
        message = s"Disk spill of ${m.diskBytesSpilled} bytes detected. Increase executor memory to avoid expensive I/O.",
        detail = Map("diskBytesSpilled" -> m.diskBytesSpilled.toString)
      )
    ) else None
}
