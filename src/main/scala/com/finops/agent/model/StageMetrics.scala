package com.finops.agent.model

case class StageMetrics(
  stageId: Int,
  peakExecutionMemoryBytes: Long,
  diskBytesSpilled: Long,
  taskDurationsMs: Seq[Long]
)
