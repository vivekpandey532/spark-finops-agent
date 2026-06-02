package com.finops.agent.model

case class FinOpsReport(
  appId: String,
  appName: String,
  executorMemoryBytes: Long,
  stageCount: Int,
  recommendations: Seq[Recommendation],
  timestamp: Long = System.currentTimeMillis()
)
