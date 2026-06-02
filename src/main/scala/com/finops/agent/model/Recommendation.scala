package com.finops.agent.model

case class Recommendation(
  wasteType: WasteType,
  stageId: Int,
  severity: String,
  message: String,
  detail: Map[String, String] = Map.empty
)
