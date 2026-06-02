package com.finops.agent.model

sealed trait WasteType
case object MemoryWaste  extends WasteType
case object DataSkew     extends WasteType
case object ComputeWaste extends WasteType
