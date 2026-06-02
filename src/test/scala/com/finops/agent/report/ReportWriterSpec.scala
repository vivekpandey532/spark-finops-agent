package com.finops.agent.report

import com.finops.agent.model._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ReportWriterSpec extends AnyFlatSpec with Matchers {

  val executorMemory: Long = 4L * 1024 * 1024 * 1024

  "toJson" should "produce valid JSON with all fields" in {
    val report = FinOpsReport("app-1", "test", executorMemory, 1, Seq(
      Recommendation(MemoryWaste, 0, "HIGH", "test message")
    ))
    val json = ReportWriter.toJson(report)
    json should include("MemoryWaste")
    json should include("app-1")
    json should include("executorMemoryBytes")
  }
}
