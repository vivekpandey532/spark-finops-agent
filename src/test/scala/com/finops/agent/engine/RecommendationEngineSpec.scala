package com.finops.agent.engine

import com.finops.agent.model._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class RecommendationEngineSpec extends AnyFlatSpec with Matchers {

  val executorMemory: Long = 4L * 1024 * 1024 * 1024 // 4g

  "detectMemoryWaste" should "flag when usage < 40%" in {
    val m = StageMetrics(0, peakExecutionMemoryBytes = (executorMemory * 0.2).toLong, 0L, Seq.empty)
    val rec = RecommendationEngine.detectMemoryWaste(m, executorMemory)
    rec shouldBe defined
    rec.get.wasteType shouldBe MemoryWaste
  }

  it should "not flag when usage >= 40%" in {
    val m = StageMetrics(0, peakExecutionMemoryBytes = (executorMemory * 0.5).toLong, 0L, Seq.empty)
    RecommendationEngine.detectMemoryWaste(m, executorMemory) shouldBe None
  }

  "detectDataSkew" should "flag when max task > 2x median" in {
    val m = StageMetrics(1, 0L, 0L, Seq(100, 100, 100, 100, 500))
    val rec = RecommendationEngine.detectDataSkew(m)
    rec shouldBe defined
    rec.get.wasteType shouldBe DataSkew
  }

  it should "not flag balanced tasks" in {
    val m = StageMetrics(1, 0L, 0L, Seq(100, 110, 105, 95, 100))
    RecommendationEngine.detectDataSkew(m) shouldBe None
  }

  "detectComputeWaste" should "flag when disk spill > 0" in {
    val m = StageMetrics(2, 0L, diskBytesSpilled = 1024 * 1024, Seq.empty)
    val rec = RecommendationEngine.detectComputeWaste(m)
    println(rec.get.message)
    rec shouldBe defined
    rec.get.wasteType shouldBe ComputeWaste
  }

  it should "not flag when no spill" in {
    val m = StageMetrics(2, 0L, 0L, Seq.empty)
    RecommendationEngine.detectComputeWaste(m) shouldBe None
  }

  "analyze" should "return multiple recommendations for a problematic stage" in {
    val m = StageMetrics(3, (executorMemory * 0.1).toLong, 5000L, Seq(10, 10, 10, 100))
    val recs = RecommendationEngine.analyze(Seq(m), executorMemory)
    recs.map(_.wasteType).toSet shouldBe Set(MemoryWaste, DataSkew, ComputeWaste)
  }
}
