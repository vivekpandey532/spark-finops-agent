package com.finops.agent.example

import org.apache.spark.{SparkConf, SparkContext}

/**
 * Sample Spark app to test the FinOps listener.
 *
 * Run locally:
 *   mvn package -DskipTests
 *   spark-submit \
 *     --class com.finops.agent.example.SampleJob \
 *     --master "local[*]" \
 *     --conf spark.extraListeners=com.finops.agent.listener.FinOpsOptimizerListener \
 *     --conf spark.executor.memory=4g \
 *     target/spark-finops-agent-1.0.0.jar
 */
object SampleJob {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("FinOps-Test-Job")
    val sc = new SparkContext(conf)

    // Stage 1: Simple transformation — low memory usage triggers MemoryWaste
    val rdd1 = sc.parallelize(1 to 1000000, 10)
    val sum = rdd1.map(_ * 2).reduce(_ + _)
    println(s"Sum: $sum")

    // Stage 2: Skewed data — one hot key triggers DataSkew
    val skewedData = sc.parallelize(
      (1 to 1000000).map(i => if (i % 1000 == 0) ("hot_key", i) else (s"key_$i", i))
    )
    val counted = skewedData.reduceByKey(_ + _).count()
    println(s"Distinct keys: $counted")

    // Stage 3: Large shuffle to trigger potential disk spill (ComputeWaste)
    val largeRdd = sc.parallelize(1 to 5000000, 200)
      .map(i => (i % 100, Array.fill(100)(i.toByte)))
    val shuffled = largeRdd.repartition(10).count()
    println(s"Shuffled records: $shuffled")

    sc.stop()
  }
}
