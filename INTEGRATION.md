# Spark-FinOps-Agent Integration Guide

## Prerequisites

| Requirement | Verify |
|---|---|
| Java 8/11/17 | `java -version` |
| Maven 3.8+ | `mvn -version` |
| Spark (for spark-submit) | `spark-submit --version` |

## Build the Library

```bash
cd /path/to/Spark-FinOps

# Build the fat JAR
mvn clean package -DskipTests

# Install to local Maven repo (needed for programmatic integration)
mvn install -DskipTests
```

JAR output: `target/spark-finops-agent-1.0.0.jar`

---

## Option 1: spark-submit (Zero Code Changes)

This approach requires **no changes** to your existing Spark application. The listener is attached purely through configuration.

### Step 1: Submit Your App with the Listener

```bash
spark-submit \
  --class com.example.YourApp \
  --master yarn \
  --conf spark.extraListeners=com.finops.agent.listener.FinOpsOptimizerListener \
  --conf spark.executor.memory=4g \
  --jars target/spark-finops-agent-1.0.0.jar \
  your-app.jar
```

### Step 2: (Optional) Customize Report Path

By default the report is written to `/tmp/finops-report-<appId>.json`. Override it with:

```bash
spark-submit \
  --class com.example.YourApp \
  --master yarn \
  --conf spark.extraListeners=com.finops.agent.listener.FinOpsOptimizerListener \
  --conf spark.executor.memory=4g \
  --conf spark.finops.report.path=/home/user/reports/finops-report.json \
  --jars target/spark-finops-agent-1.0.0.jar \
  your-app.jar
```

### Step 3: View the Report

```bash
cat /tmp/finops-report-*.json
```

### Local Testing

```bash
spark-submit \
  --class com.finops.agent.example.SampleJob \
  --master "local[*]" \
  --conf spark.extraListeners=com.finops.agent.listener.FinOpsOptimizerListener \
  --conf spark.executor.memory=4g \
  target/spark-finops-agent-1.0.0.jar
```

### Enable/Disable

- **Enable:** Add `--conf spark.extraListeners=...` and `--jars ...`
- **Disable:** Remove those two flags — no code change or redeploy needed

---

## Option 2: Programmatic (Inside Your Code)

This approach registers the listener directly in your Spark application code.

### Step 1: Add Dependency to Your App's `pom.xml`

```xml
<dependency>
    <groupId>com.finops</groupId>
    <artifactId>spark-finops-agent</artifactId>
    <version>1.0.0</version>
</dependency>
```

> Make sure you have run `mvn install -DskipTests` on the Spark-FinOps project first so the artifact is available in your local `~/.m2` repository.

### Step 2: Register the Listener in Your App

#### Scala

```scala
import org.apache.spark.sql.SparkSession
import com.finops.agent.listener.FinOpsOptimizerListener

object MyETLJob {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("MyETLJob")
      .config("spark.executor.memory", "4g")
      .getOrCreate()

    // Attach the FinOps listener
    spark.sparkContext.addSparkListener(new FinOpsOptimizerListener())

    // --- Your existing code (unchanged) ---
    val df = spark.read.parquet("/data/input")
    df.groupBy("category").count().write.parquet("/data/output")
    // --- End of your code ---

    spark.stop() // Triggers onApplicationEnd → JSON report is generated
  }
}
```

#### Java

```java
import org.apache.spark.sql.SparkSession;
import com.finops.agent.listener.FinOpsOptimizerListener;

public class MyETLJob {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
            .appName("MyETLJob")
            .config("spark.executor.memory", "4g")
            .getOrCreate();

        // Attach the FinOps listener
        spark.sparkContext().addSparkListener(new FinOpsOptimizerListener());

        // --- Your existing code (unchanged) ---
        // ...
        // --- End of your code ---

        spark.stop(); // Triggers onApplicationEnd → JSON report is generated
    }
}
```

#### PySpark

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("MyETLJob") \
    .config("spark.executor.memory", "4g") \
    .config("spark.jars", "/path/to/spark-finops-agent-1.0.0.jar") \
    .config("spark.extraListeners", "com.finops.agent.listener.FinOpsOptimizerListener") \
    .getOrCreate()

# --- Your existing code (unchanged) ---
df = spark.read.parquet("/data/input")
df.groupBy("category").count().write.parquet("/data/output")
# --- End of your code ---

spark.stop()  # Triggers onApplicationEnd → JSON report is generated
```

> **Note:** PySpark cannot call `addSparkListener` directly with a JVM class. Use `spark.extraListeners` config instead and pass the JAR via `spark.jars`.

### Step 3: (Optional) Custom Report Path

```scala
val spark = SparkSession.builder()
  .appName("MyETLJob")
  .config("spark.executor.memory", "4g")
  .config("spark.finops.report.path", "/home/user/reports/finops-report.json")
  .getOrCreate()

spark.sparkContext.addSparkListener(new FinOpsOptimizerListener())
```

### Step 4: Run Your App

```bash
spark-submit \
  --class com.example.MyETLJob \
  --master yarn \
  your-app.jar
```

No extra `--jars` or `--conf` needed — the listener is already bundled and registered in your code.

---

## Option 1 vs Option 2

| | spark-submit | Programmatic |
|---|---|---|
| Code changes required | None | 1 import + 1 line |
| Enable/Disable | Add/remove `--conf` flag | Requires code change + redeploy |
| Works with PySpark | Yes | Via config only (see above) |
| Best for | Production, CI/CD pipelines | Dev/testing, conditional logic |
| JAR delivery | `--jars` flag | Bundled in your app's dependencies |

---

## Report Output

When `spark.stop()` is called (or the application ends), the listener:

1. Prints the JSON report to **stdout**
2. Writes the report to a file (default: `/tmp/finops-report-<appId>.json`)

### Configuration

| Property | Default | Description |
|---|---|---|
| `spark.executor.memory` | `1g` | Executor memory — used for memory waste calculation |
| `spark.finops.report.path` | `/tmp/finops-report-<appId>.json` | Output path for the JSON report |

### Sample Report

```json
{
  "appId": "app-20250101120000-0001",
  "appName": "MyETLJob",
  "executorMemoryBytes": 4294967296,
  "stageCount": 12,
  "recommendations": [
    {
      "wasteType": "MemoryWaste",
      "stageId": 3,
      "severity": "HIGH",
      "message": "Memory usage 18.5% < 40%. Reduce executor memory to save cost."
    },
    {
      "wasteType": "DataSkew",
      "stageId": 7,
      "severity": "MEDIUM",
      "message": "Task skew detected: max 45000ms > 2x median 8000ms. Consider salting or repartitioning."
    },
    {
      "wasteType": "ComputeWaste",
      "stageId": 7,
      "severity": "HIGH",
      "message": "Disk spill of 536870912 bytes detected. Increase executor memory to avoid expensive I/O."
    }
  ],
  "timestamp": 1735689600000
}
```

---

## Troubleshooting

| Issue | Solution |
|---|---|
| `ClassNotFoundException: FinOpsOptimizerListener` | Ensure `--jars spark-finops-agent-1.0.0.jar` is passed to spark-submit |
| Report file not created | Check write permissions on the output path |
| No recommendations in report | Your job may be well-optimized — try the included `SampleJob` to verify the listener works |
| `spark.executor.memory` not detected | Ensure the config is set before SparkContext is created |
