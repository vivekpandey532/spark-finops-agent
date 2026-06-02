# Spark-FinOps-Agent

A production-ready Scala library that hooks into the **Spark Listener API** to detect infrastructure waste and provide cost-saving recommendations as a JSON report.

## Project Structure

```
Spark-FinOps/
├── pom.xml                            # Maven build definition
├── src/
│   ├── main/scala/com/finops/agent/
│   │   ├── model/                     # Domain models (case classes)
│   │   │   ├── StageMetrics.scala
│   │   │   ├── WasteType.scala
│   │   │   ├── Recommendation.scala
│   │   │   └── FinOpsReport.scala
│   │   ├── listener/                  # Spark Listener hook
│   │   │   └── FinOpsOptimizerListener.scala
│   │   ├── engine/                    # Waste detection logic
│   │   │   └── RecommendationEngine.scala
│   │   └── report/                    # JSON serialization & file output
│   │       └── ReportWriter.scala
│   └── test/scala/com/finops/agent/
│       ├── engine/
│       │   └── RecommendationEngineSpec.scala
│       └── report/
│           └── ReportWriterSpec.scala
└── README.md
```

## Features

| Waste Type | Detection Logic | Recommendation |
|---|---|---|
| **Memory Waste** | `peakExecutionMemory / spark.executor.memory < 40%` | Reduce executor memory |
| **Data Skew** | Any task duration > 2× median task duration in a stage | Salt keys or repartition |
| **Compute Waste** | `diskBytesSpilled > 0` (memory pressure causing disk I/O) | Increase executor memory |

## Build

Requires **Maven 3.8+** and **JDK 8/11/17**.

```bash
# Compile
mvn compile

# Run tests
mvn test

# Build fat JAR
mvn package
```

The JAR is output to `target/spark-finops-agent-1.0.0.jar`.

## Usage

Attach the listener when submitting your Spark application:

```bash
spark-submit \
  --class com.example.MyApp \
  --conf spark.extraListeners=com.finops.agent.listener.FinOpsOptimizerListener \
  --conf spark.executor.memory=4g \
  --jars target/spark-finops-agent-1.0.0.jar \
  my-app.jar
```

### Configuration

| Property | Default | Description |
|---|---|---|
| `spark.finops.report.path` | `/tmp/finops-report-<appId>.json` | Output path for the JSON report |

## Sample Output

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
      "message": "Memory usage 18.5% < 40%. Reduce executor memory to save cost.",
      "detail": {
        "peakMemoryBytes": "794820608",
        "executorMemoryBytes": "4294967296",
        "usageRatio": "0.1851"
      }
    },
    {
      "wasteType": "DataSkew",
      "stageId": 7,
      "severity": "MEDIUM",
      "message": "Task skew detected: max 45000ms > 2x median 8000ms. Consider salting or repartitioning.",
      "detail": {
        "maxTaskDurationMs": "45000",
        "medianTaskDurationMs": "8000",
        "skewRatio": "5.63"
      }
    },
    {
      "wasteType": "ComputeWaste",
      "stageId": 7,
      "severity": "HIGH",
      "message": "Disk spill of 536870912 bytes detected. Increase executor memory to avoid expensive I/O.",
      "detail": {
        "diskBytesSpilled": "536870912"
      }
    }
  ],
  "timestamp": 1735689600000
}
```

## Waste Calculation Formulas

### 1. Memory Waste

```
memoryUsageRatio = peakExecutionMemory / spark.executor.memory

IF memoryUsageRatio < 0.40 → WASTE DETECTED
  Recommendation: Reduce spark.executor.memory to ~1.5× peak usage
  Estimated savings: (1 - memoryUsageRatio) × executor_cost_per_hour × num_executors
```

**Why 40%?** Spark reserves ~40% of executor memory for internal bookkeeping (storage, overhead). If your peak execution memory is below 40% of the allocated total, you are significantly over-provisioned.

### 2. Data Skew

```
medianTaskDuration = MEDIAN(all task durations in stage)
maxTaskDuration    = MAX(all task durations in stage)

IF maxTaskDuration > 2 × medianTaskDuration → SKEW DETECTED
  skewRatio = maxTaskDuration / medianTaskDuration
  Recommendation: Apply salting, custom partitioning, or AQE skew join optimization
```

**Impact:** Skewed stages cause stragglers — most executors sit idle waiting for one slow task, wasting compute hours.

### 3. Compute Waste (Disk Spill)

```
IF diskBytesSpilled > 0 → WASTE DETECTED
  Recommendation: Increase spark.executor.memory or spark.memory.fraction
```

**Why it matters:** Disk spill means Spark ran out of execution memory and had to serialize data to disk. Disk I/O is 10-100× slower than memory, directly increasing job duration and cost.

## Architecture

```
┌─────────────────────────────────┐
│        SparkContext             │
│  ┌───────────────────────────┐  │
│  │ FinOpsOptimizerListener   │  │
│  │  onTaskEnd() ──────────┐  │  │
│  │  onStageCompleted() ───┤  │  │
│  │  onApplicationEnd() ───┤  │  │
│  └────────────────────────┤──┘  │
│                           ▼     │
│  ┌───────────────────────────┐  │
│  │  ConcurrentHashMap        │  │
│  │  (thread-safe metrics)    │  │
│  └────────────┬──────────────┘  │
│               ▼                 │
│  ┌───────────────────────────┐  │
│  │  RecommendationEngine     │  │
│  │  (pure functions)         │  │
│  └────────────┬──────────────┘  │
│               ▼                 │
│  ┌───────────────────────────┐  │
│  │  ReportWriter             │  │
│  │  (JSON + file output)     │  │
│  └────────────┬──────────────┘  │
│               ▼                 │
│         JSON Report             │
└─────────────────────────────────┘
```

### Thread Safety

- Stage metrics are stored in a `ConcurrentHashMap` with atomic `compute()` updates
- The `RecommendationEngine` is a stateless object with pure functions — inherently thread-safe
- Report generation happens once in `onApplicationEnd`, after all tasks complete

## License

Apache 2.0
