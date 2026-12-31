# Apache Spark with Java — Beginner to Expert

The ultimate goal is to be able to:

- Develop production-grade Spark applications using Java.
- Understand how Spark distributes computations across machines.
- Understand what happens internally when you execute a Spark job.
- Diagnose performance bottlenecks and optimize large-scale computations.
- Integrate Spark with Kafka, Spring Boot, Airflow, and databases.
- Design scalable batch and real-time data pipelines.
- Answer senior-level Spark and distributed systems interview questions.
  Throughout this course, we'll use Java as our primary programming language, with SQL where appropriate.

## 1. Learning roadmap

I would divide the entire course into eight phases, covering approximately 47 lessons.

| Phase | Topic                                  | Level                 | Estimated time |
| ----- | -------------------------------------- | --------------------- | -------------- |
| 1     | Spark fundamentals and architecture    | Beginner              | 1 week         |
| 2     | RDD and functional programming         | Beginner              | 1 week         |
| 3     | DataFrame, Dataset and Spark SQL       | Intermediate          | 2 weeks        |
| 4     | Spark execution internals              | Intermediate–Advanced | 2 weeks        |
| 5     | Performance tuning and optimization    | Advanced              | 2 weeks        |
| 6     | Structured Streaming and Kafka         | Advanced              | 2 weeks        |
| 7     | Production architecture and deployment | Advanced              | 1–2 weeks      |
| 8     | Spark internals and system design      | Expert                | 2–3 weeks      |

Approximately 12–15 weeks at 1–2 hours per day, depending on how deeply you explore the internals.

### Phase 1 — Spark fundamentals

| Lesson | Topic                                                             |
| ------ | ----------------------------------------------------------------- |
| 1      | Why Spark exists and what problems it solves                      |
| 2      | Hadoop, MapReduce, HDFS and Spark                                 |
| 3      | Spark architecture — Driver, Executor, Worker and Cluster Manager |
| 4      | Setting up Java, Maven and Spark locally                          |
| 5      | Building and executing your first Spark application               |

### Phase 2 — RDD fundamentals

| Lesson | Topic                                                                     |
| ------ | ------------------------------------------------------------------------- |
| 6      | RDD, immutability, partitioning and lineage                               |
| 7      | Transformations and actions, lazy evaluation                              |
| 8      | `map`, `flatMap`, `filter`, `reduce` and `mapPartitions`                  |
| 9      | JavaPairRDD, `reduceByKey`, `groupByKey`, `aggregateByKey`                |
| 10     | Joins, partitioners, sorting and distributed aggregation                  |
| 11     | Caching, persistence, checkpointing, broadcast variables and accumulators |

### Phase 3 — DataFrame, Dataset and Spark SQL

| Lesson | Topic                                            |
| ------ | ------------------------------------------------ |
| 12     | RDD vs DataFrame vs Dataset                      |
| 13     | Schema, Row, Encoder and JavaBean                |
| 14     | DataFrame transformations and built-in functions |
| 15     | Aggregation, joins and window functions          |
| 16     | Spark SQL and temporary views                    |
| 17     | CSV, JSON, Parquet, ORC and JDBC                 |
| 18     | Catalyst Optimizer and query execution plans     |

### Phase 4 — Spark execution internals

| Lesson | Topic                                                    |
| ------ | -------------------------------------------------------- |
| 19     | Jobs, stages, tasks and DAGs                             |
| 20     | Narrow dependencies vs wide dependencies                 |
| 21     | Shuffle — write, network transfer, read and spill        |
| 22     | DAGScheduler, TaskScheduler and task execution           |
| 23     | Spark memory management, JVM heap and garbage collection |
| 24     | Fault tolerance, lineage and speculative execution       |

### Phase 5 — Performance optimization

| Lesson | Topic                                                         |
| ------ | ------------------------------------------------------------- |
| 25     | Partition sizing, `repartition` and `coalesce`                |
| 26     | Broadcast hash join, sort-merge join and shuffled hash join   |
| 27     | Data skew, salting and hot keys                               |
| 28     | Predicate pushdown, column pruning and partition pruning      |
| 29     | Adaptive Query Execution (AQE)                                |
| 30     | Spark UI, performance troubleshooting and resource allocation |

### Phase 6 — Real-time processing

| Lesson | Topic                                                       |
| ------ | ----------------------------------------------------------- |
| 31     | Structured Streaming architecture and micro-batches         |
| 32     | Kafka integration, offsets and checkpointing                |
| 33     | Event time, processing time, windows and watermarks         |
| 34     | Stateful processing and streaming joins                     |
| 35     | Delivery guarantees, idempotency and exactly-once semantics |

### Phase 7 — Production engineering

| Lesson | Topic                                                   |
| ------ | ------------------------------------------------------- |
| 36     | Spark Standalone, YARN and Kubernetes                   |
| 37     | `spark-submit`, application packaging and configuration |
| 38     | Airflow orchestration and DAG dependencies              |
| 39     | Spring Boot integration and job submission              |
| 40     | Data lakes, Apache Iceberg and Delta Lake               |
| 41     | Testing, monitoring, CI/CD and failure recovery         |

### Phase 8 — Expert-level Spark

| Lesson | Topic                                                  |
| ------ | ------------------------------------------------------ |
| 42     | Spark source code and internal architecture            |
| 43     | Tungsten, UnsafeRow and whole-stage code generation    |
| 44     | ShuffleManager, BlockManager and external sorting      |
| 45     | Dynamic resource allocation and scheduling             |
| 46     | Large-scale system design and architectural trade-offs |
| 47     | Senior Spark engineer interview preparation            |

## 2. Projects we will build

Instead of using only standard word-count examples, we'll progressively build a financial transaction processing platform, which should be familiar given my bank experience.

| Project | Description                            | Concepts                               |
| ------- | -------------------------------------- | -------------------------------------- |
| 1       | Transaction data cleansing             | RDD, map, filter                       |
| 2       | Daily account transaction summary      | PairRDD, aggregation                   |
| 3       | Financial reporting engine             | DataFrame, SQL, window functions       |
| 4       | Large-scale transaction reconciliation | Joins, partitioning, optimization      |
| 5       | Real-time transaction monitoring       | Kafka, Structured Streaming            |
| 6       | End-to-end financial data platform     | Spring Boot, Spark, Airflow, data lake |

Our final architecture will look something like this.

```Mermaid
flowchart TD
    A[Client Applications] --> B[Spring Boot Microservices]
    B --> C[(PostgreSQL)]
    B --> D[Kafka]

    D --> E[Spark Structured Streaming]
    E --> F[(Redis)]
    E --> G[(Data Lake)]

    C --> H[Spark Batch Processing]
    G --> H

    I[Airflow] --> H

    H --> J[(Analytics Database)]
    J --> K[Reporting API]
    F --> L[Real-time Monitoring API]
```

By the end, you should understand the responsibility of every component and how they work together.
