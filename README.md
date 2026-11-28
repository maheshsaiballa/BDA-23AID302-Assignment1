# Assignment 1 – Student Academic Performance Analysis Using Apache Spark RDDs

**Run:** open this folder in VS Code → `sbt run` → screenshots at http://localhost:4040 → press ENTER.

## Task-to-code map (`src/main/scala/StudentAnalysis.scala`)
| Task | Implementation |
|---|---|
| 1. Entity class | `case class Student(studentId, name, department, semester, marks)` |
| 2. Objects → RDD | 15 `Student` objects, `sc.parallelize(students, 4)` |
| 3a. Display all | `collect().foreach` |
| 3b. Marks > 75 | `filter(_.marks > 75)` |
| 3c. Students per department | `map(s => (dept, 1)).reduceByKey(_ + _)` |
| 3d. Average marks | `map(_.marks).reduce(_+_) / count()`; department-wise with `reduceByKey` on `(sum, count)` |
| 3e. Topper | `reduce((a,b) => if (a.marks >= b.marks) a else b)` |
| 4. Transformations vs actions | `map`, `filter`, `groupBy` vs `count`, `first`, `take`, `collect` |
| 5. Lazy evaluation | accumulator stays **0** after 3 transformations, becomes **15** only after `collect()` |
| 6. DAG | `toDebugString` + Spark UI → Jobs → DAG Visualization |
| 7. Distribution | `mapPartitionsWithIndex` shows which records sit in which partition |

## Expected key results
- Students > 75 marks: **9** (Divya 95, Priya 92, Anjali 90, Arun 88, Lakshmi 86, Pooja 84, Meera 81, Sneha 79, Surya 77)
- Department counts: AIDS 4, CSE 4, ECE 3, EEE 2, MECH 2
- Overall average: **78.33**
- Topper: **Divya Nair (AIDS) – 95**

## 4. Transformations vs Actions
| | Transformation | Action |
|---|---|---|
| Returns | a new RDD | a value to the driver (or writes output) |
| Executes? | No – only records lineage (lazy) | Yes – triggers a Spark **job** |
| Examples used | `map`, `filter`, `groupBy`, `reduceByKey`, `sortByKey`, `mapValues` | `collect`, `count`, `first`, `take`, `reduce` |
| Types | **Narrow** (`map`, `filter`: each output partition needs one input partition, no data movement) and **Wide** (`groupBy`, `reduceByKey`, `sortByKey`: data **shuffled** across partitions) | – |

## 5. Lazy evaluation – observation
After defining `map → filter → map`, the program prints `map() function calls so far = 0`, and the Spark UI Jobs tab shows no new job. Only when `collect()` is called does the counter become 15 (one call per student) and a job appears. Benefits: Spark sees the whole chain before running it, so it **pipelines** narrow transformations into one stage (each record passes through all three functions in a single pass), avoids storing intermediate results, and skips work that is never used.

## 6. DAG
`toDebugString` output (read bottom-up) shows `ParallelCollectionRDD → MapPartitionsRDD (filter) → MapPartitionsRDD (map) → ShuffledRDD (reduceByKey) → ShuffledRDD (sortByKey)`. Every change of indentation (`+-`) is a **shuffle boundary**. The DAGScheduler cuts the graph at shuffle boundaries into **stages**: here Stage 0 = parallelize+filter+map (+ map-side combine), Stage 1 = reduceByKey, Stage 2 = sortByKey. In the Spark UI (Jobs → click a job → DAG Visualization) the same stages appear as boxes joined by shuffle arrows. Lineage also gives **fault tolerance**: a lost partition is recomputed from its parents.

## 7. How Spark distributes the processing
1. The **driver** program (our `main`) creates the `SparkContext`, builds the RDD lineage and, on an action, the **DAGScheduler** splits it into stages.
2. Each stage is turned into **tasks – one per partition** (our RDD has 4 partitions → 4 tasks per stage).
3. The **TaskScheduler** sends tasks to **executors** through the **cluster manager** (Standalone, YARN, Kubernetes; here `local[*]` = executor threads on all CPU cores of one machine).
4. Executors run tasks in parallel on their partition of data, keep cached partitions in memory, and write shuffle files for wide transformations; the next stage's tasks fetch those shuffle blocks.
5. Results of actions are sent back to the driver. Failed tasks are retried on another executor; lost data is rebuilt from lineage.
