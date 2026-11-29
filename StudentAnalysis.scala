// =====================================================================
// Assignment 1 : Scala Programming and Distributed Data Processing using RDDs
// Title        : Student Academic Performance Analysis Using Apache Spark RDDs
// Subject      : Big Data Analytics (23AID302)
// =====================================================================

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD
import scala.io.StdIn

// ---------------------------------------------------------------------
// Task 1 : Entity class Student
// ---------------------------------------------------------------------
case class Student(studentId: Int, name: String, department: String, semester: Int, marks: Double)

object StudentAnalysis {

  def line(title: String): Unit =
    println(s"\n${"=" * 70}\n $title\n${"=" * 70}")

  def main(args: Array[String]): Unit = {

    // local[*] = run Spark locally using all CPU cores (each core acts as an executor slot)
    val conf = new SparkConf()
      .setAppName("Student Academic Performance Analysis - RDD")
      .setMaster("local[*]")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    // -------------------------------------------------------------------
    // Task 2 : Create multiple Student objects and convert into an RDD
    // -------------------------------------------------------------------
    val students = Seq(
      Student(101, "Arun Kumar",     "CSE",   5, 88),
      Student(102, "Priya Sharma",   "CSE",   5, 92),
      Student(103, "Rahul Verma",    "ECE",   3, 67),
      Student(104, "Sneha Reddy",    "AIDS",  5, 79),
      Student(105, "Karthik Raja",   "MECH",  7, 58),
      Student(106, "Divya Nair",     "AIDS",  5, 95),
      Student(107, "Vignesh S",      "ECE",   3, 74),
      Student(108, "Meera Iyer",     "CSE",   7, 81),
      Student(109, "Sanjay Patel",   "MECH",  5, 69),
      Student(110, "Lakshmi Priya",  "AIDS",  3, 86),
      Student(111, "Harish M",       "EEE",   5, 72),
      Student(112, "Anjali Gupta",   "EEE",   7, 90),
      Student(113, "Naveen Kumar",   "CSE",   3, 63),
      Student(114, "Pooja Menon",    "ECE",   7, 84),
      Student(115, "Surya Prakash",  "AIDS",  7, 77)
    )

    // parallelize() distributes the local collection into 4 partitions
    val studentRDD: RDD[Student] = sc.parallelize(students, numSlices = 4)
    println(s"\nRDD created with ${studentRDD.getNumPartitions} partitions")

    // -------------------------------------------------------------------
    // Task 3 : RDD operations
    // -------------------------------------------------------------------

    // 3a. Display all student records
    line("3a. ALL STUDENT RECORDS")
    println(f"${"ID"}%-6s ${"Name"}%-16s ${"Dept"}%-6s ${"Sem"}%-4s ${"Marks"}%6s")
    studentRDD.collect().foreach { s =>
      println(f"${s.studentId}%-6d ${s.name}%-16s ${s.department}%-6s ${s.semester}%-4d ${s.marks}%6.1f")
    }

    // 3b. Filter students who scored more than 75 marks
    line("3b. STUDENTS WITH MARKS > 75")
    val above75 = studentRDD.filter(_.marks > 75)
    above75.collect().sortBy(-_.marks).foreach(s => println(f"${s.name}%-16s ${s.department}%-6s ${s.marks}%6.1f"))
    println(s"Count = ${above75.count()}")

    // 3c. Total number of students in each department
    line("3c. NUMBER OF STUDENTS IN EACH DEPARTMENT")
    val deptCount = studentRDD.map(s => (s.department, 1)).reduceByKey(_ + _)
    deptCount.sortByKey().collect().foreach { case (d, c) => println(f"$d%-6s : $c") }

    // 3d. Average marks of students (overall + department-wise)
    line("3d. AVERAGE MARKS")
    val totalMarks = studentRDD.map(_.marks).reduce(_ + _)
    val avgMarks   = totalMarks / studentRDD.count()
    println(f"Overall average marks = $avgMarks%.2f")
    println("\nDepartment-wise average:")
    studentRDD.map(s => (s.department, (s.marks, 1)))
      .reduceByKey { case ((m1, c1), (m2, c2)) => (m1 + m2, c1 + c2) }
      .mapValues { case (sum, cnt) => sum / cnt }
      .sortByKey()
      .collect()
      .foreach { case (d, a) => println(f"$d%-6s : $a%.2f") }

    // 3e. Student with the highest marks
    line("3e. STUDENT WITH THE HIGHEST MARKS")
    val topper = studentRDD.reduce((a, b) => if (a.marks >= b.marks) a else b)
    println(s"Topper : ${topper.name} (ID ${topper.studentId}, ${topper.department}, Sem ${topper.semester}) with ${topper.marks} marks")

    // -------------------------------------------------------------------
    // Task 4 : Transformations vs Actions
    // -------------------------------------------------------------------
    line("4. TRANSFORMATIONS vs ACTIONS")
    // Transformations -> return a NEW RDD, nothing executes yet
    val namesUpper = studentRDD.map(_.name.toUpperCase)        // map        (narrow)
    val cseOnly    = studentRDD.filter(_.department == "CSE")   // filter     (narrow)
    val byDept     = studentRDD.groupBy(_.department)           // groupBy    (wide, shuffle)
    println(s"map()     returned : ${namesUpper.getClass.getSimpleName}  -> no job executed")
    println(s"filter()  returned : ${cseOnly.getClass.getSimpleName}  -> no job executed")
    println(s"groupBy() returned : ${byDept.getClass.getSimpleName}  -> no job executed")
    // Actions -> trigger a Spark job and return a value to the driver
    println(s"count()   action   : ${cseOnly.count()}  (job executed)")
    println(s"first()   action   : ${namesUpper.first()}  (job executed)")
    println(s"take(3)   action   : ${namesUpper.take(3).mkString(", ")}  (job executed)")
    println(s"collect() action   : groups = ${byDept.collect().map(g => g._1 + "=" + g._2.size).mkString(", ")}")

    // -------------------------------------------------------------------
    // Task 5 : Lazy evaluation
    // -------------------------------------------------------------------
    line("5. LAZY EVALUATION DEMONSTRATION")
    val counter = sc.longAccumulator("mapCallCounter")

    val t0 = System.currentTimeMillis()
    val pipeline = studentRDD
      .map { s => counter.add(1); s.copy(marks = s.marks + 5) } // grace marks
      .filter(_.marks > 80)
      .map(s => (s.department, s.marks))
    val t1 = System.currentTimeMillis()

    println(s"3 transformations defined in ${t1 - t0} ms")
    println(s"map() function calls so far = ${counter.value}   <-- 0 : nothing has run yet (LAZY)")

    val result = pipeline.collect()                            // ACTION triggers execution
    println(s"After collect(): map() function calls = ${counter.value}   <-- now executed")
    result.foreach { case (d, m) => println(f"  $d%-6s $m%.1f") }

    // -------------------------------------------------------------------
    // Task 6 : DAG / lineage
    // -------------------------------------------------------------------
    line("6. DAG / LINEAGE (toDebugString)")
    val dagRDD = studentRDD
      .filter(_.marks > 60)
      .map(s => (s.department, s.marks))
      .reduceByKey(_ + _)          // shuffle -> new stage
      .sortByKey()                 // shuffle -> new stage
    println(dagRDD.toDebugString)
    println("Indentation change '+-' marks a shuffle boundary = new STAGE in the DAG.")
    dagRDD.collect().foreach(println)

    // Persist example: cached RDD appears in Spark UI -> Storage tab
    val cached = studentRDD.filter(_.marks > 75).cache()
    cached.count()

    // -------------------------------------------------------------------
    // Task 7 : Distribution of tasks
    // -------------------------------------------------------------------
    line("7. HOW SPARK DISTRIBUTES THE WORK")
    println(s"Default parallelism : ${sc.defaultParallelism} (CPU cores used as executor slots)")
    println(s"Partitions of RDD   : ${studentRDD.getNumPartitions} -> 1 task per partition per stage")
    studentRDD.mapPartitionsWithIndex { (idx, it) =>
      val ids = it.map(_.studentId).toList
      Iterator(s"Partition $idx -> ${ids.size} records : ${ids.mkString(",")}")
    }.collect().foreach(println)

    // Keep the app alive so the Spark UI can be examined / screenshotted
    println("\n>>> Spark UI is running at http://localhost:4040  (Jobs, Stages, DAG Visualization, Storage)")
    println(">>> Take your screenshots, then press ENTER here to stop Spark...")
    StdIn.readLine()
    sc.stop()
  }
}
