package org.apache.spark.sql.execution

import org.apache.spark.sql.classic.SparkSession

object InspectPlanner {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local[1]").getOrCreate()
    try {
      println("== Strategies ==")
      spark.sessionState.planner.strategies.foreach(s => println(s.getClass.getName))
      println("== Preparation rules ==")
      org.apache.spark.sql.execution.QueryExecution
        .preparations(spark, None, false)
        .foreach(r => println(r.ruleName))
    } finally spark.stop()
  }
}
