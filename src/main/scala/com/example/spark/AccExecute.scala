package com.example.spark

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, Expression, NamedExpression, Predicate, UnsafeProjection}
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}

/** Physical node for the accelerator. It contains conditions and prpojections. */
case class AccExecute(
    projectList: Seq[NamedExpression],
    conditions: Seq[Expression],
    child: SparkPlan) extends UnaryExecNode {

  override def output: Seq[Attribute] = projectList.map(_.toAttribute)

  override def simpleString(maxFields: Int): String =
    s"$nodeName project=${projectList.mkString("[", ", ", "]")} " +
      s"filter=${conditions.mkString("[", ", ", "]")}"

  override protected def doExecute(): RDD[InternalRow] = {
    val condition = conditions.reduceOption(And)
    val projections = projectList
    val input = child.output

    child.execute().mapPartitionsWithIndex { (partition, rows) =>
      val predicate = condition.map(c => Predicate.create(c, input))
      predicate.foreach(_.initialize(partition))
      val project = UnsafeProjection.create(projections, input)
      project.initialize(partition)

      rows.filter(row => predicate.forall(_.eval(row))).map(project)
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): AccExecute =
    copy(child = newChild)
}
