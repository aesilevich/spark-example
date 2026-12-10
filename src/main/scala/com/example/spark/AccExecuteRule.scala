package com.example.spark

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Attribute, EqualTo, Expression, Literal, NamedExpression, PredicateHelper, Subtract}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project}
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}

/** Planner strategy. It replaces supported Project and Filter nodes with AccExecute. */
object AccExecuteRule extends SparkStrategy with PredicateHelper {
  val calls = new AtomicInteger()

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    calls.incrementAndGet()
    plan match {
      case Project(projectList, Filter(condition, child))
          if isSupportedProjectList(projectList) && isSupportedFilter(condition) =>
        AccExecute(projectList, splitConjunctivePredicates(condition), planLater(child)) :: Nil

      case Project(projectList, child) if isSupportedProjectList(projectList) =>
        AccExecute(projectList, Nil, planLater(child)) :: Nil

      case Filter(condition, child) if isSupportedFilter(condition) =>
        AccExecute(child.output, splitConjunctivePredicates(condition), planLater(child)) :: Nil

      case _ => Nil
    }
  }

  /** Returns true if all parts of the AND condition are supported. */
  def isSupportedFilter(condition: Expression): Boolean =
    splitConjunctivePredicates(condition).forall(isSupportedCondition)

  /** Returns true if all projections are supported. */
  def isSupportedProjectList(projectList: Seq[NamedExpression]): Boolean =
    projectList.forall(isSupportedProjection)

  /** Returns true if the condition is supported: an equality of two supported values. */
  def isSupportedCondition(e: Expression): Boolean = e match {
    case EqualTo(left, right) => isSupportedValue(left) && isSupportedValue(right)
    case _ => false
  }

  /** Returns true if the projection is supported: a column, or a supported value with a name. */
  def isSupportedProjection(e: NamedExpression): Boolean = e match {
    case a: Attribute => isSupportedValue(a)
    case Alias(child, _) => isSupportedValue(child)
    case _ => false
  }

  /** Returns true if the value is supported: columns, literals, + and -. */
  def isSupportedValue(e: Expression): Boolean = e match {
    case _: Attribute => true
    case _: Literal => true
    case Add(left, right, _) => isSupportedValue(left) && isSupportedValue(right)
    case Subtract(left, right, _) => isSupportedValue(left) && isSupportedValue(right)
    case _ => false
  }
}
