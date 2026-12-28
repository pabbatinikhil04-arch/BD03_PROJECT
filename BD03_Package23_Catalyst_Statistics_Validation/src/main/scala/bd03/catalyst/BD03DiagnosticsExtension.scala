package bd03.catalyst

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule

/**
 * Read-only Spark 3.5 Catalyst optimizer hook for BD-03 diagnostics.
 * It records the largest Join/Aggregate counts observed by the optimizer rule
 * and returns the original logical plan unchanged. It does NOT select or rewrite
 * a join strategy, partitioner, exchange, or AQE decision.
 */
class BD03DiagnosticsExtension extends (SparkSessionExtensions => Unit) with Serializable {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule((session: SparkSession) => new BD03PlanAuditRule(session))
  }
}

private class BD03PlanAuditRule(session: SparkSession) extends Rule[LogicalPlan] with Serializable {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    val joins = plan.collect { case _: Join => 1 }.size
    val aggregates = plan.collect { case _: Aggregate => 1 }.size
    if (joins > 0 || aggregates > 0) {
      BD03PlanAuditRule.increment("bd03.catalyst.audit.calls")
      BD03PlanAuditRule.updateMax("bd03.catalyst.audit.max_joins", joins)
      BD03PlanAuditRule.updateMax("bd03.catalyst.audit.max_aggregates", aggregates)
      System.setProperty("bd03.catalyst.audit.app_id", session.sparkContext.applicationId)
      System.setProperty("bd03.catalyst.audit.rule_name", "BD03PlanAuditRule")
    }
    plan
  }
}

private object BD03PlanAuditRule {
  def increment(key: String): Unit = synchronized {
    val prior = Option(System.getProperty(key)).map(_.toInt).getOrElse(0)
    System.setProperty(key, (prior + 1).toString)
  }
  def updateMax(key: String, value: Int): Unit = synchronized {
    val prior = Option(System.getProperty(key)).map(_.toInt).getOrElse(0)
    if (value > prior) System.setProperty(key, value.toString)
  }
}
