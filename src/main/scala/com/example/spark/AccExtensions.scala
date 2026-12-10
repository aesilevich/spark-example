package com.example.spark

import org.apache.spark.sql.SparkSessionExtensions

/**
 * Entry point for our Catalyst customizations.
 *
 * Registered via the `spark.sql.extensions` config, which takes the class name.
 * Spark instantiates it and calls apply() once per SparkSession.
 */
class AccExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(ext: SparkSessionExtensions): Unit = {
    // Injected strategies run before the built-in strategies.
    ext.injectPlannerStrategy(_ => AccExecuteRule)
  }
}
