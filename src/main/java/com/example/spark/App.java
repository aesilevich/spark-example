package com.example.spark;

import static org.apache.spark.sql.functions.col;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class App {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("spark-example")
                .master("local[*]")
                .config("spark.sql.extensions", AccExtensions.class.getName())
                .getOrCreate();

        try {
            System.out.println("Spark " + spark.version() + " started");

            Dataset<Row> df = spark.range(0, 100)
                    .withColumn("k", col("id").plus(1))
                    .filter(col("id").equalTo(50))
                    .groupBy("k")
                    .count();

            df.explain("extended");

            System.out.println("AccExecuteRule was called after explain " + AccExecuteRule.calls().get() + " times");

            df.show();

            System.out.println("AccExecuteRule was called after show " + AccExecuteRule.calls().get() + " times");
        } finally {
            spark.stop();
        }
    }
}
