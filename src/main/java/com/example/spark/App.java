package com.example.spark;

import org.apache.spark.sql.SparkSession;

public class App {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("spark-example")
                .master("local[*]")
                .getOrCreate();

        try {
            System.out.println("Spark " + spark.version() + " started");
            // TODO: example logic goes here
        } finally {
            spark.stop();
        }
    }
}
