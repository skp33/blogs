---
title: "Updating Spark Table Metadata in append mode"
layout: single
classes: wide
tags: [spark, scala]

excerpt: "This post explains how to modify Spark table metadata, including in append mode."

published: true
comments: true
---

Spark supports adding metadata to table schemas. Metadata can be a number, string, or array, and you can use it to store table-specific statistics or aggregation details.

For example:

- how many classes exist in a feature column,
- what the maximum date is in a date column.

Once persisted, these details can be reused for downstream processing whenever the table is read in the future.

Let's walk through an example:

```scala
val data = Seq((12, 20180411), (5, 20180411), (11, 20180411), (2, 20180412), (29, 20180413),
    (31, 20180414), (18, 20180415), (2, 20180412), (31, 20180413), (8, 20180416), (29, 20180413),
    (31, 20180414), (8, 20180415), (2, 20180412), (23, 20180413), (51, 20180414), (15, 20180415))
    
val orders = data.toDF("order id", "date")
val maxDate = orders.agg(max("date")).as[Int].take(1)(0)

import org.apache.spark.sql.types.{Metadata, MetadataBuilder}
val metadata: Metadata = new MetadataBuilder().putLong("max_dt", maxDate).build

orders.groupBy('date as("date", metadata)).agg(count("order id") as "order_count")
  .write.saveAsTable("daily_order_count")

val tillProcessDate = sparkSession.read.table("daily_order_count")
  .schema("date").metadata.getLong("max_dt")
```

In the example above, I first create a dataset, compute `maxDate`, and then add it to a metadata instance.

That metadata is attached to the schema of the table being written. Later, we can read the metadata from the table schema and use it in processing logic.

This is a simple way to persist table-level details in schema metadata.

In the example below, I update the metadata:

```scala
val moreOrders = (data ++ Seq((2, 20180417), (41, 20180417), (25, 20180417),
  (41, 20180418), (25, 20180418))).toDF("order id", "date")

val maxDate = moreOrders.agg(max("date")).as[Int].take(1)(0)

import org.apache.spark.sql.types.{Metadata, MetadataBuilder}
val metadata: Metadata = new MetadataBuilder().putLong("max_dt", maxDate).build

moreOrders.groupBy('date as("date", metadata)).agg(count("order id") as "order_count")
  .write.mode("overwrite").saveAsTable("daily_order_count")

val tillProcessDate = spark.read.table("daily_order_count")
  .schema("date").metadata.getLong("max_dt")
```

You may notice that I used **overwrite** mode. This updates both data and schema based on the values you provide.

But what about append mode?

In many cases, you do not want to replace existing data; you only want to append new rows with updated metadata. Spark has a limitation here: in append mode, metadata is not updated and old metadata values are retained.

Here is one way to update metadata in append workflows in Spark 2.2.

```scala
package org.apache.spark.sql

import scala.language.implicitConversions
import org.apache.spark.sql.types.StructType

object UpdateSparkMetadata {
  def alterTableSchema(_table: String, schema: StructType)(implicit spark: SparkSession): Unit = {
    spark.sessionState.catalog.alterTableSchema(
      spark.sessionState.sqlParser.parseTableIdentifier(_table), schema
    )
  }
}
```

In the example above, I created an object under the **org.apache.spark.sql** package.

This package exposes the developer API `sessionState`, which includes `SessionCatalog` and the `alterTableSchema` method. The method accepts a `TableIdentifier` and a `StructType` schema.

```scala
val moreOrders = (data ++ Seq((2, 20180417), (41, 20180417), (25, 20180417),
  (41, 20180418), (25, 20180418))).toDF("order id", "date")

val maxDate = moreOrders.agg(max("date")).as[Int].take(1)(0)

import org.apache.spark.sql.types.{Metadata, MetadataBuilder}
val metadata: Metadata = new MetadataBuilder().putLong("max_dt", maxDate).build

val orderAgg = moreOrders.groupBy('date as("date", metadata)).agg(count("order id") as "order_count")
orderAgg.write.mode("overwrite").saveAsTable("daily_order_count")

val tillProcessDate = spark.read.table("daily_order_count")
  .schema("date").metadata.getLong("max_dt")
  org.apache.spark.sql.UpdateSparkMetadata.alterTableSchema("daily_order_count", orderAgg.schema)
```

After calling this method with the required arguments, Spark updates the table schema metadata explicitly.

I hope you find this useful. For complete code, check the [GitHub repository for this post](https://www.github.com/kaushalp-ai/update-spark-table-metadata).

