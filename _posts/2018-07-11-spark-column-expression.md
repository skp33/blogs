---
title: "Evaluating Column Expressions Without a DataFrame in Apache Spark"
layout: single
classes: wide
tags: [spark, scala]

excerpt: "This post explains a Spark feature that lets you evaluate column expressions without creating a DataFrame."

published: true
comments: true
---
Spark is a de-facto choice for ETL and data pipelines. During development, we often need to write tests for complex column expressions and UDFs.

In this post, I will show how I use the `eval()` method to test expressions and UDFs without creating a DataFrame or running a full Spark application.

Let me explain with a few simple examples:

```scala
scala> :paste
// Entering paste mode (ctrl-D to finish)

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.array_contains
import org.apache.spark.sql.functions.split
def checkDevice(device: Column) = array_contains(split(device, ","), "mobile")

// Exiting paste mode, now interpreting.

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.array_contains
import org.apache.spark.sql.functions.split
checkDevice: (device: org.apache.spark.sql.Column)org.apache.spark.sql.Column

scala> checkDevice(lit("mobile,desktop")).expr.eval()
res3: Any = true

scala> checkDevice(lit("mobiles,desktop")).expr.eval()
res4: Any = false
```

Here is another example where I evaluate a UDF:

```scala
scala> :paste
// Entering paste mode (ctrl-D to finish)

import org.apache.spark.sql.functions.udf
val cleanColumn = udf{ (str: String) => {
    str.toLowerCase.replaceAll("\\W", " ").replaceAll("\\s+", " ").trim.split(" ").filter(w => w.size > 2).distinct
}}

// Exiting paste mode, now interpreting.

import org.apache.spark.sql.functions.udf
cleanColumn: org.apache.spark.sql.expressions.UserDefinedFunction = UserDefinedFunction(<function1>,ArrayType(StringType,true),Some(List(StringType)))

scala> cleanColumn(lit("   here is a test string ... ")).expr.eval()
res5: Any = [here,test,string]
```

The key point is that you can evaluate a column expression or UDF without using a DataFrame. This is especially useful in test-driven development, where you want fast feedback while iterating on logic.
