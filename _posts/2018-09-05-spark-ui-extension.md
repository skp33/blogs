---
title: "How to Extend Spark UI"
layout: single
classes: wide
tags: [spark, scala]

excerpt: "In this post, I add a new tab in Spark UI to display custom details about a Spark application."

published: true
comments: true
---

Spark provides many developer-friendly features, and one of the most useful is its UI (Spark UI).
It shows a wide range of runtime information, including running jobs, stages, tasks, memory usage,
and more.

When building Spark applications, you may also want to display additional application-specific
details. In many cases, creating a separate UI module just for these basic metrics is unnecessary.

Spark already provides extension points that let you add and visualize custom details inside
the existing Spark UI.

Let's take an example where we want to show DataFrame schema information in Spark UI.

For this, we need three components:

- First, a data object to store the details we want to display in the UI, and update those details as needed.

    ```scala
    object Utility {
      val allSchema: ConcurrentMap[String, String] = new ConcurrentHashMap[String, String]()
    
      implicit class DataFrameSchema[T](df: Dataset[T]) {
        def registerSchema: Dataset[T] = {
            schemas.put(Thread.currentThread().getStackTrace.slice(2,4).mkString("\n"), df.schema
              .treeString)
          df
        }
      }
    }
    ```

    Here, the __allSchema__ map stores schema details, and the __registerSchema__ function updates it.

- Second, a class that extends __WebUIPage__, where you define the HTML rendering logic.

    ```scala
    class DataFrameSchemaUIPage(parent: ExtendedUIServer) extends WebUIPage("") with Logging {
    
      /** Render the page */
      def render(request: HttpServletRequest): Seq[Node] = {
        import scala.collection.JavaConversions._
    
        val content = <h4>The below table shows registered dataframes on the left, with there schemas on the
            right.</h4>
            <br/>
          <div>
            <table class="table table-bordered table-condensed" id="task-summary-table">
              <thead>
                <tr style="background-color: rgb(255, 255, 255);">
                  <th width="50%" class="">DataFrame</th>
                  <th width="50%" class="">Schema</th>
                </tr>
              </thead>
              <tbody>
                {Utility.schemas.map(x =>
                <tr style="background-color: rgb(249, 249, 249);">
                  <td>{s"${x._1}"}</td>
                  <td><pre>{s"${x._2}"}</pre></td>
                </tr>)}
              </tbody>
              <tfoot></tfoot>
            </table>
          </div>
    
        UIUtils.headerSparkPage(
          "This is the extension to Spark UI to display custom information about your application.",
          content, parent)
      }
    }
    ```

    This class contains the full rendering logic for your HTML page.

- Third, attach your custom page to the existing Spark UI.

    ```scala
    class ExtendedUIServer(sparkContext: SparkContext)
      extends SparkUITab(getSparkUI(sparkContext), "dataframeschema")
        with Logging {
    
      override val name = "Dataframe Schema"
    
      val parent: SparkUI = getSparkUI(sparkContext)
    
      attachPage(new DataFrameSchemaUIPage(this))
      parent.attachTab(this)
    
      def detach() {
        getSparkUI(sparkContext).detachTab(this)
      }
    }
    
    object ExtendedUIServer {
      def getSparkUI(sparkContext: SparkContext): SparkUI = {
        sparkContext.ui.getOrElse {
          throw new SparkException("Parent SparkUI to attach this tab to not found!")
        }
      }
    }
    ```

    Here, the page is attached using __attachPage(new DataFrameSchemaUIPage(this))__.

That is it. You are now ready to run and test your custom Spark UI page.

```scala
object TestUIExtension {
  def main(args: Array[String]): Unit = {
    val spark = ...

    new ExtendedUIServer(spark.sparkContext)

    import spark.implicits._
    import Utility._
    Seq("1").toDF("id").registerSchema
    println("First Dataframe")
    Thread.sleep(10000)

    import org.apache.spark.sql.functions.count
    Seq(("1", 1)).toDF("id", "count").groupBy("id").agg(count("id") as "count")
      .registerSchema
    println("Second Dataframe")

    Seq("1").toDF("otherId").distinct().registerSchema.show
    println("Third Dataframe")
    Thread.sleep(60000)
    println("Test Done ..")
  }
}
```

As a first step, create an instance of __ExtendedUIServer__, which attaches and renders your page.
Then call __registerSchema__, which adds each DataFrame schema to the UI page.

For full code, visit the [GitHub repository for this post](https://github.com/kaushalp-ai/spark-ui-extension).
