---
title: "Integrating REST Services with Apache Spark Without a Web Server"
layout: single
classes: wide
tags: [spark, scala]

excerpt: "This post explains how to enable a basic REST API in your Spark application with minimal code."

published: true
comments: true
---

There are many use cases where you need a web service layer so users can trigger actions dynamically.

How does that work with Spark?

In Spark applications, you may need to perform runtime operations such as triggering a job, changing configuration values, or handling other application-specific tasks.

To achieve this, we can integrate a REST framework like Jersey, which exposes API endpoints for these operations.

When a Spark application starts, it already opens a UI port. By default, that port is __4040__, and Spark exposes a few REST APIs there for job, stage, task, and environment details.

For more information, see [Spark Monitoring](https://spark.apache.org/docs/latest/monitoring.html#rest-api).

So instead of deploying a separate web server, we can reuse this Spark capability and add our own REST APIs.

If you look at the [__getServletHandler__](https://github.com/apache/spark/blob/v2.2.0/core/src/main/scala/org/apache/spark/status/api/v1/ApiRootResource.scala#L238)
method in __org.apache.spark.status.api.v1.ApiRootResource__, you can see how Spark wires Jersey handlers.

```scala
  def getServletHandler(uiRoot: UIRoot): ServletContextHandler = {
    val jerseyContext = new ServletContextHandler(ServletContextHandler.NO_SESSIONS)
    jerseyContext.setContextPath("/api")
    val holder: ServletHolder = new ServletHolder(classOf[ServletContainer])
    holder.setInitParameter(ServerProperties.PROVIDER_PACKAGES, "org.apache.spark.status.api.v1")
    UIRootFromServletContext.setUiRoot(jerseyContext, uiRoot)
    jerseyContext.addServlet(holder, "/*")
    jerseyContext
  }
```

Spark provides the __org.apache.spark.status.api.v1__ package for Jersey REST integration. If you implement a REST API within this package, it is automatically registered with Jersey.

Let's write a simple REST API.

```scala
package org.apache.spark.status.api.v1

import javax.ws.rs.{GET, Path, PathParam, Produces}
import javax.ws.rs.core.MediaType

@Path("/custom")
class TestService extends {
  @GET
  @Path("sum/{x}/{y}")
  @Produces(Array(MediaType.APPLICATION_JSON))
  def getApplicationList(
                          @PathParam("x") x: Int,
                          @PathParam("y") y: Int): Int = {
    x+y
  }
}
```

Once your Spark context is up, call this API using [http://localhost:4040/api/custom/sum/43/8897](http://localhost:4040/api/custom/sum/43/8897).

So far, this works well. But what if you want to create services in your own package?

There is a workaround for that too. See the code below:

```scala
package org.apache.spark.rest

import org.apache.spark.{SparkContext, SparkException}
import org.apache.spark.internal.Logging
import org.apache.spark.ui.SparkUI
import org.eclipse.jetty.servlet.{ServletContextHandler, ServletHolder}
import org.glassfish.jersey.server.ServerProperties
import org.glassfish.jersey.servlet.ServletContainer

class RestAPI {
  def getServletHandler: ServletContextHandler = {
    val jerseyContext = new ServletContextHandler(ServletContextHandler.NO_SESSIONS)
    jerseyContext.setContextPath("/rest")

    val holder: ServletHolder = new ServletHolder(classOf[ServletContainer])
    holder.setInitParameter(ServerProperties.PROVIDER_PACKAGES, "org.apache.spark.rest.services")

    jerseyContext.addServlet(holder, "/*")
    jerseyContext
  }
}

object RestAPI extends Logging {
  def getSparkUI(sparkContext: SparkContext): SparkUI = {
    sparkContext.ui.getOrElse {
      throw new SparkException("Parent SparkUI to attach this tab to not found!")
    }
  }

  def apply(sparkContext: SparkContext): Unit = attach(sparkContext)

  def attach(sparkContext: SparkContext): Unit = {
    getSparkUI(sparkContext).attachHandler(new RestAPI().getServletHandler)
    logInfo("Started rest-server")
  }

  def detach(sparkContext: SparkContext): Unit = {
    getSparkUI(sparkContext).detachHandler(new RestAPI().getServletHandler)
    logInfo("Stopped rest-server")
  }
}
```

After that, call the __attach(sparkContext: SparkContext)__ method in your code to start the API.

This approach lets you build basic REST features directly inside your Spark application.

For full code, visit the [GitHub repository for this post](https://github.com/kaushalp-ai/spark-rest).
