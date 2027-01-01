/*
 * Copyright 2019 Spotify AB.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.spotify.scio.transforms

import com.google.common.cache.{Cache, CacheBuilder}
import com.google.common.util.concurrent.{Futures, ListenableFuture, MoreExecutors}
import com.spotify.scio.coders.Coder
import com.spotify.scio.testing._
import com.spotify.scio.transforms.BaseAsyncLookupDoFn.CacheSupplier
import com.spotify.scio.transforms.DoFnWithResource.ResourceType
import com.spotify.scio.transforms.JavaAsyncConverters._
import com.spotify.scio.util.TransformingCache.SimpleTransformingCache
import org.apache.beam.sdk.options.PipelineOptions
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver
import org.apache.beam.sdk.transforms.windowing.{BoundedWindow, GlobalWindow, PaneInfo}
import org.apache.beam.sdk.values.{KV, OutputBuilder, TupleTag}
import org.joda.time.Instant

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{
  CompletableFuture,
  CompletionException,
  ConcurrentLinkedQueue,
  Executors,
  ThreadPoolExecutor
}
import scala.collection.mutable.{Buffer => MBuffer}
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

class AsyncLookupDoFnTest extends PipelineSpec {
  private def testDoFn[F, T: Coder](
    doFn: BaseAsyncLookupDoFn[Int, String, AsyncClient, F, T]
  )(tryFn: T => String): Unit = {
    val output = runWithData(1 to 10)(_.parDo(doFn))
      .map(kv => (kv.getKey, tryFn(kv.getValue)))
    output should contain theSameElementsAs (1 to 10).map(x => (x, x.toString))
    ()
  }

  private def testCache[F, T: Coder](
    doFn: BaseAsyncLookupDoFn[Int, String, AsyncClient, F, T]
  )(tryFn: T => String): Unit = {
    AsyncLookupDoFnTest.queue.clear()
    val output = runWithData((1 to 10) ++ (6 to 15))(_.parDo(doFn))
      .map(kv => (kv.getKey, tryFn(kv.getValue)))
    output should contain theSameElementsAs ((1 to 10) ++ (6 to 15)).map(x => (x, x.toString))
    AsyncLookupDoFnTest.queue.asScala.toSet should contain theSameElementsAs (1 to 15)
    AsyncLookupDoFnTest.queue.size() should be <= 20
    ()
  }

  private def testFailure[F, T: Coder](
    doFn: BaseAsyncLookupDoFn[Int, String, AsyncClient, F, T]
  )(tryFn: T => Try[String]): Unit = {
    val output = runWithData(1 to 10)(_.parDo(doFn)).map { kv =>
      val r = tryFn(kv.getValue) match {
        case Success(v)                      => v
        case Failure(e: CompletionException) => e.getCause.getMessage
        case Failure(e)                      => e.getMessage
      }
      (kv.getKey, r)
    }
    output should contain theSameElementsAs (1 to 10).map { x =>
      val prefix = if (x % 2 == 0) "success" else "failure"
      (x, prefix + x.toString)
    }
    ()
  }

  "BaseAsyncLookupDoFn" should "deduplicate simultaneous lookups on the same item" in {
    val n = 100
    val output = runWithData(List.fill(n)(10)) {
      _.parDo(new CountingGuavaLookupDoFn)
        .map(_.getValue.get())
        .map(_.toInt)
    }
    output.max should be < n
  }

  it should "close client" in {
    runWithContext(_.parallelize(Seq(1, 10, 100)).parDo(new ClosableAsyncLookupDoFn))
    ClosableResourceCounters.clientsOpened.get() should be > 0
    ClosableResourceCounters.allResourcesClosed shouldBe true
  }

  it should "propagate element metadata" in {
    runWithContext { sc =>
      // try to use a single bundle so we can check
      // elements flushed in processElement as well as
      // elements flushed in finishBundle
      val data = sc
        .parallelize(Seq[Seq[Int]](1 to 10))
        .flatten
        .timestampBy(x => Instant.ofEpochMilli(x.toLong))
        .parDo(new GuavaLookupDoFn)
        .map(kv => (kv.getKey, kv.getValue))
        .withTimestamp
        .map { case ((k, v), ts) => (k, v.get(), ts.getMillis) }
      data should containInAnyOrder((1 to 10).map(x => (x, x.toString, x.toLong)))
    }
  }

  "GuavaAsyncLookupDoFn" should "work" in {
    testDoFn(new GuavaLookupDoFn)(_.get())
  }

  it should "work with cache" in {
    testCache(new CachingGuavaLookupDoFn)(_.get())
  }

  it should "work with failures" in {
    testFailure(new FailingGuavaLookupDoFn)(_.asScala)
  }

  "JavaAsyncLookupDoFn" should "work" in {
    testDoFn(new JavaLookupDoFn)(_.get())
  }

  it should "work with cache" in {
    testCache(new CachingJavaLookupDoFn)(_.get())
  }

  it should "work with failures" in {
    testFailure(new FailingJavaLookupDoFn)(_.asScala)
  }

  "ScalaAsyncLookupDoFn" should "work" in {
    testDoFn(new ScalaLookupDoFn)(_.get)
  }

  it should "work with cache" in {
    testCache(new CachingScalaLookupDoFn)(_.get)
  }

  it should "work with failures" in {
    testFailure(new FailingScalaLookupDoFn)(identity)
  }

  it should "work with failures on callback" in {
    val errors =
      runWithData(1 to 10)(_.parDo(new CallbackFailingScalaLookupDoFn)).filter(_.getValue.isFailure)
    assert(errors.size == 10)
  }

  it should "wait for pending lookups in finishBundle when other lookups fail" in {
    // ScalaFutureHandlers.waitForFutures used to return as soon as one future failed.
    // finishBundle then flushed before the pending lookups completed and failed the
    // inputCount == outputCount check, instead of emitting a Failure for the failed lookups.
    val lookups = (1 to 10).map(_ -> Promise[String]()).toMap
    val doFn = new PromiseScalaLookupDoFn(lookups)
    doFn.setup()
    doFn.startBundle(null)

    val outputBuffer = MBuffer.empty[(Int, Try[String])]
    def collect(kv: KV[Int, Try[String]]): Unit = {
      outputBuffer += ((kv.getKey, kv.getValue))
      ()
    }
    val outputReceiver = new OutputReceiver[KV[Int, Try[String]]] {
      override def output(output: KV[Int, Try[String]]): Unit = collect(output)
      override def outputWithTimestamp(output: KV[Int, Try[String]], timestamp: Instant): Unit =
        collect(output)
      override def outputWindowedValue(
        output: KV[Int, Try[String]],
        timestamp: Instant,
        windows: java.util.Collection[_ <: BoundedWindow],
        paneInfo: PaneInfo
      ): Unit = collect(output)
      override def builder(value: KV[Int, Try[String]]): OutputBuilder[KV[Int, Try[String]]] =
        this.asInstanceOf[OutputBuilder[KV[Int, Try[String]]]]
    }
    val finishBundleContext = new doFn.FinishBundleContext {
      override def getPipelineOptions: PipelineOptions = null
      override def output[T](
        tag: TupleTag[T],
        output: T,
        timestamp: Instant,
        window: BoundedWindow
      ): Unit = ()
      override def output(
        output: KV[Int, Try[String]],
        timestamp: Instant,
        window: BoundedWindow
      ): Unit = collect(output)
    }

    val timestamp = Instant.ofEpochMilli(0)
    val window: BoundedWindow = GlobalWindow.INSTANCE
    val pane: PaneInfo = PaneInfo.NO_FIRING

    (1 to 10).foreach(doFn.processElement(_, timestamp, window, pane, outputReceiver))
    // lookups 1 to 9 fail once all elements are processed, so their futures are still
    // tracked when the bundle ends; lookup 10 completes while finishBundle is waiting
    (1 to 9).foreach(x => lookups(x).failure(new RuntimeException("failure" + x)))
    val completer = new Thread(() => {
      Thread.sleep(200)
      lookups(10).success("success10")
      ()
    })
    completer.start()
    try {
      noException should be thrownBy doFn.finishBundle(finishBundleContext)
    } finally {
      completer.join(10000)
      doFn.teardown()
    }

    outputBuffer.map { case (k, v) => (k, v.isSuccess) } should contain theSameElementsAs
      (1 to 10).map(x => (x, x == 10))
  }
}

object AsyncLookupDoFnTest {
  val queue: ConcurrentLinkedQueue[Int] = new ConcurrentLinkedQueue[Int]()
}

class AsyncClient {}

/** Returns the count of lookups as the lookup result */
class CountingAsyncClient extends AsyncClient with Serializable {
  @transient private lazy val es = MoreExecutors.listeningDecorator(
    MoreExecutors.getExitingExecutorService(
      Executors
        .newFixedThreadPool(5)
        .asInstanceOf[ThreadPoolExecutor]
    )
  )

  var count: AtomicInteger = new AtomicInteger(0)
  def lookup: ListenableFuture[String] = {
    val cnt = count.addAndGet(1)
    es.submit { () =>
      Thread.sleep(1000)
      cnt.toString
    }
  }
}

class GuavaLookupDoFn extends GuavaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): ListenableFuture[String] =
    Futures.immediateFuture(input.toString)
}

class CachingGuavaLookupDoFn
    extends GuavaAsyncLookupDoFn[Int, String, AsyncClient](100, new TestCacheSupplier) {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): ListenableFuture[String] = {
    AsyncLookupDoFnTest.queue.add(input)
    Futures.immediateFuture(input.toString)
  }
}

class FailingGuavaLookupDoFn extends GuavaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): ListenableFuture[String] =
    if (input % 2 == 0) {
      Futures.immediateFuture("success" + input)
    } else {
      Futures.immediateFailedFuture(new RuntimeException("failure" + input))
    }
}

class CountingGuavaLookupDoFn extends GuavaAsyncLookupDoFn[Int, String, AsyncClient](100) {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = new CountingAsyncClient()
  override def asyncLookup(session: AsyncClient, input: Int): ListenableFuture[String] =
    session.asInstanceOf[CountingAsyncClient].lookup
}

class JavaLookupDoFn extends JavaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): CompletableFuture[String] =
    CompletableFuture.supplyAsync(() => input.toString)
}

class CachingJavaLookupDoFn
    extends JavaAsyncLookupDoFn[Int, String, AsyncClient](100, new TestCacheSupplier) {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): CompletableFuture[String] = {
    AsyncLookupDoFnTest.queue.add(input)
    CompletableFuture.supplyAsync(() => input.toString)
  }
}

class FailingJavaLookupDoFn extends JavaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): CompletableFuture[String] =
    if (input % 2 == 0) {
      CompletableFuture.supplyAsync(() => "success" + input)
    } else {
      val f = new CompletableFuture[String]()
      f.completeExceptionally(new RuntimeException("failure" + input))
      f
    }
}

class ScalaLookupDoFn extends ScalaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): Future[String] =
    Future.successful(input.toString)
}

class CachingScalaLookupDoFn
    extends ScalaAsyncLookupDoFn[Int, String, AsyncClient](100, new TestCacheSupplier) {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): Future[String] = {
    AsyncLookupDoFnTest.queue.add(input)
    Future.successful(input.toString)
  }
}

class FailingScalaLookupDoFn extends ScalaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): Future[String] =
    if (input % 2 == 0) {
      Future.successful("success" + input)
    } else {
      Future.failed(new RuntimeException("failure" + input))
    }
}

class CallbackFailingScalaLookupDoFn extends ScalaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): Future[String] =
    Future.successful("success" + input)
  override def addCallback(
    future: Future[String],
    onSuccess: java.util.function.Function[String, Void],
    onFailure: java.util.function.Function[Throwable, Void]
  ): Future[String] =
    super.addCallback(
      future,
      onSuccess.compose((_: String) =>
        throw new RuntimeException("something went wrong in the init of onSucess")
      ),
      onFailure
    )
}

class PromiseScalaLookupDoFn(lookups: Map[Int, Promise[String]])
    extends ScalaAsyncLookupDoFn[Int, String, AsyncClient]() {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override def getTimeout: java.time.Duration = java.time.Duration.ofSeconds(10)
  override protected def newClient(): AsyncClient = null
  override def asyncLookup(session: AsyncClient, input: Int): Future[String] =
    lookups(input).future
}

private class ClosableAsyncLookupDoFn extends ScalaAsyncDoFn[Int, String, CloseableResource] {
  override def getResourceType: ResourceType = ResourceType.PER_CLASS
  override def processElement(input: Int): Future[String] = Future.successful(input.toString)
  override def createResource(): CloseableResource = new CloseableResource {}
}

// Here we need a custom supplier because guava cache only supports object
// We can overcome by using a TransformingCache and boxing
class TestCacheSupplier extends CacheSupplier[Int, String] {
  override def get(): Cache[Int, String] =
    new SimpleTransformingCache[Int, java.lang.Integer, String](CacheBuilder.newBuilder().build()) {
      override protected def transformKey(key: Int): java.lang.Integer = Int.box(key)
    }
}
