/*
 * Copyright 2027 Spotify AB.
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

import com.spotify.scio.testing._
import com.spotify.scio.transforms.DoFnWithResource.ResourceType
import com.spotify.scio.values.SCollection
import org.apache.beam.sdk.Pipeline
import org.apache.beam.sdk.runners.TransformHierarchy
import org.apache.beam.sdk.state.ValueState
import org.apache.beam.sdk.testing.TestStream
import org.apache.beam.sdk.transforms.display.DisplayData
import org.apache.beam.sdk.util.SerializableUtils
import org.apache.beam.sdk.values.TimestampedValue
import org.joda.time.{Duration, Instant}

import scala.collection.mutable
import scala.concurrent.Future
import scala.jdk.CollectionConverters._

class DeduplicateWithinDoFnTest extends PipelineSpec {
  private val ttl = Duration.standardMinutes(10)

  private def at(key: String, value: Int, millis: Long = 0L): TimestampedValue[(String, Int)] =
    TimestampedValue.of((key, value), new Instant(millis))

  private def heldBack(
    duplicates: SCollection[(String, (Int, Instant))]
  ): SCollection[(String, Int)] =
    duplicates.map { case (k, (v, _)) => (k, v) }

  "DeduplicateWithinDoFn" should "output the first value of each key and hold back later ones" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .addElements(at("a", 2), at("b", 3))
        .advanceWatermarkToInfinity()
      val (first, duplicates) = sc.testStream(stream).deduplicateWithin(ttl)
      first should containInAnyOrder(Seq(("a", 1), ("b", 3)))
      heldBack(duplicates) should containInAnyOrder(Seq(("a", 2)))
    }
  }

  it should "report with each duplicate the time at which the first value was seen" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .advanceProcessingTime(Duration.standardMinutes(1))
        .addElements(at("a", 2))
        .advanceProcessingTime(ttl)
        .addElements(at("a", 3))
        .advanceProcessingTime(Duration.standardMinutes(1))
        .addElements(at("a", 4))
        .advanceWatermarkToInfinity()
      val (first, duplicates) = sc.testStream(stream).deduplicateWithin(ttl)
      first should containInAnyOrder(Seq(("a", 1), ("a", 3)))
      // value 2 was held back by value 1, and value 4 by value 3, seen 11 minutes later
      val seen = duplicates.map { case (_, (v, firstSeen)) => (v, firstSeen.getMillis) }
      seen should satisfy[(Int, Long)] { xs =>
        val millis = xs.toMap
        millis.keySet == Set(2, 4) &&
        millis(4) - millis(2) == Duration.standardMinutes(11).getMillis
      }
    }
  }

  it should "output a key again once the TTL has passed" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .advanceProcessingTime(ttl.plus(Duration.standardSeconds(1)))
        .addElements(at("a", 2))
        .advanceWatermarkToInfinity()
      val (first, duplicates) = sc.testStream(stream).deduplicateWithin(ttl)
      first should containInAnyOrder(Seq(("a", 1), ("a", 2)))
      duplicates should beEmpty
    }
  }

  it should "expire a key when the TTL has passed but the timer has not fired yet" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        // exactly the TTL: the timer is due, and the runner fires it only once time is past it
        .advanceProcessingTime(ttl)
        .addElements(at("a", 2))
        .advanceWatermarkToInfinity()
      val (first, duplicates) = sc.testStream(stream).deduplicateWithin(ttl)
      first should containInAnyOrder(Seq(("a", 1), ("a", 2)))
      duplicates should beEmpty
    }
  }

  it should "not extend the TTL when a duplicate arrives" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .advanceProcessingTime(Duration.standardSeconds(80))
        .addElements(at("a", 2))
        .advanceProcessingTime(Duration.standardSeconds(50))
        .addElements(at("a", 3))
        .advanceWatermarkToInfinity()
      val (first, duplicates) =
        sc.testStream(stream).deduplicateWithin(Duration.standardSeconds(120))
      first should containInAnyOrder(Seq(("a", 1), ("a", 3)))
      heldBack(duplicates) should containInAnyOrder(Seq(("a", 2)))
    }
  }

  it should "keep a separate TTL for each key" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .advanceProcessingTime(Duration.standardSeconds(60))
        .addElements(at("b", 1))
        .advanceProcessingTime(Duration.standardSeconds(61))
        .addElements(at("a", 2), at("b", 2))
        .advanceWatermarkToInfinity()
      val (first, duplicates) =
        sc.testStream(stream).deduplicateWithin(Duration.standardSeconds(120))
      first should containInAnyOrder(Seq(("a", 1), ("b", 1), ("a", 2)))
      heldBack(duplicates) should containInAnyOrder(Seq(("b", 2)))
    }
  }

  // the same key at 7 s, 8 s and 12 s of event time
  private def threeValues: TestStream[(String, Int)] =
    testStreamOf[(String, Int)]
      .addElements(at("a", 1, 7000), at("a", 2, 8000), at("a", 3, 12000))
      .advanceWatermarkToInfinity()

  it should "keep state per key in the global window" in {
    runWithContext { sc =>
      val (first, _) = sc.testStream(threeValues).deduplicateWithin(ttl)
      first should haveSize(1)
    }
  }

  it should "keep state per key and fixed window" in {
    runWithContext { sc =>
      val (first, _) = sc
        .testStream(threeValues)
        .withFixedWindows(Duration.standardSeconds(10))
        .deduplicateWithin(ttl)
      first should haveSize(2)
    }
  }

  it should "keep state per key and sliding window" in {
    runWithContext { sc =>
      val (first, _) = sc
        .testStream(threeValues)
        .withSlidingWindows(Duration.standardSeconds(10), Duration.standardSeconds(5))
        .deduplicateWithin(ttl)
      first should haveSize(3)
    }
  }

  it should "not hold the watermark while the TTL timer is pending" in {
    runWithContext { sc =>
      // b arrives behind the watermark. Downstream it is late and dropped, unless the TTL timer
      // of a holds the output watermark at the timestamp of a
      val stream = testStreamOf[(String, Int)]
        .advanceWatermarkTo(new Instant(0))
        .addElements(at("a", 1, 0))
        .advanceWatermarkTo(new Instant(Duration.standardMinutes(2).getMillis))
        .addElements(at("b", 2, 30000))
        // fire the timer, so that a hold would be released and show as a second count
        .advanceProcessingTime(Duration.standardHours(1).plus(Duration.standardSeconds(1)))
        .advanceWatermarkToInfinity()
      val (first, _) = sc.testStream(stream).deduplicateWithin(Duration.standardHours(1))
      val perMinute = first
        .withFixedWindows(Duration.standardMinutes(1))
        .map(_ => ((), 1L))
        .sumByKey
        .values
      perMinute should containInAnyOrder(Seq(1L))
    }
  }

  it should "deduplicate bounded input" in {
    runWithContext { sc =>
      val (first, duplicates) =
        sc.parallelize(Seq(("a", 1), ("a", 2), ("b", 3))).deduplicateWithin(ttl)
      first.keys should containInAnyOrder(Seq("a", "b"))
      duplicates.keys should containInAnyOrder(Seq("a"))
    }
  }

  it should "drop duplicates when no tag is given" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .addElements(at("a", 2), at("b", 3))
        .advanceWatermarkToInfinity()
      val first = sc
        .testStream(stream)
        .applyPerKeyDoFn(new DeduplicateWithinDoFn[String, Int](ttl))
      first should containInAnyOrder(Seq(("a", 1), ("b", 3)))
    }
  }

  it should "feed an async DoFn one request per key" in {
    runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .addElements(at("a", 2), at("b", 3))
        .advanceWatermarkToInfinity()
      val (first, _) = sc.testStream(stream).deduplicateWithin(ttl)
      first.parDo(new EchoAsyncDoFn) should containInAnyOrder(Seq("a-1", "b-3"))
    }
  }

  it should "count first values, duplicates and expired keys" in {
    val result = runWithContext { sc =>
      val stream = testStreamOf[(String, Int)]
        .addElements(at("a", 1))
        .addElements(at("a", 2), at("b", 3))
        // a expires when its next value is read, before its timer fires
        .advanceProcessingTime(ttl)
        .addElements(at("a", 4))
        // the timers of b and of the second mark of a fire
        .advanceProcessingTime(ttl.plus(Duration.standardSeconds(1)))
        .advanceWatermarkToInfinity()
      sc.testStream(stream).deduplicateWithin(ttl)
    }.waitUntilDone()

    val namespace = classOf[DeduplicateWithinDoFn[_, _]].getName
    val counters = result.getMetrics.beamMetrics.counters
      .filter(_.namespace == namespace)
      .map(c => c.name -> c.value.attempted)
      .toMap
    counters shouldBe Map("first" -> 3L, "duplicates" -> 1L, "expired" -> 3L)
  }

  it should "name the stateful step after the transform" in {
    val names = mutable.ListBuffer.empty[String]
    runWithContext { sc =>
      sc.parallelize(Seq(("a", 1))).withName("OncePerKey").deduplicateWithin(ttl)
      sc.pipeline.traverseTopologically(new Pipeline.PipelineVisitor.Defaults {
        override def visitPrimitiveTransform(node: TransformHierarchy#Node): Unit =
          names += node.getFullName
      })
    }
    // a runner finds the state of a step by this name when a pipeline is updated
    names.filter(_.contains("Deduplicate")) shouldBe Seq("OncePerKey/Deduplicate")
  }

  it should "reject a key without a deterministic coder" in {
    val e = the[IllegalArgumentException] thrownBy {
      runWithContext(_.parallelize(Seq((1.5, 1))).deduplicateWithin(ttl))
    }
    e.getMessage should include("deterministic")
  }

  it should "reject a TTL that is not positive" in {
    an[IllegalArgumentException] should be thrownBy new DeduplicateWithinDoFn[String, Int](
      Duration.ZERO
    )
  }

  it should "be serializable and show the TTL as display data" in {
    val doFn = new DeduplicateWithinDoFn[String, Int](ttl)
    SerializableUtils.ensureSerializable(doFn)
    val items = DisplayData.from(doFn).items().asScala.map(i => i.getKey -> i.getValue).toMap
    items.get("ttl") shouldBe Some(ttl.getMillis)
  }

  it should "clear the state when the TTL timer fires" in {
    val state = new FakeValueState[Instant]
    state.write(new Instant(0))

    new DeduplicateWithinDoFn[String, Int](ttl).onTtl(state)

    state.read() shouldBe null
  }
}

private class EchoAsyncDoFn extends ScalaAsyncDoFn[(String, Int), String, Unit] {
  override def getResourceType: ResourceType = ResourceType.PER_INSTANCE
  override def createResource(): Unit = ()
  override def processElement(input: (String, Int)): Future[String] =
    Future.successful(s"${input._1}-${input._2}")
}

private class FakeValueState[T >: Null] extends ValueState[T] {
  private var value: T = null
  override def read(): T = value
  override def write(input: T): Unit = value = input
  override def clear(): Unit = value = null
  override def readLater(): ValueState[T] = this
}
