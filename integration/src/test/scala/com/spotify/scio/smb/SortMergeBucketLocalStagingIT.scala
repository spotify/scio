/*
 * Copyright 2026 Spotify AB.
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

package com.spotify.scio.smb

import com.spotify.scio._
import com.spotify.scio.avro._
import com.spotify.scio.coders.Coder
import com.spotify.scio.testing.util.ItUtils
import org.apache.avro.Schema
import org.apache.avro.Schema.Field
import org.apache.avro.generic.{GenericRecord, GenericRecordBuilder}
import org.apache.beam.sdk.extensions.smb.{AvroSortedBucketIO, TargetParallelism}
import org.apache.beam.sdk.io.FileSystems
import org.apache.beam.sdk.metrics.Metrics
import org.apache.beam.sdk.values.TupleTag
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._
import scala.util.{Random, Try}

/**
 * Runs SMB write and SMB transform against GCS with `sortedBucketWriteLocalStagingMb` set. This
 * covers the real upload path: the staged file is copied into a GCS write channel and committed on
 * close. The unit tests use a fake destination for that step.
 */
class SortMergeBucketLocalStagingIT extends AnyFlatSpec with Matchers {
  import SortMergeBucketLocalStagingIT._

  "SMB with local staging" should "write and transform to GCS with staged uploads" in
    withGcsDir("smb-local-staging") { dir =>
      val (actual, expected, counts) = writeAndTransform(dir, stagingMb = 64)
      actual should contain theSameElementsAs expected
      counts.staged should be > 0L
      counts.spilled shouldBe 0L
    }

  it should "stream directly when a file does not fit in the disk budget" in
    withGcsDir("smb-local-staging-spill") { dir =>
      // Each bucket file is a few MiB, so a 1 MiB budget makes every file spill.
      val (actual, expected, counts) = writeAndTransform(dir, stagingMb = 1)
      actual should contain theSameElementsAs expected
      counts.spilled should be > 0L
    }
}

object SortMergeBucketLocalStagingIT {
  private val NumRecords = 50000
  private val NumKeys = 1000
  private val NumBuckets = 2

  private val schema: Schema = Schema.createRecord(
    "User",
    "",
    "com.spotify.scio.smb",
    false,
    List(
      new Field("key", Schema.create(Schema.Type.INT), "", -1),
      new Field("value", Schema.create(Schema.Type.STRING), "", "")
    ).asJava
  )

  implicit private val coder: Coder[GenericRecord] = avroGenericRecordCoder(schema)

  final case class StagingCounts(staged: Long, spilled: Long)

  private val CounterNamespace = "org.apache.beam.sdk.extensions.smb.StagedUploadChannel"

  private def counter(result: ScioResult, name: String): Long =
    Try(result.counter(Metrics.counter(CounterNamespace, name)).attempted).getOrElse(0L)

  private def mkRecord(key: Int, value: String): GenericRecord =
    new GenericRecordBuilder(schema).set("key", key).set("value", value).build()

  private def args(dir: String, stagingMb: Int): Array[String] = Array(
    s"--tempLocation=$dir/temp",
    s"--sortedBucketWriteLocalStagingMb=$stagingMb"
  )

  /**
   * Writes SMB input, transforms it and reads the output back. Returns the actual records, the
   * expected records and the staging counters.
   */
  def writeAndTransform(
    dir: String,
    stagingMb: Int
  ): (Seq[(Int, String)], Seq[(Int, String)], StagingCounts) = {
    // Random values compress badly, so the bucket files stay a few MiB each.
    val rnd = new Random(42)
    val input = (0 until NumRecords).map { i =>
      mkRecord(i % NumKeys, rnd.alphanumeric.take(200).mkString)
    }

    // 1. SMB write to GCS
    val (sc1, _) = ContextAndArgs(args(dir, stagingMb))
    sc1
      .parallelize(input)
      .saveAsSortedBucket(
        AvroSortedBucketIO
          .write(classOf[Integer], "key", schema)
          .to(s"$dir/input")
          .withTempDirectory(s"$dir/temp")
          .withNumBuckets(NumBuckets)
          .withNumShards(1)
      )
    val writeResult = sc1.run().waitUntilDone()

    // 2. SMB transform from GCS to GCS
    val (sc2, _) = ContextAndArgs(args(dir, stagingMb))
    sc2
      .sortMergeTransform(
        classOf[Integer],
        AvroSortedBucketIO
          .read(new TupleTag[GenericRecord]("input"), schema)
          .from(s"$dir/input"),
        TargetParallelism.auto()
      )
      .to(
        AvroSortedBucketIO
          .transformOutput(classOf[Integer], "key", schema)
          .to(s"$dir/output")
          .withTempDirectory(s"$dir/temp")
      )
      .via { case (key, records, out) =>
        records.foreach(r => out.accept(mkRecord(key, s"${r.get("value")}-t")))
      }
    val transformResult = sc2.run().waitUntilDone()

    // 3. Read the output back and compare it with the expected records
    val (sc3, _) = ContextAndArgs(Array(s"--tempLocation=$dir/temp"))
    val closedTap = sc3
      .avroFile(s"$dir/output/*.avro", schema)
      .map(r => (r.get("key").asInstanceOf[Int], r.get("value").toString))
      .materialize
    val actual = sc3.run().waitUntilDone().tap(closedTap).value.toSeq

    val expected = input.map(r => (r.get("key").asInstanceOf[Int], s"${r.get("value")}-t"))

    val counts = StagingCounts(
      staged = counter(writeResult, "SortedBucketSink-FilesStaged") +
        counter(transformResult, "SortedBucketSink-FilesStaged"),
      spilled = counter(writeResult, "SortedBucketSink-FilesSpilledToRemote") +
        counter(transformResult, "SortedBucketSink-FilesSpilledToRemote")
    )
    (actual, expected, counts)
  }

  def withGcsDir(prefix: String)(fn: String => Any): Unit = {
    val dir = ItUtils.gcpTempLocation(prefix)
    try {
      fn(dir)
      ()
    } finally {
      val matched = FileSystems.`match`(s"$dir/**").metadata().asScala.map(_.resourceId())
      FileSystems.delete(matched.asJava)
    }
  }
}
