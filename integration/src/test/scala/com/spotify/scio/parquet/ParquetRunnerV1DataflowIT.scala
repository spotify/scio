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

package com.spotify.scio.parquet

import com.spotify.scio.{ContextAndArgs, ScioMetrics, ScioResult}
import com.spotify.scio.avro.Account
import com.spotify.scio.parquet.avro._
import com.spotify.scio.parquet.types._
import com.spotify.scio.testing.util.ItUtils
import org.apache.beam.sdk.PipelineResult
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions
import org.apache.beam.sdk.io.FileSystems
import org.apache.beam.sdk.options.PipelineOptionsFactory
import org.apache.hadoop.fs.Path
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

// With Runner v1 (`disable_runner_v2`) scio-parquet reads through HadoopFormatIO, which lists GCS
// paths on the launcher with the same Hadoop configuration that is shipped to the workers. These
// jobs check that the credentials in it work in both places.
class ParquetRunnerV1DataflowIT extends AnyFlatSpec with Matchers {
  private val N = 100

  private def args(prefix: String, extra: String*): Array[String] =
    Array(
      s"--project=${ItUtils.project}",
      "--runner=DataflowRunner",
      "--region=europe-west1",
      s"--tempLocation=${ItUtils.gcpTempLocation(s"$prefix-tmp")}"
    ) ++ extra

  private def counter(r: ScioResult, name: String): Long =
    r.counter(ScioMetrics.counter(name)).committed.get

  private def deleteDir(dir: String): Unit = {
    val opts = PipelineOptionsFactory.create()
    opts.as(classOf[GcpOptions]).setProject(ItUtils.project)
    FileSystems.setDefaultPipelineOptions(opts)
    val files = FileSystems.`match`(s"$dir/**").metadata().asScala.map(_.resourceId())
    if (files.nonEmpty) {
      FileSystems.delete(files.asJava)
    }
  }

  private def account(i: Int): Account =
    Account
      .newBuilder()
      .setId(i)
      .setType("checking")
      .setName(s"account$i")
      .setAmount(i.toDouble)
      .build()

  // ITs share one JVM and one bucket, so a cached FileSystem could hide a credentials bug.
  private val readConf = ParquetConfiguration.of("fs.gs.impl.disable.cache" -> true)

  "Parquet on Dataflow Runner v1" should "list and read files with HadoopFormatIO" in {
    val dir = ItUtils.gcpTempLocation("parquet-runner-v1-dataflow-it")
    try {
      val (sc1, _) = ContextAndArgs(args("parquet-runner-v1-dataflow-it-write"))
      val accounts = sc1.parallelize(1 to N).map(account)
      accounts.saveAsParquetAvroFile(s"$dir/avro")
      accounts
        .map(a => ParquetITRecord(a.getId, a.getName.toString))
        .saveAsTypedParquetFile(s"$dir/typed")
      sc1.run().waitUntilDone().state shouldBe PipelineResult.State.DONE

      val (sc2, _) = ContextAndArgs(
        args("parquet-runner-v1-dataflow-it-read", "--experiments=disable_runner_v2")
      )

      // The launcher lists the input with the configuration that setInputPaths prepares. If the
      // credentials are wrong, Beam only logs the failed listing and the workers still read the
      // files, so the job alone does not catch the bug. Check the listing directly.
      val launcherConf = ParquetConfiguration.of(
        "fs.gs.impl.disable.cache" -> true,
        "fs.gs.http.max.retry" -> 1
      )
      GcsConnectorUtil.setInputPaths(sc2, launcherConf, s"$dir/avro/*.parquet")
      val glob = new Path(s"$dir/avro/*.parquet")
      glob.getFileSystem(launcherConf).globStatus(glob) should not be empty
      sc2
        .parquetAvroFile[Account](s"$dir/avro/*.parquet", conf = readConf)
        .map(_ => ScioMetrics.counter("parquetAvro").inc())
      sc2
        .typedParquetFile[ParquetITRecord](s"$dir/typed/*.parquet", conf = readConf)
        .map(_ => ScioMetrics.counter("typedParquet").inc())
      val r = sc2.run().waitUntilDone()
      r.state shouldBe PipelineResult.State.DONE
      counter(r, "parquetAvro") shouldBe N
      counter(r, "typedParquet") shouldBe N
    } finally {
      deleteDir(dir)
    }
  }
}
