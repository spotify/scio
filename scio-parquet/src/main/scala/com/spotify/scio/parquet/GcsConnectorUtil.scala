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

package com.spotify.scio.parquet

import com.google.auth.oauth2.GoogleCredentials
import com.google.cloud.hadoop.util.AccessTokenProvider
import com.spotify.scio.ScioContext
import com.spotify.scio.util.ScioUtil
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.hadoop.util.StringUtils

import scala.util.Try

private[parquet] object GcsConnectorUtil {

  /**
   * Sets Hadoop credential configuration for gcs-connector 3.x. This is needed since the
   * HadoopFormatIO-based read (used on Dataflow Runner v1) lists paths on the launcher, which
   * requires the user's GCP credentials.
   *
   * `fs.gs.auth.type` is set to `APPLICATION_DEFAULT`, which is resolved wherever the configuration
   * is used: GOOGLE_APPLICATION_CREDENTIALS or the gcloud ADC file on the launcher, the metadata
   * server on Dataflow workers. No machine-specific path is written, so the configuration is safe
   * to ship to workers.
   *
   * Local runners without Application Default Credentials fall back to `UNAUTHENTICATED` (to enable
   * unit testing). Remote runners never do, so workers never call GCS anonymously.
   *
   * A `fs.gs.auth.type` value that the user already set is kept.
   */
  def setCredentials(conf: Configuration, isLocal: Boolean): Unit =
    if (conf.get("fs.gs.auth.type") != null) {
      ()
    } else if (!isLocal || Try(GoogleCredentials.getApplicationDefault()).isSuccess) {
      conf.set("fs.gs.auth.type", "APPLICATION_DEFAULT")
    } else {
      conf.set("fs.gs.auth.type", "UNAUTHENTICATED")
    }

  def setInputPaths(sc: ScioContext, conf: Configuration, path: String): Unit = {
    // HadoopFormatIO lists the input paths on the launcher with this configuration.
    GcsConnectorUtil.setCredentials(conf, ScioUtil.isLocalRunner(sc.options.getRunner))
    // Split comma-separated paths and escape each individually to preserve URI schemes (gs://)
    val escaped = path.split(",").map(StringUtils.escapeString).mkString(",")
    conf.set(FileInputFormat.INPUT_DIR, escaped)
  }
}

@deprecated(
  "Not used with gcs-connector 3.x. Set fs.gs.auth.type=APPLICATION_DEFAULT instead.",
  "0.15.5"
)
class ApplicationDefaultTokenProvider() extends AccessTokenProvider {
  private lazy val adc = GoogleCredentials.getApplicationDefault()
  private var conf: Option[Configuration] = None

  override def getAccessToken: AccessTokenProvider.AccessToken = {
    val gToken = Option(adc.getAccessToken).getOrElse { adc.refresh(); adc.getAccessToken }
    new AccessTokenProvider.AccessToken(gToken.getTokenValue, gToken.getExpirationTime.toInstant)
  }
  override def refresh(): Unit = adc.refresh()
  override def setConf(c: Configuration): Unit = conf = Some(c)
  override def getConf: Configuration = conf.orNull
}
