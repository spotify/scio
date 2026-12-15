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

  private val AuthType = "fs.gs.auth.type"
  private val ApplicationDefault = "APPLICATION_DEFAULT"

  /**
   * Sets Hadoop credential configuration for gcs-connector 3.x. This is needed since
   * [[FileInputFormat.setInputPaths]] and the HadoopFormatIO-based read validate and list paths on
   * the launcher, which requires the user's GCP credentials.
   *
   * If Application Default Credentials are available, `fs.gs.auth.type` is set to
   * `APPLICATION_DEFAULT`. The credentials are then resolved wherever the configuration is used:
   * GOOGLE_APPLICATION_CREDENTIALS or the gcloud ADC file on the launcher, the metadata server on
   * Dataflow workers. No machine-specific path is written, so the configuration is safe to ship to
   * workers.
   *
   * Otherwise the connector is set to unauthenticated (to enable unit testing).
   */
  def setCredentials(conf: Configuration): Unit =
    if (Try(GoogleCredentials.getApplicationDefault()).isSuccess) {
      conf.set(AuthType, ApplicationDefault)
    } else {
      conf.set(AuthType, "UNAUTHENTICATED")
      conf.setBoolean("fs.gs.auth.service.account.enable", false)
      conf.setBoolean("fs.gs.auth.null.enable", true)
    }

  def unsetCredentials(conf: Configuration): Unit = {
    conf.unset(AuthType)
    conf.unset("fs.gs.auth.service.account.json.keyfile")
    conf.unset("fs.gs.auth.access.token.provider.impl")
    conf.unset("fs.gs.auth.null.enable")
    conf.unset("fs.gs.auth.service.account.enable")
  }

  def setInputPaths(sc: ScioContext, conf: Configuration, path: String): Unit = {
    // This is needed since `FileInputFormat.setInputPaths` validates paths locally and requires
    // the user's GCP credentials.
    GcsConnectorUtil.setCredentials(conf)
    // Split comma-separated paths and escape each individually to preserve URI schemes (gs://)
    val escaped = path.split(",").map(StringUtils.escapeString).mkString(",")
    conf.set(FileInputFormat.INPUT_DIR, escaped)

    // APPLICATION_DEFAULT resolves correctly on Dataflow workers, so it is kept: the launcher may
    // still list GCS paths with this configuration after this point (HadoopFormatIO on Runner v1).
    // Anything else would interfere with credentials in Dataflow workers.
    if (
      !ScioUtil.isLocalRunner(sc.options.getRunner) && conf.get(AuthType) != ApplicationDefault
    ) {
      GcsConnectorUtil.unsetCredentials(conf)
    }
  }
}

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
