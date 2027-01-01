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

// Example: Send one request per key within a time to live

// Usage:
// `sbt "runMain com.spotify.scio.examples.extra.DeduplicateWithinExample
//  --project=[PROJECT] --runner=DataflowRunner --region=[REGION NAME]
//  --input=gs://[BUCKET]/[PATH]/notifications.csv
//  --output=gs://[BUCKET]/[PATH]/responses
//  --duplicates=gs://[BUCKET]/[PATH]/duplicates"`
package com.spotify.scio.examples.extra

import com.spotify.scio.ContextAndArgs
import com.spotify.scio.transforms._
import com.spotify.scio.transforms.DoFnWithResource.ResourceType
import org.apache.beam.sdk.transforms.ParDo
import org.joda.time.Duration

import scala.concurrent.Future

object DeduplicateWithinExample {

  // Stands in for the client of an external service
  class NotificationClient {
    def send(id: String, message: String): Future[String] =
      Future.successful(s"$id: sent '$message'")
  }

  // An async `DoFn` that sends one request per element. It knows nothing about deduplication
  class NotifyDoFn extends ScalaAsyncDoFn[(String, String), String, NotificationClient] {
    override def getResourceType: ResourceType = ResourceType.PER_CLASS
    override def createResource(): NotificationClient = new NotificationClient
    override def processElement(input: (String, String)): Future[String] =
      getResource.send(input._1, input._2)
  }

  def main(cmdlineArgs: Array[String]): Unit = {
    val (sc, args) = ContextAndArgs(cmdlineArgs)
    val ttl = Duration.standardMinutes(args.long("ttl-minutes", 10L))

    // Each line is `id,message`. The id is the deduplication key
    val notifications = sc
      .textFile(args("input"))
      .map { line =>
        val (id, message) = line.span(_ != ',')
        (id, message.drop(1))
      }

    // Split into the first notification of each id and the ones held back because their id was
    // already seen within the TTL. The state is kept with Beam state and timers
    val (first, duplicates) = notifications
      // Name the transform: a streaming pipeline keeps its state across an update under this name
      .withName("DeduplicateNotifications")
      .deduplicateWithin(ttl)

    // One request per id within the TTL
    first
      .applyTransform(ParDo.of(new NotifyDoFn))
      .saveAsTextFile(args("output"))

    // The notifications held back, with the processing time at which their id was first seen
    duplicates
      .map { case (id, (message, firstSeen)) => s"$id,$message,$firstSeen" }
      .saveAsTextFile(args("duplicates"))

    sc.run()
    ()
  }
}
