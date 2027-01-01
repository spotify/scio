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

package com.spotify.scio.transforms.syntax

import com.spotify.scio.coders.{BeamCoders, Coder, CoderMaterializer}
import com.spotify.scio.transforms.DeduplicateWithinDoFn
import com.spotify.scio.values.SCollection
import org.apache.beam.sdk.transforms.ParDo
import org.apache.beam.sdk.values.{KV, PCollectionTuple, TupleTag, TupleTagList}
import org.joda.time.{Duration, Instant}

trait SCollectionDeduplicateSyntax {

  /**
   * Enhanced version of [[com.spotify.scio.values.SCollection SCollection]] with deduplication of
   * keyed values within a time to live.
   */
  implicit class DeduplicateWithinSCollection[K, V](private val self: SCollection[(K, V)]) {

    /**
     * Split this SCollection into the first value of each key and the values held back because
     * their key was already seen within `ttl`, using state and timers.
     *
     * Apply it in front of a transform with side effects, for example an
     * [[com.spotify.scio.transforms.ScalaAsyncDoFn ScalaAsyncDoFn]] that sends a request, so that a
     * key already requested within `ttl` is not requested again.
     *
     * The TTL is measured in processing time from the first value of the key, and later values do
     * not extend it. State is kept per key and window. A runner may process a bundle more than
     * once, so a side effect that follows must be idempotent. See
     * [[com.spotify.scio.transforms.DeduplicateWithinDoFn DeduplicateWithinDoFn]].
     *
     * Name the transform with `withName` to keep its state when the pipeline is updated.
     *
     * @param ttl
     *   time during which the later values of a key are held back
     * @return
     *   the first values, and the values held back with the processing time at which the first
     *   value of their key was seen
     * @group transform
     */
    def deduplicateWithin(
      ttl: Duration
    ): (SCollection[(K, V)], SCollection[(K, (V, Instant))]) = {
      val context = self.context
      implicit val keyCoder: Coder[K] = BeamCoders.getKeyCoder(self)
      implicit val valueCoder: Coder[V] = BeamCoders.getValueCoder(self)
      // built by hand: on Scala 2.12 the implicit search diverges on the nested KV
      val firstKvCoder = Coder.kv(keyCoder, valueCoder)
      val duplicateKvCoder = Coder.kv(keyCoder, Coder.kv(valueCoder, Coder[Instant]))

      val firstTag = new TupleTag[(K, V)]
      val duplicateTag = new TupleTag[(K, (V, Instant))]
      val tuple = self.transform_ { in =>
        val firstKvTag = new TupleTag[KV[K, V]]
        val duplicateKvTag = new TupleTag[KV[K, KV[V, Instant]]]
        val doFn = new DeduplicateWithinDoFn[K, V](ttl, duplicateKvTag)
        // the inner names are fixed: a runner finds the state of a step by the step's full name
        val deduplicated = in
          .withName("TupleToKv")
          .toKV
          .applyInternal(
            "Deduplicate",
            ParDo.of(doFn).withOutputTags(firstKvTag, TupleTagList.of(duplicateKvTag))
          )
        val first = context
          .wrap(
            deduplicated.get(firstKvTag).setCoder(CoderMaterializer.beam(context, firstKvCoder))
          )
          .withName("FirstToTuple")
          .map(kv => (kv.getKey, kv.getValue))
        val duplicates = context
          .wrap(
            deduplicated
              .get(duplicateKvTag)
              .setCoder(CoderMaterializer.beam(context, duplicateKvCoder))
          )
          .withName("DuplicateToTuple")
          .map(kv => (kv.getKey, (kv.getValue.getKey, kv.getValue.getValue)))
        PCollectionTuple.of(firstTag, first.internal).and(duplicateTag, duplicates.internal)
      }

      (context.wrap(tuple.get(firstTag)), context.wrap(tuple.get(duplicateTag)))
    }
  }
}
