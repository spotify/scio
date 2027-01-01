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

package com.spotify.scio.transforms;

import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import org.apache.beam.sdk.coders.InstantCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TupleTag;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * A {@link DoFn} that outputs the first element of each key and holds back the later ones until a
 * time to live (TTL) has passed, using state and timers.
 *
 * <p>Apply it in front of a {@link DoFn} with side effects, for example a {@link BaseAsyncDoFn}
 * that sends a request, so that a key already requested within the TTL is not requested again. No
 * external store is needed.
 *
 * <ul>
 *   <li>The key of the {@link KV} is the deduplication key. Its coder must be deterministic.
 *   <li>The first element of a key is the first one to be processed, whatever its timestamp.
 *   <li>The TTL is measured in processing time from the first element of the key. Later elements do
 *       not extend it. An element processed once the TTL has passed is a first element again.
 *   <li>Elements held back are dropped, or, when a tag is given, output to that tag together with
 *       the processing time at which the first element was seen.
 *   <li>State is kept per key and window. To deduplicate over a period longer than a window, apply
 *       it in the global window.
 *   <li>On bounded input a runner may never fire processing-time timers. Each key and window then
 *       outputs one element for the whole job.
 * </ul>
 *
 * <p>There is at most one first element per key and window within the TTL among the bundles a
 * runner commits. A runner may process a bundle more than once, so a side effect that follows this
 * {@link DoFn} can still happen more than once and must be idempotent.
 *
 * <p>The state and timer ids are part of the state of a running pipeline. Apply the transform under
 * a stable name to keep that state when the pipeline is updated.
 *
 * @param <K> key type.
 * @param <V> value type.
 */
public class DeduplicateWithinDoFn<K, V> extends DoFn<KV<K, V>, KV<K, V>> {

  /** Id of the state holding the processing time at which the first element was seen. */
  public static final String FIRST_SEEN_STATE = "scio-deduplicate-first-seen";

  /** Id of the timer that clears the state once the TTL has passed. */
  public static final String TTL_TIMER = "scio-deduplicate-ttl";

  @StateId(FIRST_SEEN_STATE)
  private final StateSpec<ValueState<Instant>> firstSeenSpec = StateSpecs.value(InstantCoder.of());

  @TimerId(TTL_TIMER)
  private final TimerSpec ttlTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

  private final Counter firstCounter = Metrics.counter(DeduplicateWithinDoFn.class, "first");
  private final Counter duplicateCounter =
      Metrics.counter(DeduplicateWithinDoFn.class, "duplicates");
  private final Counter expiredCounter = Metrics.counter(DeduplicateWithinDoFn.class, "expired");

  private final Duration ttl;
  @Nullable private final TupleTag<KV<K, KV<V, Instant>>> duplicateTag;

  /**
   * Create a {@link DeduplicateWithinDoFn} that drops the elements it holds back.
   *
   * @param ttl time during which the later elements of a key are held back.
   */
  public DeduplicateWithinDoFn(Duration ttl) {
    this(ttl, null);
  }

  /**
   * Create a {@link DeduplicateWithinDoFn} that outputs the elements it holds back to a tag.
   *
   * @param ttl time during which the later elements of a key are held back.
   * @param duplicateTag tag for the elements held back, each with the processing time at which the
   *     first element of its key was seen. The tag must be declared with {@code
   *     ParDo.of(fn).withOutputTags(mainTag, TupleTagList.of(duplicateTag))}.
   */
  public DeduplicateWithinDoFn(
      Duration ttl, @Nullable TupleTag<KV<K, KV<V, Instant>>> duplicateTag) {
    Preconditions.checkArgument(
        ttl != null && ttl.isLongerThan(Duration.ZERO), "ttl must be positive, but was %s", ttl);
    this.ttl = ttl;
    this.duplicateTag = duplicateTag;
  }

  @ProcessElement
  public void processElement(
      @Element KV<K, V> element,
      @StateId(FIRST_SEEN_STATE) ValueState<Instant> firstSeen,
      @TimerId(TTL_TIMER) Timer ttlTimer,
      OutputReceiver<KV<K, V>> out,
      MultiOutputReceiver taggedOut) {
    final Instant now = ttlTimer.getCurrentRelativeTime();
    final Instant seen = firstSeen.read();
    // Decide expiry here and not in the timer, which may fire late. The timer only cleans up.
    if (seen != null && now.isBefore(seen.plus(ttl))) {
      duplicateCounter.inc();
      if (duplicateTag != null) {
        taggedOut
            .get(duplicateTag)
            .output(KV.of(element.getKey(), KV.of(element.getValue(), seen)));
      }
      return;
    }

    if (seen != null) {
      expiredCounter.inc();
    }
    firstSeen.write(now);
    // Replaces the timer of an expired mark. No output timestamp: the timer must not hold the
    // watermark for the length of the TTL
    ttlTimer.offset(ttl).withNoOutputTimestamp().setRelative();
    firstCounter.inc();
    out.output(element);
  }

  @OnTimer(TTL_TIMER)
  public void onTtl(@StateId(FIRST_SEEN_STATE) ValueState<Instant> firstSeen) {
    // Cleanup only, without reading the state. A key seen again after its TTL has its timer
    // replaced, so this fires for the current mark.
    firstSeen.clear();
    expiredCounter.inc();
  }

  @Override
  public void populateDisplayData(DisplayData.Builder builder) {
    super.populateDisplayData(builder);
    builder.add(DisplayData.item("ttl", ttl).withLabel("Time to live"));
  }
}
