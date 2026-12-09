/*
 * Copyright 2026 Spotify AB
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.spotify.scio.util

/**
 * Runs [[AvroClassTrust.install]] when the class or object that mixes it in is initialized, before
 * its own vals. Avro 1.12.2+ rejects avro generated classes with `SecurityException: Forbidden`
 * until something trusts them. Scio does so when creating a [[com.spotify.scio.ScioContext]], in
 * its avro IOs and coders, and on Beam workers. Mix this in where avro is used outside those, e.g.:
 *
 *   - main objects with vals that build avro records, e.g. with generated builders, before
 *     `ContextAndArgs`
 *   - tasks that read or write avro without a `ScioContext`, e.g. Flyte `SdkRunnableTask`s
 *   - test helpers that create avro readers or writers
 *
 * {{{
 * object MyJob extends AvroTrusted {
 *   private val Default = MyRecord.newBuilder().build()
 *   def main(cmdlineArgs: Array[String]): Unit = ???
 * }
 * }}}
 *
 * Parents initialize first, left to right, so list `AvroTrusted` first, before parents with vals
 * that use avro:
 *
 * {{{
 * object MyJob extends AvroTrusted with JobWithAvroVals // trusted before JobWithAvroVals' vals
 * object MyJob extends JobWithAvroVals with AvroTrusted // too late, fails
 * }}}
 *
 * Superclass constructors and their arguments, and other objects initialized earlier, still run
 * first. Mix it into those too, or call [[AvroClassTrust.install]] earlier. Java classes can't mix
 * it in, and call it from a static block placed before their static fields:
 *
 * {{{
 * static { com.spotify.scio.util.AvroClassTrust.install(); }
 * }}}
 *
 * Idempotent and cheap after the first call. A no-op on avro without `ClassSecurityValidator`.
 */
trait AvroTrusted {
  AvroClassTrust.install()
}
