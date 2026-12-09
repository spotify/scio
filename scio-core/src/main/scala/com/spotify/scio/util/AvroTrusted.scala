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
 * Runs [[AvroClassTrust.install]] before the vals of the class or object that mixes it in. Use it
 * where avro runs outside a [[com.spotify.scio.ScioContext]], e.g. vals that build records before
 * `ContextAndArgs`:
 *
 * {{{
 * object MyJob extends AvroTrusted {
 *   private val Default = MyRecord.newBuilder().build()
 *   def main(cmdlineArgs: Array[String]): Unit = ???
 * }
 * }}}
 *
 * Parents initialize first, left to right, so list `AvroTrusted` before parents with avro vals:
 *
 * {{{
 * object MyJob extends AvroTrusted with JobWithAvroVals // trusted
 * object MyJob extends JobWithAvroVals with AvroTrusted // too late, fails
 * }}}
 *
 * Superclass constructors and objects initialized earlier still run first. Mix it into them too, or
 * call [[AvroClassTrust.install]] earlier. In Java, call it in a static block before the static
 * fields.
 */
trait AvroTrusted {
  AvroClassTrust.install()
}
