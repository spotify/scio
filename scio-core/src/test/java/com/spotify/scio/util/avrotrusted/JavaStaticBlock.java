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

package com.spotify.scio.util.avrotrusted;

import com.spotify.scio.util.AvroClassTrust;

/** Java classes trust avro classes with a static block placed before their static fields. */
public class JavaStaticBlock {
  static {
    AvroClassTrust.install();
  }

  static final Class<?> LOADED = AvroTrustedCases.loadGenerated();

  public static void main(String[] args) {
    System.out.println("OK");
  }
}
