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

package com.spotify.scio.examples.extra

import com.spotify.scio.io._
import com.spotify.scio.testing._

class DeduplicateWithinExampleTest extends PipelineSpec {
  "DeduplicateWithinExample" should "send one request per id and report the ones held back" in {
    JobTest[DeduplicateWithinExample.type]
      .args("--input=in", "--output=out", "--duplicates=dup")
      .input(TextIO("in"), Seq("a,hello", "a,hello", "a,hello", "b,hi"))
      .output(TextIO("out")) { coll =>
        coll should containInAnyOrder(Seq("a: sent 'hello'", "b: sent 'hi'"))
      }
      .output(TextIO("dup")) { coll =>
        // the third field is the time at which the id was first seen
        coll.map(_.split(",").take(2).mkString(",")) should containInAnyOrder(
          Seq("a,hello", "a,hello")
        )
      }
      .run()
  }
}
