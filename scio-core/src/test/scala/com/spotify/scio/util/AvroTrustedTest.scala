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

package com.spotify.scio.util {

  import org.scalatest.flatspec.AnyFlatSpec
  import org.scalatest.matchers.should.Matchers

  import java.io.File
  import java.util.concurrent.TimeUnit
  import scala.io.Source

  // AvroClassTrust.install changes a JVM global, so each case runs in a new JVM. Cases are passed
  // by name: referring to them would initialize them in this JVM
  class AvroTrustedTest extends AnyFlatSpec with Matchers {

    // ClassSecurityValidator only exists in avro 1.12.1+; older avro trusts every class
    private val hasValidator =
      scala.util.Try(Class.forName("org.apache.avro.util.ClassSecurityValidator")).isSuccess

    private def runInNewJvm(main: String): String = {
      val java = new File(new File(sys.props("java.home"), "bin"), "java").getPath
      // output to a file, so a hanging child can't block reading it
      val out = File.createTempFile("avro-trusted", ".log")
      out.deleteOnExit()
      val builder = new ProcessBuilder(java, s"com.spotify.scio.util.avrotrusted.$main")
        .redirectErrorStream(true)
        .redirectOutput(out)
      // the class path in an env var, as a command line has a length limit on Windows
      builder.environment().put("CLASSPATH", sys.props("java.class.path"))
      val process = builder.start()
      if (!process.waitFor(2, TimeUnit.MINUTES)) {
        process.destroyForcibly()
        fail(s"$main didn't exit within 2 minutes")
      }
      val source = Source.fromFile(out)
      try source.mkString
      finally source.close()
    }

    // main prints OK once its class is initialized
    private def shouldBeTrusted(main: String): Unit = {
      val output = runInNewJvm(main)
      withClue(output)(output.linesIterator.toList should contain("OK"))
    }

    private def shouldBeForbidden(main: String): Unit = {
      assume(hasValidator, "avro has no ClassSecurityValidator")
      val output = runInNewJvm(main)
      withClue(output) {
        output should include(
          "SecurityException: Forbidden com.spotify.scio.coders.FixedSpecificDataExample"
        )
      }
    }

    "Avro generated classes" should "be forbidden without AvroTrusted" in {
      shouldBeForbidden("NotTrusted")
    }

    "AvroTrusted" should "trust avro generated classes in an object's vals" in {
      shouldBeTrusted("TrustedObject")
    }

    it should "trust them in vals of parents listed after it" in {
      shouldBeTrusted("TrustedFirst")
    }

    it should "not trust them in vals of parents listed before it" in {
      shouldBeForbidden("TrustedLast")
    }

    it should "trust them in vals of a class with a superclass" in {
      shouldBeTrusted("TrustedTask")
    }

    "AvroClassTrust.install" should "trust them from a Java static block" in {
      shouldBeTrusted("JavaStaticBlock")
    }
  }
}

package com.spotify.scio.util.avrotrusted {

  import com.spotify.scio.util.AvroTrusted

  object AvroTrustedCases {
    val Generated = "com.spotify.scio.coders.FixedSpecificDataExample"

    // what avro does when decoding a generated class by name, e.g. builder defaults
    def loadGenerated(): Class[_] = org.apache.avro.util.ClassUtils.forName(Generated)
  }

  trait AvroVals { val loaded: Class[_] = AvroTrustedCases.loadGenerated() }

  object NotTrusted {
    val loaded: Class[_] = AvroTrustedCases.loadGenerated()
    def main(args: Array[String]): Unit = println("OK")
  }

  object TrustedObject extends AvroTrusted {
    val loaded: Class[_] = AvroTrustedCases.loadGenerated()
    def main(args: Array[String]): Unit = println("OK")
  }

  object TrustedFirst extends AvroTrusted with AvroVals {
    def main(args: Array[String]): Unit = println("OK")
  }

  object TrustedLast extends AvroVals with AvroTrusted {
    def main(args: Array[String]): Unit = println("OK")
  }

  abstract class Task(val name: String)
  class MyTask extends Task("task") with AvroTrusted {
    val loaded: Class[_] = AvroTrustedCases.loadGenerated()
  }
  object TrustedTask {
    def main(args: Array[String]): Unit = { new MyTask(); println("OK") }
  }
}
