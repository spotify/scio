# Avro

## Read Avro files

Scio comes with support for reading Avro files. Avro supports generic or specific records, Scio supports both via the same method (`avroFile`), but depending on the type parameter.

### Read Specific records

```scala mdoc:compile-only
import com.spotify.scio.ScioContext
import com.spotify.scio.avro._

import org.apache.avro.specific.SpecificRecord

val sc: ScioContext = ???

// SpecificRecordClass is compiled from Avro schema files
def result = sc.avroFile[SpecificRecord]("gs://path-to-data/lake/part-*.avro")
```

### Read Generic records

```scala mdoc:compile-only
import com.spotify.scio.ScioContext
import com.spotify.scio.avro._

import org.apache.avro.generic.GenericRecord
import org.apache.avro.Schema

def yourAvroSchema: Schema = ???

val sc: ScioContext = ???

def result = sc.avroFile("gs://path-to-data/lake/part-*.avro", yourAvroSchema)
// `record` is of GenericRecord type
```

## Write Avro files

Scio comes with support for writing Avro files. Avro supports generic or specific records, Scio supports both via the same method (`saveAsAvroFile`), but depending on the type of the content of `SCollection`.

### Write Specific records

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.avro._

import org.apache.avro.specific.SpecificRecord

case class Foo(x: Int, s: String)
val sc: SCollection[Foo] = ???

// convert to avro SpecificRecord
def fn(f: Foo): SpecificRecord = ???

// type of Avro specific records will hold information about schema,
// therefor Scio will figure out the schema by itself

def result =  sc.map(fn).saveAsAvroFile("gs://path-to-data/lake/output")
```

### Write Generic records

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.coders.Coder
import com.spotify.scio.avro._

import org.apache.avro.generic.GenericRecord
import org.apache.avro.Schema

case class Foo(x: Int, s: String)
val sc: SCollection[Foo] = ???

lazy val yourAvroSchema: Schema = ???
implicit lazy val coder: Coder[GenericRecord] = avroGenericRecordCoder(yourAvroSchema)

// convert to avro GenericRecord
def fn(f: Foo): GenericRecord = ???

// writing Avro generic records requires additional argument `schema`
def result =  sc.map(fn).saveAsAvroFile("gs://path-to-data/lake/output", schema = yourAvroSchema)
```

## Rules for schema evolution

* Unless impossible, provide default values for your fields.
* New field must have a default value.
* You can only delete field which has default value.
* Do not change the data type of existing fields. If needed, add a new field to the schema.
* Do not rename existing fields. If needed, use aliases.

## Common issues/guidelines

* Follow Avro [guidelines](https://avro.apache.org/docs/current/spec.html), especially the one about [schema evolution](http://avro.apache.org/docs/current/spec.html#Schema+Resolution)
* Wherever possible use specific records
* Use `Builder` pattern to construct Avro records

## Trust Avro classes outside a ScioContext

Avro 1.12.2 and later reject classes that are not trusted, including classes that the Avro compiler generates. The error is:

```
java.lang.SecurityException: Forbidden com.example.MyRecord! This class is not trusted to be included in Avro schemas.
```

Scio trusts generated classes, the classes of reflect record fields, and the packages in `--avroTrustedPackages`. Scio sets this trust in these places:

* when you create a `ScioContext`
* in the Scio Avro IOs and coders
* on Beam workers

Avro code that runs before these places, or in a JVM without them, fails. Examples:

* a `val` in a main object that builds a record before `ContextAndArgs`, for example `MyRecord.newBuilder().build()`
* a task that reads or writes Avro without a `ScioContext`, for example a Flyte `SdkRunnableTask`
* a test helper object that creates Avro readers or writers

To trust Avro classes in these places, mix in `AvroTrusted`. It sets the trust before the vals of the class or object:

```scala
import com.spotify.scio.util.AvroTrusted

object MyJob extends AvroTrusted {
  private val Default = MyRecord.newBuilder().build()

  def main(cmdlineArgs: Array[String]): Unit = {
    val (sc, args) = ContextAndArgs(cmdlineArgs)
    // ...
  }
}
```

Parents initialize first, from left to right. Put `AvroTrusted` before each parent that has Avro vals:

```scala
object MyJob extends AvroTrusted with JobWithAvroVals // correct
object MyJob extends JobWithAvroVals with AvroTrusted // fails: JobWithAvroVals initializes first
```

A superclass constructor and its arguments run before `AvroTrusted`. Other objects that initialize earlier are also not covered. In these cases, mix `AvroTrusted` into them too, or call `AvroClassTrust.install()` earlier.

In Java, call `AvroClassTrust.install()` in a static block before the static fields:

```java
public class MyTask {
  static { com.spotify.scio.util.AvroClassTrust.install(); }
  private static final MyRecord DEFAULT = MyRecord.newBuilder().build();
}
```

To trust classes that are not generated, for example reflect records, use the `--avroTrustedPackages` pipeline option or `AvroClassTrust.trustPackages`. The `org.apache.avro.SERIALIZABLE_PACKAGES` system property does not reach Beam workers. Avro also reads it only once, at the first class check.
