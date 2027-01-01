# Transforms

The `com.spotify.scio.transforms` package provides a selection of transforms with additional functionality.

# WithResource

The @scaladoc[WithResource](com.spotify.scio.transforms.syntax.SCollectionWithResourceSyntax.SCollectionWithResourceFunctions) syntax provides a convenient wrapper around @scaladoc[DoFnWithResource](com.spotify.scio.transforms.DoFnWithResource) that allows reuse of some resource class, for example an API client, according to the specified @scaladoc[ResourceType](com.spotify.scio.transforms.DoFnWithResource.ResourceType) behavior for variants of `map`, `filter`, `flatMap`, and `collect`:

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.transforms._
import com.spotify.scio.transforms.DoFnWithResource.ResourceType

class Client(val name: String)
class ClientNotThreadSafe() {
  private var state: Int = 0
  def name(): String = {
    val out = s"c$state"
    state = state + 1
    out
  }
}

val elements: SCollection[String] = ???

elements.mapWithResource(new Client("c1"), ResourceType.PER_CLASS) { 
  case (client, s) => s + client.name
}
elements.filterWithResource(new Client("c2"), ResourceType.PER_INSTANCE) { 
  case (client, s) => s.nonEmpty
}
elements.collectWithResource(new Client("c3"), ResourceType.PER_INSTANCE) {
  case (client, s) if s.nonEmpty => s + client.name
}
elements.flatMapWithResource(new ClientNotThreadSafe(), ResourceType.PER_CLONE) {
  case (client, s) => s + client.name()
}
```

## Custom Parallelism

By default, a worker on dataflow batch pipeline will have a number of threads equal to the number of vCPUs.
In dataflow streaming, the [default number of threads is 300](https://github.com/apache/beam/blob/98210d99b8530346b66fcffe66b893924c910bea/runners/google-cloud-dataflow-java/worker/src/main/java/org/apache/beam/runners/dataflow/worker/StreamingDataflowWorker.java#L181).

To limit the number of concurrent items being processed a worker, @scaladoc[CustomParallelism](com.spotify.scio.transforms.syntax.SCollectionParallelismSyntax.CustomParallelismSCollection) syntax allows setting a `parallelism` argument on variants of `map`, `filter`, `flatMap`, and `collect`:

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.transforms._

val elements: SCollection[String] = ???
elements.mapWithParallelism(5) { s => s + "_append" }
elements.filterWithParallelism(5) { s => s.nonEmpty }
elements.flatMapWithParallelism(5) { s => s.split(",") }
elements.collectWithParallelism(5) { case s if s.nonEmpty => s + "_append" }
```

# FileDownload

The @scaladoc[FileDownload](com.spotify.scio.transforms.syntax.SCollectionFileDownloadSyntax.FileDownloadSCollection) syntax provides support for downloading arbitrary `URI`s to a local file, then handling the results:

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.transforms._
import scala.jdk.CollectionConverters._
import java.net.URI
import java.nio.file.Files
import java.nio.charset.StandardCharsets
  
val uris: SCollection[URI] = ???
val fileContents: SCollection[String] = uris.mapFile { path =>
  new String(Files.readAllBytes(path), StandardCharsets.UTF_8) 
}
val lines: SCollection[String] = uris.flatMapFile { path => 
  Files.readAllLines(path).asScala
}
```

# Safe flatMap

The @scaladoc[Safe](com.spotify.scio.transforms.syntax.SCollectionSafeSyntax.SpecializedFlatMapSCollection) syntax provides a `safeFlatMap` function that captures any exceptions thrown by the body of the transform and partitions its output into an `SCollection` of successfully-output elements and an `SCollection` of the exception-throwing input elements and the `Throwable` they produced.

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.transforms._

val elements: SCollection[String] = ???
val (ok: SCollection[Int], bad: SCollection[(String, Throwable)]) = elements
  .safeFlatMap { in =>
    in.split(",").map { s => s.toInt }
  }
```

# Deduplicate within a TTL

The @scaladoc[DeduplicateWithin](com.spotify.scio.transforms.syntax.SCollectionDeduplicateSyntax.DeduplicateWithinSCollection) syntax provides a `deduplicateWithin` function that splits a keyed `SCollection` into the first value of each key and the values held back because their key was already seen within a time to live (TTL).
It keeps one timestamp per key with Beam state and timers, so it needs no external store.

Apply it in front of a transform with side effects, for example an @ref:[AsyncDoFn](AsyncDoFn.md), to send one request per key within the TTL:

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.transforms._
import com.spotify.scio.transforms.DoFnWithResource.ResourceType
import org.apache.beam.sdk.transforms.ParDo
import org.joda.time.{Duration, Instant}
import scala.concurrent.Future

class NotifyDoFn extends ScalaAsyncDoFn[(String, String), String, Unit] {
  override def getResourceType: ResourceType = ResourceType.PER_CLASS
  override def createResource(): Unit = ()
  override def processElement(input: (String, String)): Future[String] = ???
}

val events: SCollection[(String, String)] = ???
val (first: SCollection[(String, String)], duplicates: SCollection[(String, (String, Instant))]) =
  events
    .withName("DeduplicateNotifications")
    .deduplicateWithin(Duration.standardHours(1))
val responses: SCollection[String] = first.applyTransform(ParDo.of(new NotifyDoFn))
```

* The TTL is measured in processing time from the first value of a key. Later values do not extend it.
* Each value held back comes with the processing time at which the first value of its key was seen.
* State is kept per key and window. To deduplicate over a period longer than a window, apply it in the global window.
* A runner may process a bundle more than once, so the request can still be sent more than once and must be idempotent. A key stays marked when its request fails without failing the bundle.
* The state belongs to the named transform. Keep the name when updating a streaming pipeline, or the keys already seen are forgotten.
* On bounded input a runner may never fire processing-time timers. Each key and window then outputs one value for the whole job.
* On Dataflow, draining a pipeline waits for its pending processing-time timers, so a drain can take up to one TTL longer.

Java pipelines, and pipelines that only need the first values, can apply @scaladoc[DeduplicateWithinDoFn](com.spotify.scio.transforms.DeduplicateWithinDoFn) directly, for example with `applyPerKeyDoFn`.

# Pipe

The @scaladoc[Pipe](com.spotify.scio.transforms.syntax.SCollectionPipeSyntax.PipeSCollection) syntax provides a method to pass elements of an `SCollection[String]` to a specified command-line program.
Additional arguments allow configuration of the working directory, application environment, and setup & teardown commands.

```scala mdoc:compile-only
import com.spotify.scio.values.SCollection
import com.spotify.scio.transforms._

val elements: SCollection[String] = ???
val upperElements: SCollection[String] = elements.pipe("tr [:lower:] [:upper:]")
```

