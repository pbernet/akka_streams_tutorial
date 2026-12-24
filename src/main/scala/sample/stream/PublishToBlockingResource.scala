package sample.stream

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.DelayOverflowStrategy
import org.apache.pekko.stream.scaladsl.{Flow, Sink, Source}

import java.util.concurrent.{ArrayBlockingQueue, BlockingQueue}
import scala.collection.parallel.CollectionConverters.*
import scala.concurrent.duration.*
import scala.util.Failure

/**
  * n parallel clients -> blocking resource (simulated by java.util.concurrent.BlockingQueue) -> slowSink
  *
  * Doc:
  * https://pekko.apache.org/docs/pekko/current/stream/operators/Source/unfoldResource.html
  */
object PublishToBlockingResource {
  def main(args: Array[String]): Unit = {
    implicit val system: ActorSystem = ActorSystem()

    import system.dispatcher

    val slowSink: Sink[Seq[Int], NotUsed] =
      Flow[Seq[Int]]
        .delay(1.seconds, DelayOverflowStrategy.backpressure)
        .to(Sink.foreach(e => println(s"Reached sink: $e")))

    val blockingResource: BlockingQueue[Int] = new ArrayBlockingQueue[Int](100)

    // Start a new `Source` from some (third party) blocking resource which can be opened, read and closed
    val source: Source[Int, NotUsed] =
      Source.unfoldResource[Int, BlockingQueue[Int]](
        () => blockingResource, //open
        (q: BlockingQueue[Int]) => Some(q.take()), //read
        (_: BlockingQueue[Int]) => {}) //close

    source
      .groupedWithin(10, 2.seconds)
      .watchTermination((_, done) => done.onComplete {
        case Failure(err) =>
          println(s"Flow failed: $err")
        case each => println(s"Server flow terminated: $each")
      })
      .runWith(slowSink)

    // simulate n clients that publish to blockingResource
    (1 to 1000).par.foreach(value => blockingResource.put(value))
  }
}
