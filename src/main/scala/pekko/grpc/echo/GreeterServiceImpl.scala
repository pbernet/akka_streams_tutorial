package pekko.grpc.echo

import com.google.protobuf.timestamp.Timestamp
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{BroadcastHub, Keep, MergeHub, Sink, Source}
import org.slf4j.{Logger, LoggerFactory}
import pekko.grpc.echo.gen.*

import java.time.Instant
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/**
  * For simplicity reasons all the grpc server sources are kept here
  */
class GreeterServiceImpl(implicit mat: Materializer) extends GreeterService {
  import mat.executionContext
  val logger: Logger = LoggerFactory.getLogger(this.getClass)

  val replyFun: HelloRequest => HelloReply = request => HelloReply(s"Hello, ${request.name}")
  val (inboundHub: Sink[HelloRequest, NotUsed], outboundHub: Source[HelloReply, NotUsed]) =
    MergeHub.source[HelloRequest]
      .wireTap(each => logger.debug(s"Received streamHellos request from client: ${each.clientId}"))
      .map(replyFun)
      .toMat(BroadcastHub.sink[HelloReply])(Keep.both)
      .run()

  // Metadata attributes for now transported as part of payload
  override def sayHello(in: HelloRequest): Future[HelloReply] = {
    logger.info(s"Received from client: ${in.clientId} single msg: ${in.name}")
    Future.successful(HelloReply(s"ACK, ${in.name}", Some(now())))
  }

  // Receive a batch/stream of elements and ACK at the end
  override def itKeepsTalking(in: Source[HelloRequest, NotUsed]): Future[HelloReply] = {
    in
      .wireTap(each => logger.info(s"Received from client: ${each.clientId} streamed msg: ${each.name}"))
      .runWith(Sink.seq)
      .map(elements => HelloReply(s"ACK, ${elements.map(_.name).mkString(", ")}"))
  }

  // Example of an application level heartbeat: server -> client
  // vs dedicated Health service, according to spec:
  // https://github.com/grpc/grpc/blob/master/doc/health-checking.md
  // https://github.com/akka/akka-grpc/issues/700
  override def itKeepsReplying(in: HelloRequest): Source[HelloReply, NotUsed] = {
    logger.info("Starting heartbeat...")

    Source
      .tick(initialDelay = 0.seconds, interval = 1.seconds, "heartbeat")
      .map(message => HelloReply(message, Some(now())))
      .mapMaterializedValue(_ => NotUsed)
  }

  override def streamHellos(in: Source[HelloRequest, NotUsed]): Source[HelloReply, NotUsed] = {

    // Reply to asking client only
    // in.map(replyFun)

    // Reply to all clients, like a chat room
    in.runWith(inboundHub)
    outboundHub
  }

  private def now(): Timestamp = Timestamp(Instant.now().getEpochSecond, 0)
}
