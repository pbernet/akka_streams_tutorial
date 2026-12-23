package pekko.grpc.echo

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.grpc.GrpcClientSettings
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.stream.ThrottleMode
import org.apache.pekko.stream.scaladsl.Source
import org.slf4j.{Logger, LoggerFactory}
import pekko.grpc.echo.gen.*

import scala.collection.parallel.CollectionConverters.*
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/**
  * A gRPC chat system in the same fashion as [[akkahttp.WebsocketChatEcho]]
  *
  * Remarks:
  *  - Reuses the same server impl. as [[GreeterServer]] to run as standalone app
  *  - Protobuf resource file: src/main/protobuf/grpcecho.proto
  *
  * Doc:
  * https://pekko.apache.org/docs/pekko-grpc/current/server/walkthrough.html
  * https://github.com/apache/pekko-grpc-quickstart-scala.g8
  */
object GrpcChatEcho {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)
  val systemServer: ActorSystem = ActorSystem("GrpcChatEchoServer")
  val systemClient: ActorSystem = ActorSystem("GrpcChatEchoClient")

  val (host, port) = ("127.0.0.1", 8081)

  def main(args: Array[String]): Unit = {
    server(systemServer, host, port)
    (1 to 2).par.foreach(each => client(each, systemClient, host, port))
  }

  def server(system: ActorSystem, host: String, port: Int): Unit = {
    implicit val sys: ActorSystem = system
    implicit val ec: ExecutionContext = system.dispatcher

    val service = GreeterServiceHandler(new GreeterServiceImpl())

    val bound: Future[Http.ServerBinding] = Http(system)
      .newServerAt(host, port)
      .bind(service)
      .map(_.addToCoordinatedShutdown(hardTerminationDeadline = 10.seconds))

    bound.onComplete {
      case Success(binding) =>
        val address = binding.localAddress
        logger.info(s"gRPC server bound to: ${address.getHostString}:${address.getPort}")
      case Failure(ex) =>
        logger.error("Failed to bind gRPC endpoint, terminating system", ex)
        system.terminate()
    }
  }

  def client(id: Int, system: ActorSystem, host: String, port: Int): Unit = {
    implicit val sys: ActorSystem = system
    implicit val ec: ExecutionContext = system.dispatcher

    val clientSettings = GrpcClientSettings
      .connectToServiceAt(host, port)
      .withTls(false)

    val greeterServiceClient = GreeterServiceClient(clientSettings)

    def runStreamingRequestReplyExample(id: Int): Unit = {
      logger.info(s"Started client: $id")

      val requestStream: Source[HelloRequest, NotUsed] =
        Source(1 to 100)
          .throttle(1, 1.second, 10, ThrottleMode.shaping)
          .map(i => HelloRequest(s"Alice-$id-$i", id))

      val responseStream: Source[HelloReply, NotUsed] = greeterServiceClient.streamHellos(requestStream)

      val done = responseStream
        .runForeach(reply => logger.info(s"Client: $id got streaming reply: ${reply.message}"))

      done.onComplete {
        case Success(_) =>
          logger.info("streamingRequestReply done")
        case Failure(e) =>
          logger.warn(s"Error streamingRequestReply: $e")
      }
    }

    runStreamingRequestReplyExample(id)
  }
}
