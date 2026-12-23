package pekko.grpc.fileupload

import org.apache.pekko.actor.ActorSystem
import pekko.grpc.fileupload.gen.FileServiceHandler
import org.apache.pekko.http.scaladsl.Http
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.DurationInt
import scala.util.{Failure, Success}

/**
  * gRPC server to serve [[FileServiceImpl]]
  * Protobuf resource file: src/main/protobuf/fileupload.proto
  *
  */
object FileServer {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)
  implicit val system: ActorSystem = ActorSystem("FileServer")
  implicit val ec: ExecutionContext = system.dispatcher

  val (host, port) = ("127.0.0.1", 8081)

  // To serve multiple services, see:
  // https://pekko.apache.org/docs/pekko-grpc/current/server/walkthrough.html#serving-multiple-services
  val service = FileServiceHandler.withServerReflection(new FileServiceImpl())

  def main(args: Array[String]): Unit = {
    val bound: Future[Http.ServerBinding] = Http(system)
      .newServerAt(host, port)
      .bind(service)
      .map(_.addToCoordinatedShutdown(hardTerminationDeadline = 10.seconds))

    bound.onComplete {
      case Success(binding) =>
        val address = binding.localAddress
        logger.info(s"gRPC server bound to: ${address.getHostString}:${address.getPort}")
      case Failure(ex) =>
        logger.info("Failed to bind gRPC endpoint, terminating system", ex)
        system.terminate()
    }
  }
}