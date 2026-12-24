package alpakka.env

import org.apache.pekko.actor.{ActorSystem, CoordinatedShutdown, Terminated}
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.ws.*
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.http.scaladsl.server.directives.WebSocketDirectives
import org.apache.pekko.stream.scaladsl.{Flow, Sink, Source}
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.language.postfixOps
import scala.util.{Failure, Success}

/**
  * Websocket echo server
  *
  */
class WebsocketServer extends WebSocketDirectives {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)
  implicit val system: ActorSystem = ActorSystem()

  import system.dispatcher

  val (address, port) = ("127.0.0.1", 6002)
  def run(): Unit = {
    server(address, port)
  }

  def stop(): Future[Terminated] = {
    logger.info("About to shutdown...")
    CoordinatedShutdown(system).run(CoordinatedShutdown.UnknownReason).flatMap(_ => system.whenTerminated)
  }

  private def server(address: String, port: Int): Unit = {

    def echoFlow: Flow[Message, Message, Any] =
      Flow[Message].mapConcat {
        case tm: TextMessage =>
          logger.info(s"WebsocketServer received: $tm")
          TextMessage(Source.single("ACK: ") ++ tm.textStream) :: Nil
        case bm: BinaryMessage =>
          // ignore binary messages but drain content to avoid the stream being clogged
          bm.dataStream.runWith(Sink.ignore)
          Nil
      }

    val websocketRoute: Route =
      path("echo") {
        handleWebSocketMessages(echoFlow)
      }

    val bindingFuture = Http().newServerAt(address, port).bind(websocketRoute)
      .map(_.addToCoordinatedShutdown(hardTerminationDeadline = 3.seconds))
    bindingFuture.onComplete {
      case Success(b) =>
        logger.info("WebsocketServer started, listening on: " + b.localAddress)
      case Failure(e) =>
        logger.info(s"Server could not bind to $address:$port. Exception message: ${e.getMessage}")
        stop()
    }
  }
}

object WebsocketServer {
  lazy val server = new WebsocketServer()

  def main(args: Array[String]): Unit = {
    server.run()
  }

  def apply() = new WebsocketServer()

  def stop() = server.stop()
}
