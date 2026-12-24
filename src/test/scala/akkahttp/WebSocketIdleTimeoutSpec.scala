package akkahttp

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.ws.{Message, WebSocketIdleTimeoutException, WebSocketRequest}
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.{BufferedReader, InputStreamReader}
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.*
import scala.concurrent.{Await, Promise}
import scala.util.{Try, Using}

/**
  * Checks the WebSocket keep-alive and idle timeout settings in application.conf:
  * a peer that stops answering Pings is dropped, an idle peer that answers them stays connected
  *
  * Takes about receive-idle-timeout (30 s)
  * Run: sbt "testOnly akkahttp.WebSocketIdleTimeoutSpec"
  */
class WebSocketIdleTimeoutSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {
  implicit val system: ActorSystem = ActorSystem("WebSocketIdleTimeoutSpec")

  import system.dispatcher

  private val receiveIdleTimeout: FiniteDuration =
    system.settings.config.getDuration("pekko.http.server.websocket.receive-idle-timeout").toMillis.millis

  override def afterAll(): Unit = Await.result(system.terminate(), 10.seconds)

  test("a dead peer is dropped, an idle live peer stays connected") {
    // Server flows that neither send nor expect messages, so only keep-alive frames are exchanged
    val serverFlowEnds = new ConcurrentHashMap[String, Promise[Try[Done]]]()
    val route = path("ws" / Segment) { name =>
      val ended = serverFlowEnds.computeIfAbsent(name, _ => Promise[Try[Done]]())
      handleWebSocketMessages(
        Flow.fromSinkAndSourceCoupled(Sink.ignore, Source.maybe[Message])
          .watchTermination((_, done) => done.onComplete(ended.success)))
    }
    val binding = Await.result(Http().newServerAt("127.0.0.1", 0).bind(route), 5.seconds)
    val port = binding.localAddress.getPort

    // Dead peer: completes the handshake, then never answers the server's Pings (like a closed laptop lid)
    Using.resource(new Socket("127.0.0.1", port)) { deadPeer =>
      deadPeer.getOutputStream.write(
        ("GET /ws/dead HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
          "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").getBytes)
      new BufferedReader(new InputStreamReader(deadPeer.getInputStream)).readLine() should include("101")

      // Live peer: a Pekko HTTP client that sends nothing, but answers Pings automatically
      val (upgrade, liveClientInboundDone) = Http().singleWebSocketRequest(
        WebSocketRequest(s"ws://127.0.0.1:$port/ws/live"),
        Flow.fromSinkAndSourceMat(Sink.ignore, Source.maybe[Message])(Keep.left))
      Await.result(upgrade, 5.seconds).response.status shouldBe StatusCodes.SwitchingProtocols

      val deadEnd = Await.result(serverFlowEnds.get("dead").future, receiveIdleTimeout + 15.seconds)
      deadEnd.failed.get shouldBe a[WebSocketIdleTimeoutException]

      // The live peer connected after the dead one, so wait a bit beyond its own receive-idle-timeout
      Thread.sleep(3000)
      serverFlowEnds.get("live").isCompleted shouldBe false
      liveClientInboundDone.isCompleted shouldBe false
    }
    Await.result(binding.unbind(), 5.seconds)
  }
}
