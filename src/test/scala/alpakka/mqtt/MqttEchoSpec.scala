package alpakka.mqtt

import org.apache.pekko.actor.{ActorIdentity, ActorSystem, Identify}
import org.apache.pekko.testkit.TestProbe
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

import scala.compiletime.uninitialized
import scala.concurrent.Await
import scala.concurrent.duration.*

/**
  * Integration test for the restart behavior of [[MqttEcho]], see [[MqttBrokerFixture]]
  *
  * Each session of a client registers a system actor "client-connector-<n>", where n is
  * incremented for every new session. So the live connector actors show if the sessions of
  * previous connections are shut down, and the increase of n shows the number of connection attempts.
  */
final class MqttEchoSpec extends AnyWordSpec with Matchers with Eventually with MqttBrokerFixture {
  implicit override val patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(40, Seconds), interval = Span(1, Seconds))

  private var app: MqttEcho.Application = uninitialized

  override def appClass: Class[?] = classOf[MqttEcho.Application]

  "MqttEcho publisher" should {
    "resume after the last acknowledged message when the connection drops" in {
      app = startApp(subscribers = 0)
      eventually(receivedNumbers.size should be >= 5)

      dropConnections(3.seconds)
      val lastBeforeRestart = receivedNumbers.max
      eventually(receivedNumbers.max should be >= lastBeforeRestart + 5)

      val numbers = receivedNumbers
      // Neither does the source of the previous connection keep running, nor does the new one start over
      numbers shouldBe sorted
      // At least once: nothing is lost, only the message in flight during the drop may be published twice
      numbers.distinct shouldBe (1 to numbers.max).toList
    }

    "back off while the broker is unreachable" in {
      app = startApp(subscribers = 0)
      eventually(receivedNumbers.size should be >= 3)
      val connectorBefore = connectorIds(app.systemClient1).max

      dropConnections(6.seconds)
      val lastBeforeRestart = receivedNumbers.max
      eventually(receivedNumbers.max should be > lastBeforeRestart)

      // About one connection attempt per second, not a tight reconnect loop
      (connectorIds(app.systemClient1).max - connectorBefore) should be <= 8
    }
  }

  "MqttEcho subscribers" should {
    "receive messages again after the connection drops" in {
      app = startApp(subscribers = 2)
      eventually {
        subscriberReceived("Sub-1") should not be empty
        subscriberReceived("Sub-2") should not be empty
      }

      dropConnections(3.seconds)
      val lastBeforeDrop = receivedNumbers.max
      eventually {
        subscriberReceived("Sub-1").max should be > lastBeforeDrop + 2
        subscriberReceived("Sub-2").max should be > lastBeforeDrop + 2
      }
    }
  }

  "MqttEcho clients" should {
    "connect once the broker becomes reachable after startup" in {
      disableConnections()
      app = startApp(subscribers = 1)
      Thread.sleep(5000)
      enableConnections()

      eventually {
        receivedNumbers should not be empty
        subscriberReceived("Sub-1") should not be empty
      }
    }

    "shut down the session of the previous connection on each restart" in {
      app = startApp(subscribers = 1)
      eventually {
        receivedNumbers.size should be >= 3
        connectorIds(app.systemClient2) should have size 1
      }
      val publisherBefore = connectorIds(app.systemClient1).max
      val subscriberBefore = connectorIds(app.systemClient2).max

      (1 to 3).foreach { _ =>
        dropConnections(1.second)
        val lastBeforeRestart = receivedNumbers.max
        eventually(receivedNumbers.max should be > lastBeforeRestart)
      }

      eventually {
        val publisherConnectors = connectorIds(app.systemClient1)
        val subscriberConnectors = connectorIds(app.systemClient2)
        // The clients did restart...
        publisherConnectors.max should be > publisherBefore
        subscriberConnectors.max should be > subscriberBefore
        // ...and only the session of the current connection is alive
        publisherConnectors should have size 1
        subscriberConnectors should have size 1
      }
    }
  }

  private def startApp(subscribers: Int): MqttEcho.Application =
    new MqttEcho.Application(proxyHost, proxyPort, publishers = 1, subscribers = subscribers)

  private def connectorIds(system: ActorSystem): List[Int] = {
    val probe = TestProbe()(using system)
    system.actorSelection("/system/client-connector-*").tell(Identify(None), probe.ref)
    probe.receiveWhile(max = 3.seconds, idle = 500.millis) {
      case ActorIdentity(_, Some(ref)) => ref.path.name.stripPrefix("client-connector-").toInt
    }.toList
  }

  override protected def afterEach(): Unit = {
    if (app != null) {
      Await.result(app.systemClient1.terminate(), 10.seconds)
      Await.result(app.systemClient2.terminate(), 10.seconds)
      app = null
    }
    super.afterEach()
  }
}
