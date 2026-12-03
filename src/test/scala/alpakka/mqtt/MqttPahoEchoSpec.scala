package alpakka.mqtt

import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

import scala.compiletime.uninitialized
import scala.concurrent.Await
import scala.concurrent.duration.*

/**
  * Integration test for the restart behavior of [[MqttPahoEcho]], see [[MqttBrokerFixture]]
  */
final class MqttPahoEchoSpec extends AnyWordSpec with Matchers with Eventually with MqttBrokerFixture {
  implicit override val patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(40, Seconds), interval = Span(1, Seconds))

  private var app: MqttPahoEcho.Application = uninitialized

  override def appClass: Class[?] = classOf[MqttPahoEcho.Application]

  "MqttPahoEcho publisher" should {
    "keep publishing in order when the connection drops" in {
      app = startApp(subscribers = 0)
      eventually(receivedNumbers.size should be >= 5)

      dropConnections(3.seconds)
      val lastBeforeDrop = receivedNumbers.max
      eventually(receivedNumbers.max should be >= lastBeforeDrop + 5)

      val numbers = receivedNumbers
      // The publisher continues where it was, instead of starting over
      numbers shouldBe sorted
      // At least once: nothing is lost, only the message in flight during the drop may be published twice
      numbers.distinct shouldBe (numbers.min to numbers.max).toList
    }
  }

  "MqttPahoEcho subscribers" should {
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

  "MqttPahoEcho clients" should {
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
  }

  private def startApp(subscribers: Int): MqttPahoEcho.Application =
    new MqttPahoEcho.Application(proxyHost, proxyPort, publishers = 1, subscribers = subscribers)

  override protected def afterEach(): Unit = {
    if (app != null) {
      Await.result(app.system.terminate(), 10.seconds)
      app = null
    }
    super.afterEach()
  }
}
