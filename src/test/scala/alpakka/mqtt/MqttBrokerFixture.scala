package alpakka.mqtt

import ch.qos.logback.classic.Logger as LogbackLogger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import eu.rekawek.toxiproxy.{Proxy, ToxiproxyClient}
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.eclipse.paho.client.mqttv3.{MqttConnectOptions, MqttMessage, MqttClient as PahoClient}
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach, Suite}
import org.slf4j.LoggerFactory
import org.testcontainers.containers.{GenericContainer, Network, ToxiproxyContainer}
import org.testcontainers.utility.DockerImageName

import java.util.concurrent.ConcurrentLinkedQueue
import scala.compiletime.uninitialized
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*

/**
  * MQTT broker for the integration tests of the MQTT examples
  *
  * The clients of an example reach the broker via ToxiProxy (proxyHost:proxyPort), so a test can drop
  * their connections (and refuse new ones) by disabling the proxy, without restarting the broker.
  * An observer client, connected directly to the broker, records the payloads "1-<number>" published to "myTopic".
  *
  * What the subscribers of the example receive is taken from the log events of its appClass, which
  * are collected in memory (not from the log file, which other processes may write to as well).
  */
trait MqttBrokerFixture extends BeforeAndAfterAll with BeforeAndAfterEach {
  this: Suite =>

  private class MosquittoContainer extends GenericContainer[MosquittoContainer](DockerImageName.parse("eclipse-mosquitto:2"))

  private val network = Network.newNetwork()
  private val mosquitto = new MosquittoContainer()
    .withCommand("mosquitto", "-c", "/mosquitto-no-auth.conf")
    .withExposedPorts(1883)
    .withNetwork(network)
    .withNetworkAliases("mosquitto")
  private val toxiproxy = new ToxiproxyContainer("ghcr.io/shopify/toxiproxy:2.12.0").withNetwork(network)

  private var proxy: Proxy = uninitialized
  private var observer: PahoClient = uninitialized
  private val received = new ConcurrentLinkedQueue[Int]()
  private val appLog = new ListAppender[ILoggingEvent]()

  // The class of the example, which logs "<clientId> received payload: 1-<number>"
  def appClass: Class[?]

  def proxyHost: String = toxiproxy.getHost

  // ToxiProxyContainer reserves 31 ports, starting at 8666
  def proxyPort: Int = toxiproxy.getMappedPort(8666)

  // The numbers of the payloads received by the observer, in the order received
  def receivedNumbers: List[Int] = received.asScala.toList

  // Closes all connections and refuses new ones until enableConnections
  def disableConnections(): Unit = proxy.disable()

  def enableConnections(): Unit = proxy.enable()

  // The numbers of the payloads the subscriber with clientId logged as received
  def subscriberReceived(clientId: String): List[Int] = {
    val prefix = s"$clientId received payload: 1-"
    val messages = appLog.synchronized(appLog.list.asScala.toList).map(_.getFormattedMessage)
    messages.collect { case message if message.startsWith(prefix) => message.stripPrefix(prefix).takeWhile(_.isDigit).toInt }
  }

  def dropConnections(outage: FiniteDuration): Unit = {
    disableConnections()
    Thread.sleep(outage.toMillis)
    enableConnections()
  }

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    appLog.start()
    appLogger.addAppender(appLog)
    mosquitto.start()
    toxiproxy.start()
    proxy = new ToxiproxyClient(toxiproxy.getHost, toxiproxy.getControlPort)
      .createProxy("mqtt", "0.0.0.0:8666", "mosquitto:1883")

    observer = new PahoClient(s"tcp://${mosquitto.getHost}:${mosquitto.getMappedPort(1883)}", "observer", new MemoryPersistence())
    val options = new MqttConnectOptions()
    options.setCleanSession(true)
    observer.connect(options)
    observer.subscribe("myTopic", 1, (_: String, message: MqttMessage) => {
      val payload = new String(message.getPayload)
      // Ignore the empty payload which clears the retained message
      if (payload.nonEmpty) received.add(payload.stripPrefix("1-").toInt)
      ()
    })
  }

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    // Clear the retained message of the previous test
    observer.publish("myTopic", Array.emptyByteArray, 1, true)
    received.clear()
    appLog.synchronized(appLog.list.clear())
  }

  override protected def afterEach(): Unit = {
    enableConnections()
    super.afterEach()
  }

  override protected def afterAll(): Unit = {
    observer.disconnect()
    observer.close()
    toxiproxy.stop()
    mosquitto.stop()
    network.close()
    appLogger.detachAppender(appLog)
    super.afterAll()
  }

  private def appLogger: LogbackLogger = LoggerFactory.getLogger(appClass).asInstanceOf[LogbackLogger]
}
