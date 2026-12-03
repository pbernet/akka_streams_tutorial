package alpakka.mqtt

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.event.Logging
import org.apache.pekko.stream.RestartSettings
import org.apache.pekko.stream.connectors.mqtt.*
import org.apache.pekko.stream.connectors.mqtt.scaladsl.{MqttSink, MqttSource}
import org.apache.pekko.stream.scaladsl.*
import org.apache.pekko.util.ByteString
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.duration.*
import scala.sys.process.{Process, stringSeqToProcess}


/**
  * MQTT 3.1.1 echo flow based on Eclipse Paho
  * Shows Publisher/Subscriber client(s), which reconnect with backoff (via RestartSink/RestartSource)
  * on initial connection failures as well as on subsequent connection failures
  * See also: [[MqttEcho]]
  *
  * Doc:
  * https://pekko.apache.org/docs/pekko-connectors/current/mqtt.html
  * https://akka.io/alpakka-samples/mqtt-to-kafka/example.html
  * https://akka.io/alpakka-samples/mqtt-to-kafka/full-source.html
  *
  * Prerequisite:
  * Start the docker MQTT Broker from: /docker/docker-compose.yml
  * e.g. by cmd line: docker-compose up -d mosquitto
  *
  * Simulate failure scenarios by manually re-starting mosquitto container:
  * docker-compose down
  * docker-compose up -d mosquitto
  * OR
  * docker-compose restart mosquitto
  */
object MqttPahoEcho {
  private val topic = "myTopic"

  def main(args: Array[String]): Unit = {
    new Application()
    browserClient()
  }

  private def browserClient() = {
    val os = System.getProperty("os.name").toLowerCase
    val url = "http://localhost:8092"
    if (os == "mac os x") Process(s"open $url").!
    else if (os.startsWith("windows")) Seq("cmd", "/c", s"start $url").!
  }

  private[mqtt] class Application(host: String = "127.0.0.1", port: Int = 1883, publishers: Int = 1, subscribers: Int = 2) {
    private val logger: Logger = LoggerFactory.getLogger(this.getClass)
    implicit val system: ActorSystem = ActorSystem()

    import system.dispatcher

    private val connectionSettings = MqttConnectionSettings(s"tcp://$host:$port", "", new MemoryPersistence)
      // Setting this to `true` does not work as expected
      // Instead we use RestartSink/RestartSource to reconnect in the publisher/subscriber
      .withAutomaticReconnect(false)

    // Log the restarts at debug level, except the first one
    private val restartSettings = RestartSettings(minBackoff = 1.second, maxBackoff = 5.seconds, randomFactor = 0.2)
      .withLogSettings(RestartSettings.LogSettings(Logging.DebugLevel).withCriticalLogLevel(Logging.InfoLevel, 1))

    (1 to publishers).foreach(clientPublisher)
    // Delay the subscription to get a "last known good value" e.g. 6
    system.scheduler.scheduleOnce(5.seconds)((1 to subscribers).foreach(clientSubscriber))

    private def clientPublisher(id: Int): Unit = {
      val clientId = s"Pub-$id"

      Source(1 to 100)
        .throttle(1, 1.second)
        .map { each =>
          val payload = s"$id-$each"
          logger.info(s"$clientId sending payload: $payload")
          // On the server each new retained message overwrites the previous one
          MqttMessage(topic, ByteString(payload)).withRetained(true)
        }
        .runWith(RestartSink.withBackoff(restartSettings) { () =>
          MqttSink(connectionSettings.withClientId(clientId), MqttQoS.AtLeastOnce)
        })
      ()
    }

    private def clientSubscriber(id: Int): Unit = {
      val clientId = s"Sub-$id"

      RestartSource.withBackoff(restartSettings) { () =>
        MqttSource.atMostOnce(connectionSettings.withClientId(clientId), MqttSubscriptions(topic, MqttQoS.AtLeastOnce), bufferSize = 8)
          .mapMaterializedValue(_.foreach(_ => logger.info(s"$clientId subscribed to: $topic")))
      }.runForeach(msg => logger.info(s"$clientId received payload: ${msg.payload.utf8String}"))
      ()
    }
  }
}
