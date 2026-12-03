package alpakka.mqtt

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.event.Logging
import org.apache.pekko.stream.connectors.mqtt.streaming.*
import org.apache.pekko.stream.connectors.mqtt.streaming.scaladsl.{ActorMqttClientSession, Mqtt}
import org.apache.pekko.stream.scaladsl.{RestartSource, Sink, Source, Tcp}
import org.apache.pekko.stream.{KillSwitches, RestartSettings}
import org.apache.pekko.util.ByteString
import org.slf4j.{Logger, LoggerFactory}

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.DurationInt
import scala.sys.process.{Process, stringSeqToProcess}

/**
  * MQTT 3.1.1 streaming echo flow
  * See also: [[MqttPahoEcho]]
  *
  * Doc:
  * https://pekko.apache.org/docs/pekko-connectors/current/mqtt-streaming.html
  *
  * Each client reconnects with backoff (via RestartSource) on startup as well as during operation, see:
  * https://discuss.lightbend.com/t/alpakka-mqtt-streaming-client-does-not-complain-when-there-is-no-tcp-connection/7113/4
  *
  * Each connection has its own session, which is shut down when the connection is lost.
  * On a reconnect, the publisher resumes after the last element acknowledged (PubAck) by the broker.
  *
  * Additional inspirations:
  * https://github.com/michalstutzmann/scala-util/tree/master/src/main/scala/com/github/mwegrz/scalautil/mqtt
  *
  * Prerequisites:
  * Start the docker MQTT broker from: /docker/docker-compose.yml
  * e.g. by cmd line: docker-compose up -d mosquitto
  */
object MqttEcho {
  private val topic = "myTopic"

  // Carried with a Publish command and called when its PubAck is received
  private type OnAck = () => Unit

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
    val systemClient1: ActorSystem = ActorSystem("MqttEchoClient1")
    val systemClient2: ActorSystem = ActorSystem("MqttEchoClient2")

    // Log the restarts at debug level, except the first one
    private val restartSettings = RestartSettings(minBackoff = 1.second, maxBackoff = 5.seconds, randomFactor = 0.2)
      .withLogSettings(RestartSettings.LogSettings(Logging.DebugLevel).withCriticalLogLevel(Logging.InfoLevel, 1))

    (1 to publishers).foreach(clientPublisher)
    // Delay the subscription to get a "last known good value" e.g. 6
    systemClient2.scheduler.scheduleOnce(5.seconds)((1 to subscribers).foreach(clientSubscriber))(using systemClient2.dispatcher)

    private def clientPublisher(id: Int): Unit = {
      // Survives reconnects, so that a new connection resumes after the last acknowledged element
      val lastAcked = new AtomicInteger(0)

      runClient(s"Pub-$id", systemClient1, whenConnected = session =>
        Source(lastAcked.get + 1 to 100)
          .throttle(1, 1.second)
          .map { each =>
            val payload = s"$id-$each"
            logger.info(s"Pub-$id sending payload: $payload")
            // On the server each new retained message overwrites the previous one
            val publish = Publish(ControlPacketFlags.RETAIN | PublishQoSFlags.QoSAtLeastOnceDelivery, topic, ByteString(payload))
            session ! Command[OnAck](publish, () => lastAcked.set(each))
          }
      )
    }

    private def clientSubscriber(id: Int): Unit = {
      val subscribe = Command[OnAck](Subscribe(List(topic -> SubscribeQoSFlags.QoSAtMostOnceDelivery)))
      runClient(s"Sub-$id", systemClient2, commands = Source.single(subscribe))
    }

    // Common client for Publisher/Subscriber, which reconnects with backoff when the connection is lost.
    // Per connection: a new session, which sends Connect followed by the commands, and runs whenConnected after the ConnAck
    private def runClient(clientId: String,
                          system: ActorSystem,
                          commands: Source[Command[OnAck], NotUsed] = Source.empty,
                          whenConnected: ActorMqttClientSession => Source[Any, NotUsed] = _ => Source.empty): Unit = {
      implicit val sys: ActorSystem = system
      import system.dispatcher

      RestartSource.withBackoff(restartSettings) { () =>
        logger.info(s"$clientId connecting to: $host:$port")
        val session = ActorMqttClientSession(MqttSessionSettings())
        val killSwitch = KillSwitches.shared(clientId)
        val mqttFlow = Mqtt.clientSessionFlow[OnAck](session, ByteString(clientId)).join(Tcp().outgoingConnection(host, port))

        Source.single(Command[OnAck](Connect(clientId, ConnectFlags.CleanSession)))
          .concat(commands)
          // Keep the connection open
          .concat(Source.never)
          .via(mqttFlow)
          .map {
            case Right(Event(_: ConnAck, _)) =>
              logger.info(s"$clientId received ConnAck")
              whenConnected(session).via(killSwitch.flow).runWith(Sink.ignore)
              ()
            case Right(Event(_: SubAck, _)) =>
              logger.info(s"$clientId received SubAck")
            case Right(Event(pa: PubAck, onAck)) =>
              logger.info(s"$clientId received PubAck for: ${pa.packetId}")
              onAck.foreach(_())
            case Right(Event(p: Publish, _)) =>
              logger.info(s"$clientId received payload: ${p.payload.utf8String}")
            case other =>
              logger.debug(s"$clientId received: $other")
          }
          .watchTermination { (_, done) =>
            done.onComplete { result =>
              killSwitch.shutdown()
              session.shutdown()
              logger.info(s"$clientId lost connection with: $result. Reconnecting...")
            }
          }
      }.runWith(Sink.ignore)
      ()
    }
  }
}
