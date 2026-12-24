package akkahttp

import akkahttp.ReverseProxy.FaultConfig
import akkahttp.ReverseProxy.Mode.Mode
import io.circe.generic.auto.*
import io.circe.parser.decode
import io.circe.syntax.*
import org.apache.pekko.actor.{ActorSystem, CoordinatedShutdown}
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.stream.KillSwitches
import org.apache.pekko.stream.scaladsl.{BroadcastHub, Flow, Sink, Source}
import org.apache.pekko.{Done, NotUsed}
import org.slf4j.{Logger, LoggerFactory}

import java.nio.file.Paths
import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import scala.compiletime.uninitialized
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContextExecutor, Future}
import scala.jdk.CollectionConverters.*
import scala.sys.process.{Process, stringSeqToProcess}
import scala.util.{Failure, Success}

/**
  * Monitor for [[ReverseProxy]]
  *
  * Features:
  * - Real-time traffic monitoring via WebSockets
  * - HTML dashboard to:
  *   - Show traffic data
  *   - Show performance metrics (response times, error rates)
  *   - Fault injection: control the faultiness of the target servers
  */
object ReverseProxyMonitor {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)

  private case class RequestInfo(
                                  id: String,
                                  timestamp: Long,
                                  method: String,
                                  uri: String,
                                  headers: Map[String, String],
                                  clientHost: String,
                                  targetUrl: String,
                                  correlationId: String,
                                  mode: String
                                )

  private case class ResponseInfo(
                                   id: String,
                                   timestamp: Long,
                                   status: Int,
                                   headers: Map[String, String],
                                   responseTimeMs: Long,
                                   correlationId: String,
                                   errorMessage: Option[String] = None
                                 )

  private case class TrafficEntry(
                                   request: RequestInfo,
                                   response: Option[ResponseInfo]
                                 )

  private case class CircuitBreakerStatus(
                                           target: String,
                                           state: String,
                                           closedSince: Option[Long]
                                         )

  private case class ProxyStats(
                                 totalRequests: Long,
                                 totalResponses: Long,
                                 maxHistorySize: Int,
                                 errorRate: Double,
                                 avgResponseTime: Double,
                                 circuitBreakers: List[CircuitBreakerStatus],
                                 mode: String,
                                 targets: List[String],
                                 faults: FaultConfig,
                                 responseCodes: List[Int]
                               )

  // In-memory storage for recent traffic (vs proper time-series DB)
  // Requests stay in arrival order; responses arrive later and are joined by request id
  private val trafficHistory = new ConcurrentLinkedQueue[RequestInfo]()
  private val responses = new ConcurrentHashMap[String, ResponseInfo]()
  private val maxHistorySize = 1000

  // Circuit breaker states storage
  private val circuitBreakerStates = new ConcurrentHashMap[String, CircuitBreakerStatus]()

  // WebSocket broadcast hub for real-time updates
  private var eventSource: Source[String, NotUsed] = uninitialized

  // Mode and targets of the built-in clients, shown in the dashboard header
  @volatile private var clientMode: String = "N/A"
  @volatile private var clientTargets: List[String] = Nil

  def initializeWebUI(system: ActorSystem, mode: Mode, targets: Seq[ReverseProxy.Target], port: Int = 9000): Future[Http.ServerBinding] = {
    implicit val actorSystem: ActorSystem = system
    implicit val executionContext: ExecutionContextExecutor = system.dispatcher

    clientMode = mode.toString
    clientTargets = targets.map(_.url).distinct.toList

    val sharedKillSwitch = KillSwitches.shared("websocket-broadcast")
    val source = Source
      .tick(1.second, 1.second, ())
      .map(_ => getCurrentStats.asJson.noSpaces)
      .via(sharedKillSwitch.flow)
      .runWith(BroadcastHub.sink)

    // Complete the dashboard WebSockets before the server unbinds, so browsers see a normal close
    CoordinatedShutdown(system).addTask(CoordinatedShutdown.PhaseBeforeServiceUnbind, "dashboard-websockets") { () =>
      sharedKillSwitch.shutdown()
      Future.successful(Done)
    }
    eventSource = source

    val route = createRoutes()
    val binding = Http().newServerAt("localhost", port).bind(route)
      .map(_.addToCoordinatedShutdown(hardTerminationDeadline = 3.seconds))

    targets.foreach { target =>
      logCircuitBreakerEvent(target.url, "CLOSED")
    }

    binding.onComplete {
      case Success(b) =>
        logger.info(s"ReverseProxyMonitor: dashboard started at http://localhost:${b.localAddress.getPort}")
      case Failure(e) =>
        logger.error(s"ReverseProxyMonitor: failed to start dashboard: ${e.getMessage}")
    }
    browserClient()
    binding
  }

  def browserClient(): Unit = {
    val os = System.getProperty("os.name").toLowerCase
    if (sys.props.get("monitor.openBrowser").contains("false")) ()
    else if (os == "mac os x") Process(s"open http://127.0.0.1:9000").!
    else if (os.startsWith("windows")) Seq("cmd", "/c", s"start http://127.0.0.1:9000").!
  }


  def logRequest(request: HttpRequest, targetUrl: String, correlationId: String, mode: Mode): String = {
    val requestId = java.util.UUID.randomUUID().toString
    val requestInfo = RequestInfo(
      id = requestId,
      timestamp = Instant.now().toEpochMilli,
      method = request.method.value,
      uri = request.uri.toString(),
      headers = request.headers.map(h => h.name() -> h.value()).toMap,
      clientHost = request.attributes.get(AttributeKeys.remoteAddress)
        .collect { case address: RemoteAddress => address }
        .map(_.toString).getOrElse("unknown"),
      targetUrl = targetUrl,
      correlationId = correlationId,
      mode = mode.toString
    )

    addToHistory(requestInfo)
    logger.debug(s"[$correlationId] ReverseProxyMonitor: logged request -> $targetUrl")
    requestId
  }

  def logResponse(requestId: String, response: HttpResponse, responseTimeMs: Long,
                  correlationId: String, errorMessage: Option[String] = None): Unit = {
    val responseInfo = ResponseInfo(
      id = requestId,
      timestamp = Instant.now().toEpochMilli,
      status = response.status.intValue(),
      headers = response.headers.map(h => h.name() -> h.value()).toMap,
      responseTimeMs = responseTimeMs,
      correlationId = correlationId,
      errorMessage = errorMessage
    )

    updateHistoryWithResponse(requestId, responseInfo)
    logger.debug(s"[$correlationId] ReverseProxyMonitor: logged response -> ${response.status.intValue()} (${responseTimeMs}ms)")
  }

  def logCircuitBreakerEvent(target: String, state: String): Unit = {
    val circuitBreakerStatus = CircuitBreakerStatus(
      target = target,
      state = state,
      closedSince = if (state.equals("CLOSED")) Some(Instant.now().toEpochMilli) else None
    )
    circuitBreakerStates.put(target, circuitBreakerStatus)
    logger.info(s"ReverseProxyMonitor: circuit breaker for: $target changed to: $state")
  }


  private def addToHistory(request: RequestInfo): Unit = {
    trafficHistory.offer(request)
    // Keep history size manageable
    while (trafficHistory.size() > maxHistorySize) {
      Option(trafficHistory.poll()).foreach(evicted => responses.remove(evicted.id))
    }
  }

  private def updateHistoryWithResponse(requestId: String, responseInfo: ResponseInfo): Unit = {
    if (trafficHistory.asScala.exists(_.id == requestId)) responses.put(requestId, responseInfo)
    else logger.warn(s"ReverseProxyMonitor: could not find request entry for response: $requestId")
  }

  private def trafficEntries: List[TrafficEntry] =
    trafficHistory.asScala.toList.map(request => TrafficEntry(request, Option(responses.get(request.id))))

  private def getCurrentStats: ProxyStats = {
    val faults = ReverseProxy.faultConfig
    val entries = trafficEntries
    val totalRequests = entries.size.toLong
    val responsesWithData = entries.flatMap(_.response)
    val totalResponses = responsesWithData.size.toLong
    val errors = responsesWithData.count(_.status >= 400)
    val errorRate = if (totalResponses > 0) errors.toDouble / totalResponses else 0.0
    val avgResponseTime = if (responsesWithData.nonEmpty) {
      responsesWithData.map(_.responseTimeMs).sum.toDouble / responsesWithData.size
    } else 0.0

    ProxyStats(
      totalRequests = totalRequests,
      totalResponses = totalResponses,
      maxHistorySize = maxHistorySize,
      errorRate = errorRate,
      avgResponseTime = avgResponseTime,
      circuitBreakers = circuitBreakerStates.values().asScala.toList,
      mode = clientMode,
      targets = clientTargets,
      faults = faults,
      responseCodes = faults.responseCodes
    )
  }

  private def createRoutes(): Route = {
    import org.apache.pekko.http.scaladsl.model.ws.*

    pathPrefix("api") {
      path("traffic") {
        get {
          complete {
            trafficEntries.takeRight(100).asJson.noSpaces
          }
        }
      } ~
        path("stats") {
          get {
            complete {
              getCurrentStats.asJson.noSpaces
            }
          }
        } ~
        path("faults") {
          post {
            entity(as[String]) { json =>
              decode[FaultConfig](json).left.map(_.getMessage).flatMap(ReverseProxy.updateFaults) match {
                case Right(_) =>
                  complete(HttpEntity(ContentTypes.`application/json`, getCurrentStats.asJson.noSpaces))
                case Left(error) =>
                  complete(StatusCodes.BadRequest, error)
              }
            }
          }
        } ~
        path("ws") {
          handleWebSocketMessages(Flow.fromSinkAndSource(
            Sink.ignore,
            eventSource.map(TextMessage(_))
          ))
        }
    } ~
      pathSingleSlash {
        get {
          val static = "src/main/resources"
          val dashboardHtml = Paths.get(static, "dashboard.html").toFile
          getFromFile(dashboardHtml, ContentTypes.`text/html(UTF-8)`)
        }
      }
  }
}
