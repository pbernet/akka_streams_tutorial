package akkahttp

import akkahttp.ReverseProxy.Mode.Mode
import com.typesafe.config.{ConfigFactory, ConfigValueFactory}
import io.circe.*
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.http.scaladsl.model.Uri.Authority
import org.apache.pekko.http.scaladsl.model.headers.{Host, RawHeader}
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.http.scaladsl.settings.ServerSettings
import org.apache.pekko.http.scaladsl.{Http, HttpExt}
import org.apache.pekko.pattern.{CircuitBreaker, CircuitBreakerOpenException}
import org.apache.pekko.stream.ThrottleMode
import org.apache.pekko.stream.scaladsl.{Flow, Sink, Source}
import org.apache.pekko.util.ByteString
import org.bouncycastle.util.encoders.Hex
import org.slf4j.{Logger, LoggerFactory}

import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentHashMap, ThreadLocalRandom}
import scala.collection.parallel.CollectionConverters.ImmutableIterableIsParallelizable
import scala.concurrent.*
import scala.concurrent.duration.DurationInt
import scala.util.{Failure, Success}

/**
  * This conceptual all-in-one PoC is inspired by:
  * https://github.com/mathieuancelin/akka-http-reverse-proxy
  *
  * Features ReverseProxy:
  *  - Weighted round-robin load balancing
  *  - Retry on HTTP 5xx from target servers
  *  - CircuitBreaker per target server to avoid overload
  *  - HTTP Header `X-Correlation-ID` for tracing (only for Mode.local)
  *  - HTTP Header `X-Content-Hash` as an example of an on-the-fly processing scenario
  *  - Visualize traffic with [[ReverseProxyMonitor]]
  *  - Clients may use HTTP/1.1 or HTTP/2 (prior knowledge or h2c upgrade), targets are reached via HTTP/1.1
  *  - HTTP/2 connections are protected by the default `frame-type-throttle` (RST_STREAM / empty DATA frame floods)
  *
  * Mode.local (default):
  * HTTP client(s) --> ReverseProxy --> local target server(s)
  *
  * Mode.remote:
  * HTTP client(s) --> ReverseProxy --> remote target server(s)
  *
  * Remarks:
  *  - The target server selection is via the "Host" HTTP header
  *  - Local/Remote target servers can be made faulty to show Retry/CircuitBreaker behavior:
  *    use the "Fault injection" panel in [[ReverseProxyMonitor]] (healthy by default)
  *  - On top of the built-in client, you may also try other clients, see below
  *  - This PoC may not scale well, because the 'round robin' implementation
  *    with [[requestCounter]] means shared state
  *
  * Gatling client: [[ReverseProxySimulation]]
  *
  * curl client:
  * curl -H "Host: local" -H "X-Correlation-ID: 1-1" -o - -i -w " %{time_total}\n" http://127.0.0.1:8080/mypath
  * curl -H "Host: remote" -o - -i -w " %{time_total}\n" http://127.0.0.1:8080/status/200
  * curl --http2-prior-knowledge -H "Host: remote" -i http://127.0.0.1:8080/status/200
  * curl --http2 -H "Host: local" -i http://127.0.0.1:8080/mypath
  *
  * wrk perf clients:
  * wrk -t1 -c5 -d10s -H "Host: local" -H "X-Correlation-ID: wrk-t1" --latency http://127.0.0.1:8080/mypath &
  * wrk -t1 -c5 -d10s -H "Host: local" -H "X-Correlation-ID: wrk-t2" --latency http://127.0.0.1:8080/mypath &
  *
  * Without Correlation-ID:
  * wrk -t2 -c10 -d10s -H "Host: remote" --latency http://127.0.0.1:8080/status/200
  *
  * Doc:
  * https://pekko.apache.org/docs/pekko/current/common/circuitbreaker.html
  * https://pekko.apache.org/docs/pekko-http/current//implications-of-streaming-http-entity.html
  * https://pekko.apache.org/docs/pekko-http/current/common/timeouts.html#request-timeout
  */
object ReverseProxy {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)
  implicit lazy val system: ActorSystem = ActorSystem()

  implicit lazy val executionContext: ExecutionContextExecutor = system.dispatcher

  lazy val http: HttpExt = Http(system)

  val circuitBreakers = new ConcurrentHashMap[String, CircuitBreaker]()
  val requestCounter = new AtomicInteger(0)

  // Not forwarded in either direction: they describe one connection, not the message
  val hopByHopRequestHeaders: Set[String] = Set("connection", "upgrade", "http2-settings")
  val hopByHopResponseHeaders: Set[String] = Set("connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade")

  val proxyHost = "127.0.0.1"
  val proxyPort = 8080

  val services: Map[Mode, Seq[Target]] = Map(
    Mode.local -> Seq(
      Target.weighted("http://127.0.0.1:9081", 1),
      Target.weighted("http://127.0.0.1:9082", 2),
      Target.weighted("http://127.0.0.1:9083", 3)
    ),
    Mode.remote -> Seq(
      Target.weighted("https://httpbingo.org:443", 1),
      Target.weighted("https://httpbingo.org:443", 2),
      Target.weighted("https://httpbingo.org:443", 3)
    )
  )

  // Set via the "Fault injection" panel in ReverseProxyMonitor
  // Raise the failure rate to provoke retries on ReverseProxy and thus the CircuitBreaker to open
  @volatile private var faults = FaultConfig(failureRate = 0, failureCodes = List(500, 503))

  def faultConfig: FaultConfig = faults

  def updateFaults(config: FaultConfig): Either[String, FaultConfig] =
    config.validated.map { valid =>
      faults = valid
      logger.info(s"ReverseProxy: fault config changed to: $valid, responseCodes: ${valid.responseCodes}")
      valid
    }

  def main(args: Array[String]): Unit = {
    localTargetServers(maxConnections = 100) // 1-1024
    reverseProxy()

    // Switch mode to let ReverseProxy forward client requests to local/remote target server(s)
    // Note that the remote servers can not interpret the X-Correlation-ID header
    val mode = Mode.local
    clients(nbrOfClients = 10, requestsPerClient = 100, mode)
    ReverseProxyMonitor.initializeWebUI(system, mode, services(mode))
  }

  // HTTP client(s)
  def clients(nbrOfClients: Int = 1, requestsPerClient: Int = 1, mode: Mode): Unit = {
    logger.info(s"ReverseProxy: Running $nbrOfClients client(s), each sending $requestsPerClient requests")
    val clients = 1 to nbrOfClients
    clients.par.foreach(clientID => httpClient(clientID, proxyHost, proxyPort, mode, requestsPerClient))

    def httpClient(clientId: Int, proxyHost: String, proxyPort: Int, targetHost: Mode, nbrOfRequests: Int) = {
      def logResponse(response: HttpResponse): Unit = {
        val id = response.header("X-Correlation-ID").fold("N/A")(_.value())
        val msg = response.entity.dataBytes.runReduce(_ ++ _).map(data => data.utf8String)
        msg.onComplete(msg => logger.info(s"[$id] Client: $clientId got response: ${response.status.intValue()} with msg: ${msg.getOrElse("N/A")}"))
      }

      // Evaluated per request, so that changes in the "Fault injection" panel take effect immediately
      def path: String = mode match {
        case Mode.local => ""
        case Mode.remote => faultConfig.remotePath
      }

      Source(1 to nbrOfRequests)
        .throttle(1, 2.seconds, 10, ThrottleMode.shaping)
        .wireTap(each => logger.info(s"[$clientId-$each] Client: $clientId about to send request..."))
        .mapAsync(1)(each => http.singleRequest(HttpRequest(uri = s"http://$proxyHost:$proxyPort/$path")
          .withHeaders(Seq(RawHeader("Host", targetHost.toString), RawHeader("X-Correlation-ID", s"$clientId-$each")))))
        .wireTap(response => logResponse(response))
        .runWith(Sink.ignore)
    }
  }

  // ReverseProxy server
  def reverseProxy(): Unit = {
    def errorResponse(status: StatusCode, id: String, message: String): HttpResponse = HttpResponse(
      status,
      entity = HttpEntity(ContentTypes.`application/json`, Json.obj("error" -> Json.fromString(message)).noSpaces)
    ).withHeaders(RawHeader("X-Correlation-ID", id))

    def handlerWithCircuitBreaker(request: HttpRequest): Future[HttpResponse] = {
      // The effective URI has the host for HTTP/1.1 (from Host) and HTTP/2 (from :authority)
      val host = request.uri.authority.host.address()
      val mode = Mode.values.find(_.toString == host).getOrElse(Mode.local)
      val id = request.header("X-Correlation-ID").fold("N/A")(_.value())

      val startTime = System.currentTimeMillis()

      def errorResponseFor(e: Throwable): HttpResponse = e match {
        case e: CircuitBreakerOpenException => errorResponse(StatusCodes.BadGateway, id, e.getMessage)
        case _: TimeoutException => errorResponse(StatusCodes.GatewayTimeout, id, "Target server timeout")
        case e => errorResponse(StatusCodes.BadGateway, id, e.getMessage)
      }

      def headers(target: Target): Seq[HttpHeader] =
        (request.headers.filterNot(_.name() == "Host") :+
          Host(target.host, target.port) :+
          RawHeader("X-Forwarded-Host", host) :+
          RawHeader("X-Forwarded-Scheme", request.uri.scheme) :+
          RawHeader("X-Correlation-ID", id))
          // Filter Timeout-Access to avoid log noise, see: https://github.com/akka/akka-http/issues/64
          .filterNot(_.name() == "Timeout-Access")
          // Hop-by-hop headers describe one connection, e.g. an h2c upgrade from the client
          .filterNot(h => hopByHopRequestHeaders(h.lowercaseName()))

      def withoutHopByHopHeaders(response: HttpResponse): HttpResponse =
        response.withHeaders(response.headers.filterNot(h => hopByHopResponseHeaders(h.lowercaseName())))

      def uri(target: Target): Uri =
        request.uri.copy(
          scheme = target.scheme,
          authority = Authority(Uri.NamedHost(target.host), target.port))

      def contentHashHeader: Flow[ByteString, RawHeader, NotUsed] =
        Flow[ByteString]
          .fold(MessageDigest.getInstance("SHA-256")) { (digest, chunk) =>
            digest.update(chunk.toArray)
            digest
          }
          .map(digest => RawHeader("X-Content-Hash", Hex.toHexString(digest.digest())))


      services.get(mode) match {
        case Some(rawSeq) =>
          val seq = rawSeq.flatMap(t => (1 to t.weight).map(_ => t))
          val index = requestCounter.incrementAndGet() % (if (seq.isEmpty) 1 else seq.size)
          val target = seq(index)
          logger.info(s"[$id] ReverseProxy: Forwarding request to $mode target server: ${target.url}")

          val requestId = ReverseProxyMonitor.logRequest(request, target.url, id, mode)

          val circuitBreaker = circuitBreakers.computeIfAbsent(target.url, _ => {
            val cb = new CircuitBreaker(
              system.scheduler,
              maxFailures = 5,
              // Needs to be shorter than pekko-http 'request-timeout' (20s)
              // If not, clients get 503 from pekko-http
              callTimeout = 5.seconds,
              resetTimeout = 5.seconds)
            cb.onOpen(ReverseProxyMonitor.logCircuitBreakerEvent(target.url, "OPENED"))
            cb.onClose(ReverseProxyMonitor.logCircuitBreakerEvent(target.url, "CLOSED"))
            cb.onHalfOpen(ReverseProxyMonitor.logCircuitBreakerEvent(target.url, "HALF-OPENED"))
            cb
          })

          //  Example of an on-the-fly processing scenario
          val hashFuture = request.entity.dataBytes
            .via(contentHashHeader)
            .runWith(Sink.head)

          hashFuture.flatMap { hashHeader =>
            val proxyReq = request
              .withUri(uri(target))
              .withProtocol(HttpProtocols.`HTTP/1.1`) // the client pool to the targets speaks HTTP/1.1
              .withHeaders(headers(target) :+ hashHeader)

            // CircuitBreaker wraps the retry logic
            circuitBreaker.withCircuitBreaker {
              Retry.retry[HttpResponse](times = 3) {
                http.singleRequest(proxyReq)
              }
            }
          }.map(withoutHopByHopHeaders).andThen {
            case Success(response) =>
              ReverseProxyMonitor.logResponse(requestId, response, System.currentTimeMillis() - startTime, id)
            case Failure(exception) =>
              ReverseProxyMonitor.logResponse(requestId, errorResponseFor(exception), System.currentTimeMillis() - startTime, id, Some(exception.getMessage))
          }.recover {
            case exception => errorResponseFor(exception)
          }
        case None =>
          val requestId = ReverseProxyMonitor.logRequest(request, host, id, mode)
          val notFoundResponse = errorResponse(StatusCodes.NotFound, id, s"$host not found")
          ReverseProxyMonitor.logResponse(requestId, notFoundResponse, System.currentTimeMillis() - startTime, id, Some("Host not found"))
          Future.successful(notFoundResponse)
      }
    }
    val futReverseProxy = Http().newServerAt(proxyHost, proxyPort).bind(handlerWithCircuitBreaker)
      .map(_.addToCoordinatedShutdown(hardTerminationDeadline = 3.seconds))

    futReverseProxy.onComplete {
      case Success(b) =>
        logger.info(s"ReverseProxy: started, listening on: ${b.localAddress}")
      case Failure(e) =>
        logger.info(s"ReverseProxy: failed. Exception message: ${e.getMessage}")
        system.terminate()
    }
  }

  // Local target servers (with faulty behavior and throttled)
  def localTargetServers(maxConnections: Int): Unit = {
    val echoRoute: Route =
      extractRequest { request =>
        complete {
          Thread.sleep(ThreadLocalRandom.current.nextInt(1, 20) * 100)
          val id = request.header("X-Correlation-ID").fold("N/A")(_.value())

          val responseCodes = faultConfig.responseCodes
          val randomResponseCode = responseCodes(new scala.util.Random().nextInt(responseCodes.length))
          logger.info(s"[$id] Target server: ${request.uri.authority.host}:${request.uri.effectivePort} got echo request, reply with: $randomResponseCode")
          (StatusCode.int2StatusCode(randomResponseCode), Seq(RawHeader("X-Correlation-ID", id)))
        }
      }

    services.get(Mode.local).foreach(targetSeq =>
      targetSeq.foreach(target => {

        // Tweaked config to throttle target servers
        val tweakedConf = ConfigFactory.empty()
          .withValue("pekko.http.server.max-connections", ConfigValueFactory.fromAnyRef(maxConnections))
          .withFallback(ConfigFactory.load())
        val serverSettings = ServerSettings(tweakedConf)
        val futTargetServer = Http().newServerAt(target.host, target.port)
          .withSettings(serverSettings)
          .bind(echoRoute)
          .map(_.addToCoordinatedShutdown(hardTerminationDeadline = 3.seconds))

        futTargetServer.onComplete {
          case Success(b) =>
            logger.info(s"Local target server: started, listening on: ${b.localAddress}")
          case Failure(e) =>
            logger.info(s"Local target server: could not bind to... Exception message: ${e.getMessage}")
            system.terminate()
        }
      }
      )
    )
  }

  // Models
  case class Target(scheme: String, host: String, port: Int, weight: Int = 1, protocol: HttpProtocol = HttpProtocols.`HTTP/1.1`) {
    def url: String = s"$scheme://$host:$port"
  }

  object Target {
    def apply(url: String): Target = {
      url.split("://|:").toList match {
        case scheme :: host :: port :: Nil => Target(scheme, host, port.toInt)
        case _ => throw new RuntimeException(s"Can not resolve target url: $url.")
      }
    }

    // weight: 1-n, higher value means more requests will reach this server
    def weighted(url: String, weight: Int): Target = {
      Target(url).copy(weight = weight)
    }
  }

  // failureRate: 0-100 in steps of 10, each step turns one of the 10 responseCodes into a failure code
  // failureCodes: used in turn for the failing entries; 5xx are retried by ReverseProxy, 429 is passed through
  case class FaultConfig(failureRate: Int, failureCodes: List[Int]) {
    private def failingEntries: Int = failureRate / 10

    def responseCodes: List[Int] =
      List.fill(10 - failingEntries)(200) ++
        (0 until failingEntries).map(i => failureCodes(i % failureCodes.size))

    // For Mode.remote: httpbingo picks a random status per request, duplicates act as weights
    // e.g. status/200,200,200,200,200,200,200,500,429,503
    def remotePath: String = responseCodes.mkString("status/", ",", "")

    def validated: Either[String, FaultConfig] =
      if (failureRate < 0 || failureRate > 100 || failureRate % 10 != 0)
        Left(s"failureRate must be 0-100 in steps of 10, got: $failureRate")
      else if (failureCodes.isEmpty)
        Left("failureCodes must not be empty")
      else if (!failureCodes.forall(FaultConfig.allowedFailureCodes.contains))
        Left(s"failureCodes must be a subset of: ${FaultConfig.allowedFailureCodes.mkString(", ")}")
      else
        Right(copy(failureCodes = failureCodes.distinct))
  }

  object FaultConfig {
    val allowedFailureCodes: List[Int] = List(500, 502, 503, 504, 429)
  }

  object Mode extends Enumeration {
    type Mode = Value
    val local, remote = Value
  }
}

object Retry {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)

  def retry[T](times: Int)(f: => Future[T])(implicit ec: ExecutionContext): Future[T] = {
    val promise = Promise[T]()
    retryPromise[T](times, promise, None, f)
    promise.future
  }

  private def retryPromise[T](times: Int, promise: Promise[T], failure: Option[Throwable],
                                    f: => Future[T])(implicit ec: ExecutionContext): Unit = {
    (times, failure) match {
      case (0, Some(e)) => promise.tryFailure(e)
      case (0, None) => promise.tryFailure(new RuntimeException("Failure, but lost track of exception"))
      case (_, _) =>
        f.onComplete {
          case Success(httpResponse: HttpResponse) if httpResponse.status.intValue() >= 500 =>
            val id = httpResponse.header("X-Correlation-ID").fold("N/A")(_.value())
            logger.info(s"[$id] ReverseProxy: got 5xx server error. Retries left: ${times - 1}")
            val exception = new RuntimeException(s"Received: ${httpResponse.status.intValue()} from target server")
            retryPromise[T](times - 1, promise, Some(exception), f)
          case Success(t) => promise.trySuccess(t)
          case Failure(e) => retryPromise[T](times - 1, promise, Some(e), f)
        }
    }
  }
}
