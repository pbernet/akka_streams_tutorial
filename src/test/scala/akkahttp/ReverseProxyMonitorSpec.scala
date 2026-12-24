package akkahttp

import akkahttp.ReverseProxy.Mode
import com.microsoft.playwright.*
import com.microsoft.playwright.assertions.LocatorAssertions
import com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat
import com.microsoft.playwright.impl.driver.Driver
import com.microsoft.playwright.options.AriaRole
import io.circe.parser.parse
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import java.util.regex.Pattern
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.jdk.FutureConverters.*
import scala.util.Try

/**
  * Browser tests for the [[ReverseProxyMonitor]] dashboard.
  *
  * Starts the local target servers, [[ReverseProxy]] and the dashboard in this JVM, without the built-in clients,
  * or reuses a ReverseProxy that already runs (e.g. started from IntelliJ).
  * Uses the installed Google Chrome (no browser download). Only when it is missing, Playwright's Chromium is downloaded.
  *
  * Run: sbt "testOnly akkahttp.ReverseProxyMonitorSpec"
  * Watch it: sbt -Dheaded=true "testOnly akkahttp.ReverseProxyMonitorSpec"
  */
class ReverseProxyMonitorSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll with BeforeAndAfterEach {

  private val dashboardUrl = "http://127.0.0.1:9000"
  private val proxyUrl = "http://127.0.0.1:8080"
  private val healthy = """{"failureRate":0,"failureCodes":[500,503]}"""

  private val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
  private implicit val ec: ExecutionContext = ExecutionContext.global

  private var startedHere = false
  private var playwright: Playwright = scala.compiletime.uninitialized
  private var browser: Browser = scala.compiletime.uninitialized
  private var page: Page = scala.compiletime.uninitialized

  /**
    * Launches the installed Google Chrome, or else installs and launches Playwright's Chromium.
    * Then starts [[ReverseProxy]] unless one already runs.
    */
  override def beforeAll(): Unit = {
    def launch = new BrowserType.LaunchOptions().setHeadless(!sys.props.get("headed").contains("true"))

    playwright = Playwright.create(new Playwright.CreateOptions()
      .setEnv(Map("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD" -> "1").asJava))
    browser = Try(playwright.chromium().launch(launch.setChannel("chrome"))).getOrElse {
      val install = Driver.ensureDriverInstalled(Map.empty[String, String].asJava, false).createProcessBuilder()
      install.environment().remove("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD")
      install.command().addAll(java.util.List.of("install", "chromium"))
      assert(install.inheritIO().start().waitFor() == 0, "playwright install chromium failed")
      playwright.chromium().launch(launch)
    }

    if (!isUp) {
      System.setProperty("monitor.openBrowser", "false")
      ReverseProxy.localTargetServers(maxConnections = 100)
      ReverseProxy.reverseProxy()
      ReverseProxyMonitor.initializeWebUI(ReverseProxy.system, Mode.local, ReverseProxy.services(Mode.local))
      startedHere = true
      val deadline = 30.seconds.fromNow
      while (!isUp && deadline.hasTimeLeft()) Thread.sleep(200)
      assert(isUp, s"ReverseProxy dashboard did not start on $dashboardUrl")
    }
  }

  override def afterAll(): Unit = {
    Try(browser.close())
    Try(playwright.close())
    if (startedHere) {
      // Runs coordinated shutdown, which also closes the dashboard WebSockets
      Await.ready(ReverseProxy.system.terminate(), 10.seconds)
    }
  }

  // ReverseProxy keeps its fault config and circuit breakers across tests and runs, so every test starts healthy
  override def beforeEach(): Unit = {
    postFaults(healthy)
    awaitBreakersClosed()
    page = browser.newContext(new Browser.NewContextOptions().setBaseURL(dashboardUrl)).newPage()
  }

  override def afterEach(): Unit = {
    Try(page.context().close())
    postFaults(healthy)
  }

  test("shows the live status of the local setup") {
    page.navigate("/")

    assertThat(page.getByRole(AriaRole.HEADING, new Page.GetByRoleOptions().setName("ReverseProxy Monitor"))).isVisible()
    assertThat(page.locator("#conn-label")).hasText("Live")
    assertThat(page.locator("#mode-badge")).hasText("Mode: local · 3 target servers")
    val target = Pattern.compile("127\\.0\\.0\\.1:908[1-3]")
    assertThat(page.locator("#cb-grid .cb-target")).hasText(Array(target, target, target))
    assertThat(page.getByLabel("Failure rate")).hasValue("0")
    assertThat(page.locator("#response-codes")).hasText("200 ×10")
  }

  test("100% failure rate opens a circuit breaker and clients get 5xx") {
    page.navigate("/")
    assertThat(page.locator("#conn-label")).hasText("Live")

    // Only 503 as failure code, then turn the targets fully faulty
    page.getByRole(AriaRole.CHECKBOX, new Page.GetByRoleOptions().setName("500")).uncheck()
    page.getByLabel("Failure rate").fill("100")

    assertThat(page.locator("#failure-rate-value")).hasText("100% · Down")
    assertThat(page.locator("#response-codes")).hasText("503 ×10")
    assertThat(page.locator("#client-failure")).hasText("≈ 100% fail")
    assertThat(page.locator("#fault-error")).isHidden()

    // Own traffic, so the test does not depend on the built-in clients.
    // Each request fails all 3 attempts (or hits the open breaker); maxFailures is 5 per target.
    val run = s"pw-${System.currentTimeMillis()}"
    val traffic = Future.sequence((0 until 30).map(i => sendRequest(s"$run-$i")))

    // Checked while the traffic runs: an opened breaker turns HALF-OPENED after its 5 s resetTimeout
    assertThat(openedBreaker).isVisible(new LocatorAssertions.IsVisibleOptions().setTimeout(20000))
    assertThat(trafficRow(run).locator("[data-status=\"5xx\"]").first()).isVisible()

    all(Await.result(traffic, 60.seconds)) should be >= 500
  }

  test("circuit breakers close again when the failure rate is back to 0") {
    page.navigate("/")
    assertThat(page.locator("#conn-label")).hasText("Live")

    // Open at least one breaker, as in the test above
    page.getByLabel("Failure rate").fill("100")
    assertThat(page.locator("#response-codes")).hasText("500, 503, 500, 503, 500, 503, 500, 503, 500, 503")
    val run = s"pw-${System.currentTimeMillis()}"
    val failing = Future.sequence((0 until 30).map(i => sendRequest(s"$run-fail-$i")))
    assertThat(openedBreaker).isVisible(new LocatorAssertions.IsVisibleOptions().setTimeout(20000))
    // No failing request may still be in flight when the recovery starts
    Await.result(failing, 60.seconds)

    page.getByLabel("Failure rate").fill("0")
    assertThat(page.locator("#failure-rate-value")).hasText("0% · Healthy")
    assertThat(page.locator("#response-codes")).hasText("200 ×10")

    // Without traffic, an opened breaker turns HALF-OPENED after its 5 s resetTimeout and waits for a trial call
    assertThat(page.locator(".cb-status[data-state=\"HALF-OPENED\"]").first())
      .isVisible(new LocatorAssertions.IsVisibleOptions().setTimeout(15000))

    // One request at a time, so each half-opened breaker gets its trial call (round robin reaches all 3 targets
    // within 6 requests), also one that opened later and is still OPENED now
    val stop = new AtomicBoolean(false)
    val recovering = Future {
      Iterator.from(0).takeWhile(i => !stop.get && i < 60).map { i =>
        val status = Await.result(sendRequest(s"$run-ok-$i"), 30.seconds)
        Thread.sleep(300)
        status
      }.toList
    }

    try {
      assertThat(page.locator("#cb-grid .cb-status"))
        .hasText(Array("CLOSED", "CLOSED", "CLOSED"), new LocatorAssertions.HasTextOptions().setTimeout(30000))
      assertThat(trafficRow(s"$run-ok").locator("[data-status=\"2xx\"]").first()).isVisible()
    } finally stop.set(true)

    Await.result(recovering, 60.seconds) should contain(200)
  }

  private def openedBreaker: Locator = page.locator(".cb-status[data-state=\"OPENED\"]").first()

  private def trafficRow(correlationIdPrefix: String): Locator =
    page.locator("#traffic-tbody tr").filter(new Locator.FilterOptions().setHasText(correlationIdPrefix))

  private def sendRequest(correlationId: String): Future[Int] = {
    val request = HttpRequest.newBuilder(URI.create(s"$proxyUrl/playwright"))
      .header("X-Correlation-ID", correlationId)
      .timeout(Duration.ofSeconds(30))
      .build()
    http.sendAsync(request, HttpResponse.BodyHandlers.discarding()).asScala.map(_.statusCode())
  }

  /**
    * An opened breaker turns HALF-OPENED after its 5 s resetTimeout and closes only on a successful trial call,
    * so healthy requests are sent (round robin reaches all targets) until all breakers are CLOSED.
    */
  private def awaitBreakersClosed(): Unit = {
    def states: List[String] = {
      val stats = http.send(HttpRequest.newBuilder(URI.create(s"$dashboardUrl/api/stats")).build(),
        HttpResponse.BodyHandlers.ofString()).body()
      parse(stats).toOption.flatMap(_.hcursor.downField("circuitBreakers").values).toList.flatten
        .flatMap(_.hcursor.get[String]("state").toOption)
    }

    val deadline = 30.seconds.fromNow
    while (states.exists(_ != "CLOSED") && deadline.hasTimeLeft()) {
      Try(Await.result(sendRequest("pw-reset"), 30.seconds))
      Thread.sleep(300)
    }
    states.distinct shouldBe List("CLOSED")
  }

  private def isUp: Boolean =
    Try(http.send(HttpRequest.newBuilder(URI.create(s"$dashboardUrl/api/stats")).timeout(Duration.ofSeconds(2)).build(),
      HttpResponse.BodyHandlers.discarding()).statusCode() == 200).getOrElse(false)

  private def postFaults(json: String): Unit = {
    val request = HttpRequest.newBuilder(URI.create(s"$dashboardUrl/api/faults"))
      .header("Content-Type", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(json))
      .build()
    http.send(request, HttpResponse.BodyHandlers.ofString()).statusCode() shouldBe 200
  }
}
