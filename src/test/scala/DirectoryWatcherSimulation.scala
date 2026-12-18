import alpakka.file.uploader.DirectoryWatcher
import io.gatling.commons.stats.{KO, OK}
import io.gatling.core.Predef.*
import io.gatling.core.action.Action
import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.session.Session
import io.gatling.core.structure.{ScenarioBuilder, ScenarioContext}

import java.nio.file.{Files, Paths}
import java.util.UUID
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

/**
  * Show the use of Gatling [[ActionBuilder]] to create a custom action
  * In our case to generate files to be picked up by the [[DirectoryWatcher]]
  *
  * Run from terminal:
  * sbt 'Gatling/testOnly DirectoryWatcherSimulation -- --no-reports'
  */
class DirectoryWatcherSimulation extends Simulation {
  private val rootDir = "/tmp/directory-watcher-simulation"
  private val uploadDir = Files.createDirectories(Paths.get(rootDir, "upload"))
  private val processedDir = Files.createDirectories(Paths.get(rootDir, "processed"))

  private val watcher = DirectoryWatcher(uploadDir, processedDir)

  // Custom action that runs the body and logs its timing to the stats engine, so that SLOs and reports see it
  class TimedActionBuilder(requestName: String)(body: => Unit) extends ActionBuilder {
    override def build(ctx: ScenarioContext, next: Action): Action = new Action {
      override def name: String = requestName

      override def execute(session: Session): Unit = {
        val clock = ctx.coreComponents.clock
        val start = clock.nowMillis
        val result = Try(body)
        val end = clock.nowMillis

        val (status, message, nextSession) = result match {
          case Success(_) => (OK, None, session)
          case Failure(e) => (KO, Some(e.getMessage), session.markAsFailed)
        }
        ctx.coreComponents.statsEngine.logResponse(session.scenario, session.groups, requestName, start, end, status, None, message)
        next ! nextSession
      }
    }
  }

  private val scn: ScenarioBuilder = scenario("DirectoryWatcher")
    .exec(new TimedActionBuilder("Generate file")({
      val filePath = uploadDir.resolve(s"generated_file_${UUID.randomUUID()}.txt")
      Files.write(filePath, "This is a generated file.".getBytes)
      println(s"Generated file: $filePath")
    }))
    .exec(new TimedActionBuilder("Count processed files")({
      println(s"Total files processed: ${watcher.countFilesProcessed()}")
    }))

  setUp(
    scn.inject(
      nothingFor(2.seconds),
      atOnceUsers(2),
      rampUsers(10) during 10.seconds
    )
  ).slos(
    slo.requests.responseTime.max.lt(5000.0),
    slo.requests.successRatio.is(100.0)
  ).maxDuration(30.seconds) // For now stop like this
}
