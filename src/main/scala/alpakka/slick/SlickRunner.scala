package alpakka.slick

import com.typesafe.config.{ConfigFactory, ConfigValueFactory}
import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.connectors.slick.scaladsl.*
import org.apache.pekko.stream.scaladsl.*
import org.slf4j.{Logger, LoggerFactory}
import slick.jdbc.{GetResult, ResultSetConcurrency, ResultSetType}

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, Future}

/**
  * DB access via Slick, for simplicity using the 'public' schema
  * Run with integration tests: [[alpakka.slick.SlickIT]] and [[alpakka.slick.SlickEmbeddedIT]]
  *
  * Doc:
  * https://pekko.apache.org/docs/pekko-connectors/current/slick.html
  * https://scala-slick.org/docs
  * https://blog.rockthejvm.com/slick
  */
//noinspection SqlNoDataSourceInspection
class SlickRunner(url: String) {
  private val logger: Logger = LoggerFactory.getLogger(this.getClass)
  implicit val system: ActorSystem = ActorSystem()

  import system.dispatcher

  val counter = new AtomicInteger()

  implicit val session: SlickSession = SlickSession.forConfig("slick-postgres",
    ConfigFactory.load().withValue("slick-postgres.db.url", ConfigValueFactory.fromAnyRef(url)))

  import session.profile.api.*

  case class User(id: Int, name: String)

  class Users(tag: Tag) extends Table[User](tag, Some("public"), "users") {
    def id = column[Int]("id")

    def name = column[String]("name", O.Length(50))

    def * = (id, name).mapTo[User]
  }

  private val users = TableQuery[Users]

  private def runSync[T](action: DBIO[T]): T = Await.result(session.db.run(action), 60.seconds)

  def createTableOnSession(): Unit = runSync(users.schema.create)

  def dropTableOnSession(): Unit = runSync(users.schema.drop)

  def populateSync(noOfUsers: Int): Unit = {
    logger.info(s"About to populate DB with: $noOfUsers users...")
    runSync(users ++= (1 to noOfUsers).map(i => User(i, s"Name$i")))
    logger.info("Done populating DB")
  }

  // Plain SQL example: map each row by hand via GetResult
  def readUsersSync(): Seq[User] = {
    given GetResult[User] = GetResult(using r => User(r.nextInt(), r.nextString()))
    val selectAllUsers = sql"SELECT id, name FROM public.users".as[User]
    val result = Await.result(Slick.source(selectAllUsers).runWith(Sink.seq), 10.seconds)
    logger.info(s"Successfully read: ${result.size} users")
    result
  }

  // Stream with a DB cursor: Postgres only honours fetchSize inside a transaction
  def processUsersPaged(): Future[Done] = {
    val pagedQuery = users.result
      .withStatementParameters(rsType = ResultSetType.ForwardOnly, rsConcurrency = ResultSetConcurrency.ReadOnly, fetchSize = 10)
      .transactionally

    val result = Slick.source(pagedQuery)
      .grouped(1000)
      .runForeach { group =>
        // Simulate some processing on each group
        logger.info(s"Group PK sum: ${group.map(_.id).sum}")
        counter.addAndGet(group.size)
      }

    result.onComplete(_ => logger.info(s"Done reading paged, yielding: ${counter.get()} elements"))
    result
  }

  def getTotal: Int = runSync(users.length.result)

  def terminate(): Unit = {
    system.terminate()
    session.close()
  }
}

object SlickRunner {
  def apply(url: String) = new SlickRunner(url)
}
