package alpakka.sqs

import org.apache.commons.validator.routines.UrlValidator
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.connectors.awsspi.PekkoHttpClient
import org.apache.pekko.stream.connectors.sqs.*
import org.apache.pekko.stream.connectors.sqs.scaladsl.{SqsAckSink, SqsPublishSink, SqsSource}
import org.apache.pekko.stream.scaladsl.{Flow, Sink, Source}
import org.slf4j.{Logger, LoggerFactory}
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsAsyncClient
import software.amazon.awssdk.services.sqs.model.{CreateQueueRequest, DeleteQueueRequest, DeleteQueueResponse, Message}

import java.net.URI
import scala.collection.immutable
import scala.concurrent.duration.{DurationInt, SECONDS}
import scala.concurrent.{Await, ExecutionContextExecutor}

/**
  * Echo flow via a SQS standard queue:
  *  - produce n String msgs
  *  - consume n String msgs
  *
  * Run this class against your AWS account using hardcoded accessKey/secretKey
  * or
  * Run via [[alpakka.sqs.SqsEchoIT]] against ministack docker container
  *
  * Remarks:
  * - For convenience we use the async `awsSqsClient` to create/delete the queue
  * - Be warned that running against AWS (and thus setting up resources) can cost you money
  *
  * Doc:
  * https://pekko.apache.org/docs/pekko-connectors/current/sqs.html
  * https://ministack.org
  */
class SqsEcho(urlWithMappedPort: URI = new URI(""), accessKey: String = "", secretKey: String = "", region: String = "") {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)
  implicit val system: ActorSystem = ActorSystem("SqsEcho")
  implicit val executionContext: ExecutionContextExecutor = system.dispatcher

  val queueName = "mysqs-queue"
  private var queueUrl = ""

  implicit val awsSqsClient: SqsAsyncClient =
    if (new UrlValidator(UrlValidator.ALLOW_LOCAL_URLS).isValid(urlWithMappedPort.toString)) {
      logger.info("Running against ministack on local container...")
      val credentialsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey))

      SqsAsyncClient
        .builder()
        .endpointOverride(urlWithMappedPort)
        .credentialsProvider(credentialsProvider)
        .region(Region.of(region))
        .httpClient(PekkoHttpClient.builder().withActorSystem(system).build())
        .build()
    }
    else {
      logger.info("Running against AWS...")
      // Add your credentials
      val credentialsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create("***", "***"))
      SqsAsyncClient
        .builder()
        .credentialsProvider(credentialsProvider)
        .region(Region.EU_WEST_1)
        .httpClient(PekkoHttpClient.builder().withActorSystem(system).build())
        .build()
    }
  system.registerOnTermination(awsSqsClient.close())

  def run(): Int = {
    queueUrl = createStandardQueue()
    logger.info(s"Created queue with URL: $queueUrl")

    val done = for {
      _ <- producerClient()
      consumed <- consumerClient()
    } yield consumed

    val result = Await.result(done, 10.seconds)
    logger.info(s"Successfully consumed: ${result.size} msgs")
    result.size
  }

  private def producerClient() = {
    logger.info(s"About to start producing msgs to URL: {}", queueUrl)

    val messages = for (i <- 0 until 10) yield s"Message - $i"

    val done = Source(messages)
      .runWith(SqsPublishSink.grouped(queueUrl, SqsPublishGroupedSettings.Defaults.withMaxBatchSize(2)))
    done
  }

  private def consumerClient() = {
    logger.info(s"About to start consuming msgs from URL: {}", queueUrl)
    // Grace time to process msgs on server
    Thread.sleep(1000)

    val settings = SqsSourceSettings()
      // Long polling to avoid (expensive) empty reads, MAX is 20s
      // https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-short-and-long-polling.html
      .withWaitTime(2.seconds)
      .withMaxBufferSize(100)
      .withMaxBatchSize(2)
      .withAttributes(immutable.Seq(SenderId, SentTimestamp))
      // Let the stream complete when there are no more messages on the queue
      // In realistic scenarios, you should add a KillSwitch to the stream
      .withCloseOnEmptyReceive(true)
      // Invisible for other concurrent consumers
      // https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html
      .withVisibilityTimeout(10.seconds)

    val ackFlow = Flow[Message]
      .map(MessageAction.Delete(_))
      .to(SqsAckSink(queueUrl)) // Handle ack/deletion (via internal ReceiptHandle)

    val messages =
      SqsSource(queueUrl, settings)
        .alsoTo(ackFlow)
        .wireTap(msg => logger.info(s"Received msg: $msg"))
        .runWith(Sink.seq)
    messages
  }

  // When the queue already exists, return it's queueUrl
  private def createStandardQueue(): String = {
    val response = awsSqsClient
      .createQueue(
        CreateQueueRequest.builder()
          .queueName(queueName)
          .build())
      .get(10, SECONDS)
    response.queueUrl()
  }

  private def deleteQueue(): DeleteQueueResponse = {
    val response = awsSqsClient
      .deleteQueue(DeleteQueueRequest.builder()
        .queueUrl(queueUrl)
        .build())
      .get(10, SECONDS)
    logger.info("Successfully deleted SQS queue with URL: {}", queueUrl)
    response
  }
}

object SqsEcho {
  def main(args: Array[String]): Unit = {
    val echo = new SqsEcho()
    echo.run()
    // Avoid dangling resources on AWS, comment out for testing
    echo.deleteQueue()
  }
}
