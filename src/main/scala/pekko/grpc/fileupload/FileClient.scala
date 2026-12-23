package pekko.grpc.fileupload

import com.google.protobuf.ByteString
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.{ActorSystem, Scheduler}
import org.apache.pekko.grpc.GrpcClientSettings
import org.apache.pekko.pattern.retry
import org.apache.pekko.stream.scaladsl.{FileIO, Source}
import org.slf4j.{Logger, LoggerFactory}
import pekko.grpc.fileupload.gen.*

import java.nio.file.Paths
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/**
  * gRPC client to run against [[FileServer]]
  */
object FileClient {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)
  implicit val system: ActorSystem = ActorSystem("FileClient")
  implicit val executionContext: ExecutionContext = system.dispatcher

  val clientSettings: GrpcClientSettings = GrpcClientSettings
    .connectToServiceAt("127.0.0.1", 8081)
    .withTls(false)

  val client: FileService = FileServiceClient(clientSettings)

  def main(args: Array[String]): Unit = {
    runUpload(1)
  }

  // Send a stream of chunked file parts and wait for ACK after last message
  def runUpload(id: Int): Unit = {
    val sourceFileName = "63MB"
    val sourceFileType = "pdf"
    val sourceFilePath = Paths.get(s"src/main/resources/content/$sourceFileName.$sourceFileType")
    val metadataSource = Source.single(FileUploadRequest().withMetadata(MetaData(sourceFileName, sourceFileType)))

    // FileIO opens the file on each materialization, so a retry uploads the whole file again
    val fileSource: Source[FileUploadRequest, NotUsed] = FileIO
      .fromPath(sourceFilePath, chunkSize = 10 * 1024)
      .map(each => FileUploadRequest().withFile(File(ByteString.copyFrom(each.toByteBuffer))))
      .prepend(metadataSource) // This is the implementation of the suggested protocol
      .mapMaterializedValue(_ => NotUsed)

    withRetry(() => client.upload(fileSource), id)
  }

  // Use pekko retry to handle server failure cases, eg when server is not reachable
  private def withRetry(fun: () => Future[FileUploadResponse], id: Int): Unit = {
    implicit val scheduler: Scheduler = system.scheduler
    val maxAttempts = 10
    val delay = 1

    val retried = retry[FileUploadResponse](
      attempt = fun,
      attempts = maxAttempts,
      delay = delay.second)

    retried.onComplete {
      case Success(response) =>
        logger.info(s"Client: $id received streamingReply: $response")
      case Failure(e) =>
        logger.warn(s"Server not reachable on initial request after: $maxAttempts attempts within ${maxAttempts * delay} seconds. Give up. Ex: $e")
    }
  }
}
