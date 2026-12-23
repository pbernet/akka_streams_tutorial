package pekko.grpc.fileupload

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.{ActorSystem, Scheduler}
import org.apache.pekko.grpc.GrpcClientSettings
import pekko.grpc.fileupload.gen.*
import org.apache.pekko.stream.scaladsl.{Source, StreamConverters}
import org.slf4j.{Logger, LoggerFactory}

import java.io.FileInputStream
import scala.collection.parallel.CollectionConverters.*
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.DurationInt
import scala.util.{Failure, Success}


/**
  * gRPC client to run against [[FileServer]]
  *
  */
object FileClient {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)
  implicit val system: ActorSystem = ActorSystem("FileClient")
  implicit val executionContext: ExecutionContext = system.dispatcher

  val clientSettings = GrpcClientSettings
    .connectToServiceAt("127.0.0.1", 8081)
    .withTls(false)

  val client: FileService = FileServiceClient(clientSettings)

  def main(args: Array[String]): Unit = {
    (1 to 1).par.foreach(each => runUpload(each))
  }

  // Send a stream of chunked file parts and wait for ACK after last message
  def runUpload(id: Int) = {
    val sourceFileName = "63MB"
    val sourceFileType = "pdf"
    val metadataSource = Source.single(new FileUploadRequest().withMetadata(MetaData(sourceFileName, sourceFileType)))
    val sourceFilePath = s"src/main/resources/content/$sourceFileName.$sourceFileType"
    val fileInputStream = new FileInputStream(sourceFilePath)

    val fileSource: Source[FileUploadRequest, NotUsed] = StreamConverters
      .fromInputStream(() => fileInputStream, chunkSize = 10 * 1024)
      .map(each => new FileUploadRequest().withFile(pekko.grpc.fileupload.gen.File(com.google.protobuf.ByteString.copyFrom(each.toByteBuffer))))
      .prepend(metadataSource) // This is the implementation of the suggested protocol
      .mapMaterializedValue(_ => NotUsed)

    withRetry(() => client.upload(fileSource), id)
  }


  // Use pekko retry to handle server failure cases, eg when server is not reachable
  private def withRetry(fun: () => Future[FileUploadResponse], id: Int) = {
    implicit val scheduler: Scheduler = system.scheduler
    val maxAttempts = 10
    val delay = 1

    val retried = org.apache.pekko.pattern.retry[FileUploadResponse](
      attempt = fun,
      attempts = maxAttempts,
      delay = delay.second)

    retried.onComplete {
      case Success(response) =>
        logger.info(s"Client: $id received streamingReply: $response")
      case Failure(e) =>
        logger.info(s"Server not reachable on initial request after: $maxAttempts attempts within ${maxAttempts * delay} seconds. Give up. Ex: $e")
    }
  }
}

