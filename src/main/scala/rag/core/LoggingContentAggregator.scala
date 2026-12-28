package rag.core

import dev.langchain4j.invocation.InvocationParameters
import dev.langchain4j.rag.content.aggregator.ContentAggregator
import dev.langchain4j.rag.content.{Content, ContentMetadata}
import dev.langchain4j.rag.query.Query
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters.*
import scala.util.Try

/**
  * Captures reranking statistics (input count, output count) for reporting.
  *
  * @param inputCount  Number of chunks before reranking
  * @param outputCount Number of chunks after reranking (those above minScore)
  */
case class RerankingStats(inputCount: Int, outputCount: Int) {
  def chunksFiltered: Int = inputCount - outputCount
  def retentionRate: Double = if (inputCount > 0) outputCount.toDouble / inputCount else 0.0
}

/**
  * A [[ContentAggregator]] wrapper that logs reranking statistics and captures
  * the pre/post-rerank Content objects of each call for source attribution.
  *
  * The capture is stored in the call's [[InvocationParameters]], not in this object,
  * so concurrent chats never see each other's sources. Callers pass a fresh
  * InvocationParameters per AI Service call and read it back with
  * [[LoggingContentAggregator.sourceChunks]] and [[LoggingContentAggregator.rerankingStats]].
  *
  * @param delegate  The underlying ContentAggregator to wrap
  * @param reranking Whether the delegate performs actual reranking (e.g. Cohere).
  *                  When false (= passthrough mode), chunks are not marked as reranked.
  */
class LoggingContentAggregator(delegate: ContentAggregator, reranking: Boolean) extends ContentAggregator {
  private val logger = LoggerFactory.getLogger(classOf[LoggingContentAggregator])

  override def aggregate(queryToContents: java.util.Map[Query, java.util.Collection[java.util.List[Content]]]): java.util.List[Content] = {
    val inputs = queryToContents.values().asScala
      .flatMap(_.asScala)
      .flatMap(_.asScala)
      .toList

    val result = delegate.aggregate(queryToContents)
    val outputs = result.asScala.toList

    queryToContents.keySet().asScala.headOption
      .flatMap(query => Option(query.metadata()))
      .flatMap(metadata => Option(metadata.invocationParameters()))
      .foreach(_.put(LoggingContentAggregator.CaptureKey, LoggingContentAggregator.Capture(inputs, outputs, reranking)))

    val stats = RerankingStats(inputs.size, outputs.size)
    if (reranking) {
      logger.info(s"Reranking: ${inputs.size} chunks → ${outputs.size} chunks retained (${stats.chunksFiltered} filtered, ${f"${stats.retentionRate * 100}%.0f"}% retention)")
    } else {
      logger.info(s"Content aggregation: ${outputs.size} chunks captured for source attribution")
    }

    result
  }
}

object LoggingContentAggregator {
  private val CaptureKey = "rag.core.LoggingContentAggregator.capture"

  private case class Capture(inputs: List[Content], outputs: List[Content], reranking: Boolean)

  def apply(delegate: ContentAggregator, reranking: Boolean = false): LoggingContentAggregator =
    new LoggingContentAggregator(delegate, reranking)

  /** Reranking statistics of the call that used `params`; None when reranking was off or nothing was retrieved. */
  def rerankingStats(params: InvocationParameters): Option[RerankingStats] =
    capture(params).filter(_.reranking).map(c => RerankingStats(c.inputs.size, c.outputs.size))

  /**
    * SourceChunks of the call that used `params`, derived from the pre-rerank Content objects,
    * each marked reranked=true (with its Cohere score) if it survived reranking.
    */
  def sourceChunks(params: InvocationParameters): List[SourceChunk] = capture(params) match {
    case None => Nil
    case Some(capture) =>
      val rerankedScores = capture.outputs.map { content =>
        content.textSegment().text() -> Option(content.metadata().get(ContentMetadata.RERANKED_SCORE)).map(_.asInstanceOf[Number].doubleValue())
      }.toMap

      capture.inputs.zipWithIndex.map { case (content, idx) =>
        val segment = content.textSegment()
        val metadata = segment.metadata()
        val text = segment.text()

        val fileName = Option(metadata.getString("fileName")).getOrElse("unknown.pdf")
        val pageCount = Try(Option(metadata.getString("pageCount")).getOrElse("0").toInt).getOrElse(0)
        val title = Option(metadata.getString("title"))
        val author = Option(metadata.getString("author"))
        val subject = Option(metadata.getString("subject"))
        val creationDate = Option(metadata.getString("creationDate"))
        val pageNumbers = Option(metadata.getString("pageNumbers"))
          .filter(_.nonEmpty)
          .map(_.split(",").flatMap(s => Try(s.trim.toInt).toOption).toList)
          .getOrElse(Nil)

        SourceChunk(
          fileName = fileName,
          pageCount = pageCount,
          chunkIndex = idx,
          chunkText = text,
          score = Option(content.metadata().get(ContentMetadata.SCORE)).map(_.asInstanceOf[Number].doubleValue()).getOrElse(0.0),
          title = title,
          author = author,
          creationDate = creationDate,
          subject = subject,
          pageNumbers = pageNumbers,
          reranked = capture.reranking && rerankedScores.contains(text),
          rerankedScore = if (capture.reranking) rerankedScores.get(text).flatten else None
        )
      }
  }

  private def capture(params: InvocationParameters): Option[Capture] =
    Option(params.get[Capture](CaptureKey))
}
