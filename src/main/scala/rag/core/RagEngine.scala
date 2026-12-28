package rag.core

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import dev.langchain4j.data.document.Document
import dev.langchain4j.data.document.splitter.DocumentSplitters
import dev.langchain4j.invocation.InvocationParameters
import dev.langchain4j.memory.ChatMemory
import dev.langchain4j.memory.chat.{ChatMemoryProvider, MessageWindowChatMemory}
import dev.langchain4j.model.cohere.CohereScoringModel
import dev.langchain4j.model.embedding.onnx.bgesmallenv15q.BgeSmallEnV15QuantizedEmbeddingModel
import dev.langchain4j.model.openai.OpenAiChatModel
import dev.langchain4j.model.openai.OpenAiChatModelName.GPT_4_O_MINI
import dev.langchain4j.rag.DefaultRetrievalAugmentor
import dev.langchain4j.rag.content.ContentMetadata
import dev.langchain4j.rag.content.aggregator.{DefaultContentAggregator, ReRankingContentAggregator}
import dev.langchain4j.rag.content.retriever.EmbeddingStoreContentRetriever
import dev.langchain4j.rag.query.Query
import dev.langchain4j.rag.query.router.DefaultQueryRouter
import dev.langchain4j.service.{AiServices, MemoryId, UserMessage}
import dev.langchain4j.store.embedding.pgvector.PgVectorEmbeddingStore
import dev.langchain4j.store.embedding.pgvector.PgVectorEmbeddingStore.SearchMode
import io.circe.Encoder
import io.circe.generic.semiauto.deriveEncoder
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.slf4j.{Logger, LoggerFactory}

import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.locks.ReentrantLock
import scala.compiletime.uninitialized
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContextExecutor, Future}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try, Using}

case class DocumentInfo(name: String, chunks: Int)

sealed trait DocumentIngestionResult

case class IndexedDocument(document: DocumentInfo) extends DocumentIngestionResult

case class SkippedDocument(fileName: String, reason: String) extends DocumentIngestionResult

case class FailedDocument(fileName: String, cause: Throwable) extends DocumentIngestionResult

case class IngestionResult(
                            indexed: List[DocumentInfo],
                            skipped: List[SkippedDocument],
                            failures: List[FailedDocument]
                          ) {
  def documentsIndexed: Int = indexed.size

  def totalChunks: Int = indexed.map(_.chunks).sum
}

case class RagStatus(
                      status: String,
                      message: String,
                      documentsIndexed: Int,
                      totalChunks: Int,
                      ingesting: Boolean,
                      documentsProcessed: Int,
                      documentsTotal: Int,
                      rerankerEnabled: Boolean,
                      rerankerMinScore: Double,
                      rerankerModelName: String
                    )

object RagStatus {
  implicit val encoder: Encoder[RagStatus] = deriveEncoder[RagStatus]
}

trait ChatAssistant {
  def chat(@MemoryId sessionId: Object, @UserMessage(Array("{{query}}")) query: String, params: InvocationParameters): String
}

/**
  * Configuration for Cohere reranking behavior
  *
  * @param enabled   Whether Cohere reranking is enabled
  * @param minScore  Minimum relevance score (0-1) for reranked results
  * @param modelName Cohere rerank model to use
  */
case class RerankerConfig(
                           enabled: Boolean = false,
                           minScore: Double = 0.01,
                           modelName: String = "rerank-english-v3.0"
                         )


/**
  * RAG Engine for document indexing and question answering.
  *
  * RagEngine manages document indexing, embedding storage,
  * semantic search with optional reranking, and LLM-powered question answering.
  * It uses PostgreSQL with pgvector for embedding storage
  * Supported document formats: PDF (DOCX, DOC, TXT)
  *
  * Retrieval Pipeline:
  * 1. Query embedding generated using BGE-small-en-v1.5 (384-dim)
  * 2. Hybrid search in pgvector: vector similarity and Postgres full-text search, fused by rank (RRF)
  * 3. Optional Cohere reranking: re-scores results by semantic relevance
  * 4. Top-ranked chunks passed to LLM with system prompt for RAG-grounded responses
  * 5. Source attribution captured from pre-reranked retrieval results
  *
  * Prerequisites:
  * - PostgreSQL with pgvector extension running (see docker-compose-rag.yml)
  * - Content files are in DOCUMENTS_PATH (default: src/main/resources/content)
  * - Env vars: OPENAI_API_KEY, COHERE_API_KEY
  */
class RagEngine(
                 documentsPath: String = sys.env.getOrElse("DOCUMENTS_PATH", "src/main/resources/content"),
                 dbHost: String = "localhost",
                 dbPort: Int = 5432,
                 dbName: String = "ragdb",
                 dbUser: String = "postgres",
                 dbPassword: String = "postgres",
                 openAiApiKey: String = sys.env.getOrElse("OPENAI_API_KEY", ""),
                 dropTableFirst: Boolean = true,
                 initialRerankerConfig: RerankerConfig = RerankerConfig()
               )(implicit system: ActorSystem) {
  private val logger: Logger = LoggerFactory.getLogger(this.getClass)

  if (openAiApiKey.isEmpty) {
    throw new IllegalStateException("OPENAI_API_KEY environment variable not set!")
  }

  @volatile private var rerankerConfig: RerankerConfig = initialRerankerConfig

  private val embeddingStore = PgVectorEmbeddingStore.builder()
    .host(dbHost)
    .port(dbPort)
    .database(dbName)
    .user(dbUser)
    .password(dbPassword)
    .table("embeddings")
    .dimension(384)
    .createTable(true)
    .dropTableFirst(dropTableFirst)
    .searchMode(SearchMode.HYBRID)
    .textSearchConfig("english")
    .build()

  private val embeddingModel = new BgeSmallEnV15QuantizedEmbeddingModel()

  private val contentRetriever = EmbeddingStoreContentRetriever.builder()
    .embeddingStore(embeddingStore)
    .embeddingModel(embeddingModel)
    .maxResults(10)
    .minScore(0.0)
    .build()

  @volatile private var indexedDocuments: List[DocumentInfo] = List.empty
  @volatile private var ingesting: Boolean = false
  @volatile private var documentsProcessed: Int = 0
  @volatile private var documentsTotal: Int = 0
  @volatile private var assistant: ChatAssistant = uninitialized
  private val sessionMemories: Cache[Object, ChatMemory] = Scaffeine()
    .expireAfterAccess(30.minutes)
    .build[Object, ChatMemory]()
  private val sessionLocks: Cache[String, ReentrantLock] = Scaffeine()
    .expireAfterAccess(30.minutes)
    .build[String, ReentrantLock]()

  private val supportedExtensions = Set(".pdf", ".docx", ".doc", ".txt")

  /**
    * Builds the chat assistant and starts indexing DOCUMENTS_PATH in the background.
    * Returns immediately; queries see only documents indexed so far.
    */
  def initialize(): Unit = {
    implicit val ec: ExecutionContextExecutor = system.dispatcher
    logger.info("Initializing RAG Engine...")
    logger.info(s"Connecting to PostgreSQL at $dbHost:$dbPort/$dbName")
    logger.info(s"Documents path: $documentsPath")

    if (rerankerConfig.enabled) {
      logger.info(s"Cohere reranking enabled with model: ${rerankerConfig.modelName}, minScore: ${rerankerConfig.minScore}")
    } else {
      logger.info("Cohere reranking disabled")
    }

    assistant = createAssistant()
    logger.info("RAG Engine initialized - assistant ready, starting async document ingestion...")

    def handleIngestionFailure(ex: Throwable): Unit = {
      ingesting = false
      logger.error(s"Async ingestion stream failed: ${ex.getMessage}", ex)
    }

    Try(startAsyncIngestion()) match {
      case Success(ingestion) => ingestion.failed.foreach(handleIngestionFailure)
      case Failure(ex) => handleIngestionFailure(ex)
    }
  }

  /**
    * Answer a question with the OpenAI model, grounded in retrieved chunks and the session's chat history.
    *
    * Retrieves the top 10 chunks by hybrid search, reranks them with Cohere when enabled,
    * and sends the survivors to the LLM.
    *
    * @param query     The question to ask
    * @param sessionId Chat memory key; up to 10 recent messages of this session are sent along.
    *                  Chats of different sessions run concurrently, chats of one session one at a time.
    * @return RichChatResponse with the answer and all chunks retrieved before reranking in sources
    * @throws IllegalStateException if initialize() has not been called
    */
  def chatWithMetadata(query: String, sessionId: String): RichChatResponse = {
    if (assistant == null) {
      throw new IllegalStateException("RagEngine not initialized. Call initialize() first.")
    }

    logger.info(s"Processing query with metadata capture: $query")

    val sessionLock = sessionLocks.get(sessionId, _ => new ReentrantLock())
    sessionLock.lock()
    try {
      val params = new InvocationParameters()
      val answer = assistant.chat(sessionId, query, params)

      val sourceChunks = LoggingContentAggregator.sourceChunks(params)
      val rerankingStats = LoggingContentAggregator.rerankingStats(params)
      logger.info(s"Retrieved: ${sourceChunks.length} chunks from aggregator (${sourceChunks.count(_.reranked)} marked as reranked)")

      val response = RichChatResponse(
        answer = answer,
        sources = sourceChunks,
        totalChunksRetrieved = sourceChunks.length,
        rerankingStats = rerankingStats
      )

      logger.info(s"Built RichChatResponse: ${response.rerankingSummary}")
      response

    } catch {
      case ex: Exception =>
        logger.error(s"Error during chatWithMetadata: ${ex.getMessage}", ex)
        throw ex
    } finally {
      sessionLock.unlock()
    }
  }

  /**
    * Build a RAG prompt for the caller's own LLM, without calling OpenAI.
    *
    * Retrieves the same top 10 chunks as chatWithMetadata, but applies no Cohere reranking
    * and uses no chat memory.
    *
    * @param query The question to prepare
    * @return RichChatResponse with the prompt in preparedQuery, the chunks in sources
    *         (score = hybrid RRF score, reranked = false), and an empty answer
    * @throws IllegalStateException if initialize() has not been called
    */
  def prepareQuery(query: String): RichChatResponse = {
    if (assistant == null) {
      throw new IllegalStateException("RagEngine not initialized. Call initialize() first.")
    }

    logger.info(s"Preparing query without LLM call: $query")

    try {
      val contents = contentRetriever.retrieve(Query.from(query)).asScala.toList
      logger.info(s"Retrieved: ${contents.length} matching segments for prepareQuery")

      val sourceChunks = contents.zipWithIndex.map { case (content, idx) =>
        val segment = content.textSegment()
        val metadata = segment.metadata()
        val pageNumbers = Option(metadata.getString("pageNumbers"))
          .filter(_.nonEmpty)
          .map(_.split(",").flatMap(s => Try(s.trim.toInt).toOption).toList)
          .getOrElse(Nil)

        SourceChunk(
          fileName = Option(metadata.getString("fileName")).getOrElse("unknown.pdf"),
          pageCount = Try(Option(metadata.getString("pageCount")).getOrElse("0").toInt).getOrElse(0),
          chunkIndex = idx,
          chunkText = segment.text(),
          score = Option(content.metadata().get(ContentMetadata.SCORE)).map(_.asInstanceOf[Number].doubleValue()).getOrElse(0.0),
          title = Option(metadata.getString("title")),
          author = Option(metadata.getString("author")),
          creationDate = Option(metadata.getString("creationDate")),
          subject = Option(metadata.getString("subject")),
          pageNumbers = pageNumbers
        )
      }

      val contextText = sourceChunks.zipWithIndex.map { case (chunk, idx) =>
        val sourceInfo = if (chunk.fileName.nonEmpty) s" (from: ${chunk.fileName})" else ""
        s"[${idx + 1}]$sourceInfo:\n${chunk.chunkText}"
      }.mkString("\n\n")

      val preparedPrompt =
        s"""${RagEngine.SystemPrompt}
           |
           |Context from documents:
           |$contextText
           |
           |User question: $query""".stripMargin

      logger.info(s"Prepared query with: ${sourceChunks.length} context chunks")

      RichChatResponse(
        answer = "",
        sources = sourceChunks,
        totalChunksRetrieved = sourceChunks.length,
        rerankingStats = None,
        preparedQuery = Some(preparedPrompt)
      )
    } catch {
      case ex: Exception =>
        logger.error(s"Error during prepareQuery: ${ex.getMessage}", ex)
        throw ex
    }
  }

  /**
    * Get current RAG system status as structured data.
    *
    * @return RagStatus containing operational state, document count, and total chunks
    */
  def getStatus: RagStatus = {
    val statusStr = if (ingesting) "ingesting"
    else if (indexedDocuments.nonEmpty) "ready"
    else "no_documents"
    val msg = if (ingesting)
      s"Ingesting documents: $documentsProcessed/$documentsTotal"
    else if (indexedDocuments.nonEmpty)
      s"${indexedDocuments.size} documents indexed"
    else
      "No documents indexed"
    RagStatus(
      status = statusStr,
      message = msg,
      documentsIndexed = indexedDocuments.size,
      totalChunks = indexedDocuments.map(_.chunks).sum,
      ingesting = ingesting,
      documentsProcessed = documentsProcessed,
      documentsTotal = documentsTotal,
      rerankerEnabled = rerankerConfig.enabled,
      rerankerMinScore = rerankerConfig.minScore,
      rerankerModelName = rerankerConfig.modelName
    )
  }

  def getIndexedDocuments: List[DocumentInfo] = indexedDocuments

  def getRerankerConfig: RerankerConfig = rerankerConfig

  def setMinScore(newMinScore: Double): Unit = {
    if (newMinScore < 0.0 || newMinScore > 1.0) {
      throw new IllegalArgumentException(s"minScore must be between 0.0 and 1.0, got: $newMinScore")
    }
    rerankerConfig = rerankerConfig.copy(minScore = newMinScore)
    logger.info(s"Updated minScore to: ${f"$newMinScore%.2f"}")
    assistant = createAssistant()
  }

  /**
    * Enable or disable Cohere semantic reranking.
    *
    * When disabled, results are ranked by hybrid search alone. When enabled,
    * Cohere model re-scores retrieved chunks for improved semantic relevance.
    * Takes effect immediately by recreating the assistant.
    *
    * @param enabled Whether to enable reranking
    */
  def setRerankerEnabled(enabled: Boolean): Unit = {
    rerankerConfig = rerankerConfig.copy(enabled = enabled)
    logger.info(s"Reranking enabled: $enabled")
    assistant = createAssistant()
  }

  def clearChatMemory(sessionId: String): Unit = {
    logger.info(s"Clearing chat memory for session: $sessionId")
    sessionMemories.invalidate(sessionId)
    logger.info(s"Chat memory cleared for session: $sessionId")
  }

  private def processDocument(path: Path): DocumentIngestionResult = {
    val fileName = path.getFileName.toString
    Try {
      if (DoclingChunkingService.isAvailable) {
        processWithDocling(path, fileName)
      } else {
        logger.warn(s"Docling server unavailable, falling back to Tika for: $fileName")
        processWithParser(path, fileName)
      }
    } match {
      case Success(document) if document.chunks > 0 =>
        IndexedDocument(document)
      case Success(_) =>
        SkippedDocument(fileName, "No chunks were produced")
      case Failure(ex) =>
        FailedDocument(fileName, ex)
    }
  }

  private def processWithDocling(path: Path, fileName: String): DocumentInfo = {
    DoclingChunkingService.chunkToTextSegments(path) match {
      case Success(segments) if segments.nonEmpty =>
        logger.info(s"Docling chunked: $fileName into: ${segments.size} chunks (skipping local DocumentSplitter)")
        segments.zipWithIndex.foreach { case (segment, idx) =>
          val preview = segment.text().take(200).replaceAll("\\s+", " ")
          logger.debug(s"Docling chunk [$idx]: $preview${if (segment.text().length > 200) "..." else ""}")
        }

        val embeddings = embeddingModel.embedAll(segments.asJava).content()
        embeddingStore.addAll(embeddings, segments.asJava)

        logger.info(s"Indexed file: $fileName with: ${segments.size} chunks")
        DocumentInfo(fileName, segments.size)

      case Success(_) =>
        logger.warn(s"Docling returned no chunks for: $fileName, falling back to parser")
        processWithParser(path, fileName)

      case Failure(ex) =>
        logger.warn(s"Docling chunking failed for $fileName: ${ex.getMessage}, falling back to parser")
        processWithParser(path, fileName)
    }
  }

  private def processWithParser(path: Path, fileName: String): DocumentInfo = {
    ParserFactory.getParserFor(path) match {
      case Some(parser) =>
        parser.parse(path) match {
          case Success((text, metadata)) =>
            if (text.nonEmpty) {
              val document = Document.from(text)
              document.metadata().put("fileName", metadata.fileName)
              metadata.pageCount.foreach(p => document.metadata().put("pageCount", p.toString))
              metadata.title.foreach(t => document.metadata().put("title", t))
              metadata.author.foreach(a => document.metadata().put("author", a))
              metadata.subject.foreach(s => document.metadata().put("subject", s))
              metadata.creationDate.foreach(d => document.metadata().put("creationDate", d))
              metadata.producerApp.foreach(p => document.metadata().put("producer", p))

              val splitter = DocumentSplitters.recursive(300, 50)
              val segments = splitter.split(document).asScala.toList

              logger.info(s"Split file: $fileName into: ${segments.size} chunks with embedded metadata")

              val embeddings = embeddingModel.embedAll(segments.asJava).content()
              embeddingStore.addAll(embeddings, segments.asJava)

              logger.info(s"Indexed file: $fileName with: ${segments.size} chunks")
              DocumentInfo(fileName, segments.size)
            } else {
              logger.warn(s"No text extracted from file: $fileName")
              DocumentInfo(fileName, 0)
            }
          case Failure(ex) =>
            throw ex
        }
      case None =>
        logger.warn(s"No parser available for file: $fileName")
        DocumentInfo(fileName, 0)
    }
  }

  private def startAsyncIngestion(): Future[IngestionResult] = {
    implicit val ec = system.dispatcher
    val documentsDir = Paths.get(documentsPath)

    if (!Files.exists(documentsDir)) {
      logger.warn(s"Documents directory does not exist: $documentsPath")
      Files.createDirectories(documentsDir)
      logger.info(s"Created documents directory: $documentsPath")
      return Future.successful(IngestionResult(Nil, Nil, Nil))
    }

    val documentFiles = Using.resource(Files.list(documentsDir)) { paths =>
      paths
        .iterator()
        .asScala
        .filter { path =>
          val fileName = path.toString.toLowerCase
          supportedExtensions.exists(fileName.endsWith)
        }
        .toList
    }

    if (documentFiles.isEmpty) {
      logger.warn(s"No supported document files found in: $documentsPath")
      logger.info(s"Supported formats: ${supportedExtensions.mkString(", ")}")
      return Future.successful(IngestionResult(Nil, Nil, Nil))
    }

    documentsTotal = documentFiles.size
    ingesting = true
    documentsProcessed = 0
    logger.info(s"Found: ${documentFiles.size} documents")


    Source(documentFiles)
      .mapAsync(1)(path => Future(processDocument(path)))
      .map { result =>
        documentsProcessed += 1
        result match {
          case IndexedDocument(document) =>
            indexedDocuments = indexedDocuments :+ document
            logger.info(s"Ingestion progress: $documentsProcessed/$documentsTotal - ${document.name} (${document.chunks} chunks)")
          case SkippedDocument(fileName, reason) =>
            logger.warn(s"Ingestion progress: $documentsProcessed/$documentsTotal - $fileName skipped ($reason)")
          case FailedDocument(fileName, cause) =>
            logger.error(s"Ingestion progress: $documentsProcessed/$documentsTotal - $fileName failed", cause)
        }
        result
      }
      .runWith(Sink.fold(IngestionResult(Nil, Nil, Nil)) {
        case (result, IndexedDocument(document)) => result.copy(indexed = document :: result.indexed)
        case (result, skipped: SkippedDocument) => result.copy(skipped = skipped :: result.skipped)
        case (result, failed: FailedDocument) => result.copy(failures = failed :: result.failures)
      })
      .map { result =>
        ingesting = false
        logger.info(
          s"Async ingestion complete: ${result.documentsIndexed} indexed, " +
            s"${result.skipped.size} skipped, ${result.failures.size} failed, ${result.totalChunks} chunks total"
        )
        result
      }
  }

  private def createAssistant(): ChatAssistant = {
    val queryRouter = new DefaultQueryRouter(contentRetriever)

    val retrievalAugmentorBuilder = DefaultRetrievalAugmentor.builder()
      .queryRouter(queryRouter)

    if (rerankerConfig.enabled) {
      val cohereApiKey = sys.env.getOrElse("COHERE_API_KEY", "")

      if (cohereApiKey.isEmpty) {
        logger.warn("COHERE_API_KEY not set but reranking is enabled. Reranking will be disabled.")
        rerankerConfig = rerankerConfig.copy(enabled = false)
        retrievalAugmentorBuilder.contentAggregator(LoggingContentAggregator(new DefaultContentAggregator()))
      } else {
        logger.info(s"Enabling Cohere reranking with model: ${rerankerConfig.modelName}, minScore: ${rerankerConfig.minScore}")

        val scoringModel = CohereScoringModel.builder()
          .apiKey(cohereApiKey)
          .modelName(rerankerConfig.modelName)
          .logRequests(true)
          .logResponses(true)
          .build()

        val reRankingAggregator = ReRankingContentAggregator.builder()
          .scoringModel(scoringModel)
          .minScore(rerankerConfig.minScore)
          .build()

        retrievalAugmentorBuilder.contentAggregator(LoggingContentAggregator(reRankingAggregator, reranking = true))
      }
    } else {
      retrievalAugmentorBuilder.contentAggregator(LoggingContentAggregator(new DefaultContentAggregator()))
    }

    val retrievalAugmentor = retrievalAugmentorBuilder.build()

    val model = OpenAiChatModel.builder()
      .apiKey(openAiApiKey)
      .modelName(GPT_4_O_MINI)
      .temperature(0.2)
      .timeout(java.time.Duration.ofSeconds(30))
      .logRequests(true)
      .build()

    val memoryProvider: ChatMemoryProvider = (memoryId: Object) => {
      sessionMemories.get(memoryId, _ =>
        new DedupingChatMemory(MessageWindowChatMemory.withMaxMessages(10))
      )
    }

    AiServices.builder(classOf[ChatAssistant])
      .chatModel(model)
      .systemMessageProvider(_ => RagEngine.SystemPrompt)
      .retrievalAugmentor(retrievalAugmentor)
      .chatMemoryProvider(memoryProvider)
      .build()
  }
}

object RagEngine {
  private val SystemPrompt: String =
    """You are a knowledgeable assistant with access to a pdf document database.
      |Answer questions using ONLY the provided context found in the pdf documents.
      |If the answer cannot be found in the context, clearly state: "I don't find matching information about this in the provided docs."
      |However, when the retrieved context clearly relates to the question's topic or contains matching terms or names,
      |ALWAYS summarize what you found. Example response for this case: "I don't find matching information about this in the provided docs, however based on the retrieved content..."
      |
      |Guidelines:
      |- Be concise and direct
      |- For biographical or factual questions, prioritize accurate information from the sources
      |- If context is unclear or contradictory, note this explicitly
      |- Do not make assumptions beyond what the context provides""".stripMargin

  /**
    * Create RagEngine with custom configuration.
    * All parameters are optional and use constructor defaults if not specified.
    *
    * Examples:
    * - RagEngine(dropTableFirst = false)
    * - RagEngine(documentsPath = "/custom/path")
    * - RagEngine(dbHost = "prod-db.example.com", dropTableFirst = false)
    */
  def apply(
             documentsPath: String = sys.env.getOrElse("DOCUMENTS_PATH", "src/main/resources/content"),
             dbHost: String = "localhost",
             dbPort: Int = 5432,
             dbName: String = "ragdb",
             dbUser: String = "postgres",
             dbPassword: String = "postgres",
             dropTableFirst: Boolean = true,
             rerankerConfig: RerankerConfig = RerankerConfig()
           )(implicit system: ActorSystem): RagEngine = new RagEngine(
    documentsPath = documentsPath,
    dbHost = dbHost,
    dbPort = dbPort,
    dbName = dbName,
    dbUser = dbUser,
    dbPassword = dbPassword,
    dropTableFirst = dropTableFirst,
    initialRerankerConfig = rerankerConfig
  )
}
