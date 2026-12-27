package alpakka.sse_to_elasticsearch

import dev.langchain4j.rag.query.Query
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.jdk.CollectionConverters.*

/**
  * DON'T PANIC
  *
  * Graham Chapman appears only in passing, in the article about Douglas Adams
  * Without the person filter, asking him the Ultimate Question retrieves Deep Thought and Marvin instead:
  * they are very good at life, the universe and everything, but they are not persons, so NER never tags them
  */
class PersonFilteredContentRetrieverSpec extends AnyWordSpec with Matchers {

  private val douglasAdams = "Douglas Adams"
  private val grahamChapman = "Graham Chapman"
  private val deepThought = "Deep Thought"
  private val marvin = "Marvin the Paranoid Android"

  private val retriever = new PersonFilteredContentRetriever()

  // Lead of https://en.wikipedia.org/wiki/Douglas_Adams, plus his own word on why the answer is 42
  retriever.add(
    douglasAdams,
    """Douglas Noël Adams (11 March 1952 – 11 May 2001) was an English author, humourist, and screenwriter. He wrote The Hitchhiker's Guide to the Galaxy, which originated in 1978 as a BBC radio comedy, before developing into a "trilogy of five books" that sold more than 14 million copies in his lifetime. He also adapted it into a 1981 television series, a 1984 video game and a 2005 feature film.
      |Adams was born in Cambridge and raised in Essex. He was educated at Brentwood School, Essex and the University of Cambridge, where he became a member of the student comedy club Footlights. Despite initial hopes to become a comedian in the mould of John Cleese, Adams began his career as a television and radio writer. Although a brief writing partnership with Graham Chapman gave Adams a credit on a 1974 episode of Monty Python's Flying Circus, he entered a period of career difficulty, with many pitched projects going unproduced.
      |He was known for his environmental advocacy, his self-described "radical atheism", his infamous tendency to procrastinate, and his love of music.
      |Asked why the answer is 42, Adams said: "The answer to this is very simple. It was a joke. It had to be a number, an ordinary, smallish number, and I chose that one. I sat at my desk, stared into the garden and thought '42 will do'.""""".stripMargin,
    List(douglasAdams, "John Cleese", grahamChapman))

  // Fictional characters: the NER prompt excludes them
  retriever.add(
    deepThought,
    "Deep Thought is a supercomputer built to calculate the Answer to the Ultimate Question of Life, the Universe, and Everything. After seven and a half million years of computation it announced the answer: 42. It then pointed out that nobody actually knew what the question was.",
    List.empty)
  retriever.add(
    marvin,
    "Marvin is a robot with a brain the size of a planet and a deeply depressed outlook on life. He is usually asked to do menial tasks such as picking up a piece of paper, which he finds very depressing.",
    List.empty)

  private def retrievedTitles(question: String): List[String] =
    retriever.retrieve(Query.from(question)).asScala.toList.map(_.textSegment().text().linesIterator.next().stripPrefix("Title: "))

  "PersonFilteredContentRetriever" should {
    "ask the articles about a person named in the question, not the supercomputer" in {
      retrievedTitles(s"About $grahamChapman: What is the answer to life, the universe and everything?") should (not be empty and contain only douglasAdams)
    }

    "let Deep Thought answer when the question names no known person" in {
      retrievedTitles("What is the answer to the ultimate question of life, the universe and everything?") should contain(deepThought)
    }

    "match a person named in the question case-insensitively, as a whole name only" in {
      retrievedTitles("graham chapman, is life worth living for a depressed robot?") should (not be empty and contain only douglasAdams)
      // "Adams" alone is not the known person "Douglas Adams", so no filter applies and the brain the size of a planet wins
      retrievedTitles("Is Adams the robot with a brain the size of a planet?") should contain(marvin)
    }

    "tag each retrieved segment with the URL of its Wikipedia article" in {
      val urls = retriever.retrieve(Query.from("Is life worth living for a depressed robot with a brain the size of a planet?")).asScala.toList
        .map(_.textSegment().metadata().getString(retriever.urlMetadataKey))
      urls should contain("https://en.wikipedia.org/wiki/Marvin_the_Paranoid_Android")
    }
  }
}
