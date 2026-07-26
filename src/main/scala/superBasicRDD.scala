import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

/**
 * Log-line processing pipeline built on RDDs.
 *
 * Task: convert this to use Datasets instead of RDDs.
 *   What restriction does this add?  What information would make you
 *   comfortable that the conversion is safe?
 */
case class LogEntry(
  timestamp: Long,
  level:     String,
  message:   String
)

object LogAnalysis {

  /** Parse "timestamp\tlevel\tmessage" lines into LogEntry. */
  def parse(rdd: RDD[String]): RDD[LogEntry] =
    rdd.flatMap { line =>
      val parts = line.split("\t", 3)
      if (parts.length == 3) {
        try Some(LogEntry(parts(0).trim.toLong, parts(1).trim, parts(2).trim))
        catch { case _: NumberFormatException => None }
      } else None
    }

  /** Keep only entries at or above a given severity. */
  def filterBySeverity(entries: RDD[LogEntry], minLevel: String): RDD[LogEntry] = {
    val levels = Map("DEBUG" -> 0, "INFO" -> 1, "WARN" -> 2, "ERROR" -> 3)
    val threshold = levels.getOrElse(minLevel.toUpperCase, 0)
    entries.filter(e => levels.getOrElse(e.level.toUpperCase, 0) >= threshold)
  }

  /** Count entries per level. */
  def countByLevel(entries: RDD[LogEntry]): Map[String, Long] =
    entries.map(e => (e.level, 1L)).reduceByKey(_ + _).collectAsMap().toMap

  /** Return the N most recent entries. */
  def mostRecent(entries: RDD[LogEntry], n: Int): Array[LogEntry] =
    entries.sortBy(_.timestamp, ascending = false).take(n)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("LogAnalysis")
      .master("local[*]")
      .getOrCreate()

    val sc = spark.sparkContext

    val rawLines = sc.parallelize(Seq(
      "1000\tINFO\tApplication started",
      "1001\tDEBUG\tLoading config from /etc/app.conf",
      "1002\tWARN\tDeprecated API call in module X",
      "1003\tERROR\tNullPointerException in PaymentService.process",
      "1004\tINFO\tProcessed 1500 records",
      "1005\tERROR\tConnection timeout to downstream service",
      "1006\tINFO\tShutdown complete",
    ))

    val entries = parse(rawLines)
    val errors  = filterBySeverity(entries, "ERROR")

    println(s"Total entries:  ${entries.count()}")
    println(s"Errors only:    ${errors.count()}")
    println(s"Counts by level: ${countByLevel(entries)}")
    println(s"Most recent 3:  ${mostRecent(entries, 3).mkString(", ")}")

    spark.stop()
  }
}
