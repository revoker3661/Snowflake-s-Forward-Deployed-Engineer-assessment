import org.apache.spark.sql.SparkSession
import scala.util.Random

/**
 * A Spark job that other workloads from the same client run fine against
 * our Spark Connect endpoint, but this particular job keeps failing.
 *
 * It works perfectly in local mode and even passes against some Connect
 * servers — but not all of them.  Why might that be, and how would you fix it?
 */
object SemiBadSparkConnectExample {

  // Plain Scala predicate used in a Row-lambda filter below.
  def isInteresting(value: String): Boolean =
    value != null && value.startsWith("important") && value.length > 12

  def main(args: Array[String]): Unit = {

    // To reproduce against Connect, swap .master for .remote:
    //   .remote("sc://localhost:15002")
    val spark = SparkSession.builder()
      .appName("SemiBadConnectExample")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    val records = Seq(
      "important_data_here",
      "unimportant_record",
      "important_but_short",
      "hello",
      "important_value_xyz_long",
      "another_important_thing",
    ).toDF("value")

    val filtered = records.filter(row => isInteresting(row.getString(0)))

    // Random sampling via a captured mutable Random instance.
    val rng = new Random(seed = 42)
    val sampled = records.filter(_ => rng.nextDouble() < 0.5)

    filtered.show(truncate = false)
    sampled.show(truncate = false)

    spark.stop()
  }
}
