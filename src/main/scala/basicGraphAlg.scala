import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * BFS over a graph represented as an edge list DataFrame.
 *
 * Columns expected:
 *   edges: (src: Long, dst: Long)
 *
 * Returns a DataFrame of (node: Long, distance: Int) for all nodes
 * reachable from `source` within `maxHops` hops.
 */
object BreadthFirstSearch {

  def bfs(
    spark: SparkSession,
    edges: DataFrame,
    source: Long,
    maxHops: Int
  ): DataFrame = {
    import spark.implicits._

    // Seed: the source node is at distance 0
    var visited  = Seq((source, 0)).toDF("node", "distance")
    var frontier = visited

    for (hop <- 1 to maxHops) {
      // Expand frontier one hop along the edge list
      val neighbors = frontier
        .join(edges, frontier("node") === edges("src"), "inner")
        .select(edges("dst").as("node"), lit(hop).as("distance"))

      // Keep only nodes we haven't seen yet
      val newFrontier = neighbors
        .join(visited, Seq("node"), "left_anti")
        .distinct()

      frontier = newFrontier
      visited = visited.union(frontier)
    }

    visited
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("BFS-TakeHome")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    // A small directed graph for smoke-testing
    val edges = Seq(
      (1L, 2L), (1L, 3L),
      (2L, 4L), (3L, 4L),
      (4L, 5L), (4L, 6L),
      (5L, 7L), (6L, 7L),
      (7L, 8L),
    ).toDF("src", "dst")

    val result = bfs(spark, edges, source = 1L, maxHops = 10)
    result.orderBy("distance", "node").show(truncate = false)

    spark.stop()
  }
}
