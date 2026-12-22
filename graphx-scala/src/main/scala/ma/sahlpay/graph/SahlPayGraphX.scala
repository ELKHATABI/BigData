package ma.sahlpay.graph

import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, functions => F}

/**
 * Partie 6 — Analyse du graphe des transferts P2P SahlPay.ma avec Apache Spark GraphX (Scala / RDD).
 *
 * Calcule :
 *   - degrees, inDegrees, outDegrees
 *   - connectedComponents (tailles des composantes connexes)
 *   - pageRank (convergence tol = 0.0001)
 *
 * Exporte les résultats en Parquet vers s3a://lake/gold/graph_analysis_graphx/
 * pour comparaison directe avec GraphFrames.
 */
object SahlPayGraphX {
  def main(args: Array[String]): Unit = {
    val lakeRoot = sys.env.getOrElse("LAKE_ROOT", "s3a://lake").stripSuffix("/")
    val inputPath = if (args.length >= 1) args(0) else s"$lakeRoot/gold/graph_input"
    val outputPath = if (args.length >= 2) args(1) else s"$lakeRoot/gold/graph_analysis_graphx"

    val spark = SparkSession.builder()
      .appName("SahlPay-Part6-GraphX-Scala")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    println("=" * 70)
    println(s"PARTIE 6.4 — ANALYSE GRAPHX (SCALA / RDD) : $inputPath")
    println("=" * 70)

    val t0 = System.nanoTime()

    // 1. Chargement des sommets, arêtes et mapping numérique Long (partagé avec GraphFrames)
    val idMapDf = spark.read.parquet(s"$inputPath/vertex_id_map")
      .filter(F.col("type") === "wallet")
      .cache()

    val edgesDf = spark.read.parquet(s"$inputPath/edges")
      .filter(F.col("rel") === "TRANSFERS_TO")

    val verticesRDD: RDD[(VertexId, String)] = idMapDf
      .select($"vertex_id_long", $"id")
      .rdd
      .map(r => (r.getLong(0), r.getString(1)))

    val edgesRDD: RDD[Edge[Double]] = edgesDf
      .join(idMapDf.select($"id".as("src"), $"vertex_id_long".as("src_long")), Seq("src"), "inner")
      .join(idMapDf.select($"id".as("dst"), $"vertex_id_long".as("dst_long")), Seq("dst"), "inner")
      .select($"src_long", $"dst_long", $"total_amount")
      .rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), r.getDouble(2)))

    val graph: Graph[String, Double] = Graph(verticesRDD, edgesRDD).cache()

    println(s"Graphe des transferts construit : ${graph.numVertices} sommets, ${graph.numEdges} arêtes")

    // 2. Degrés
    val tDegStart = System.nanoTime()
    val totalDegRDD = graph.degrees
    val inDegRDD = graph.inDegrees
    val outDegRDD = graph.outDegrees
    val degRows = graph.vertices
      .leftOuterJoin(totalDegRDD)
      .leftOuterJoin(inDegRDD)
      .leftOuterJoin(outDegRDD)
      .map { case (vid, (((walletId, totOpt), inOpt), outOpt)) =>
        (vid, walletId, totOpt.getOrElse(0), inOpt.getOrElse(0), outOpt.getOrElse(0))
      }
      .cache()
    val degCount = degRows.count()
    val tDegSec = (System.nanoTime() - tDegStart) / 1e9
    println(f"Degrés calculés pour $degCount sommets en $tDegSec%.3f s")

    // 3. Connected Components
    val tCcStart = System.nanoTime()
    val cc = graph.connectedComponents().vertices
    val ccSizes = cc.map { case (_, compId) => (compId, 1L) }.reduceByKey(_ + _).sortBy(-_._2)
    val topCC = ccSizes.take(10)
    val tCcSec = (System.nanoTime() - tCcStart) / 1e9
    println(f"\n--- Top 10 composantes connexes (calculé en $tCcSec%.3f s) ---")
    topCC.foreach { case (cid, size) => println(f"  Composante $cid : $size sommets") }

    // 4. PageRank
    val tPrStart = System.nanoTime()
    val pr = graph.pageRank(0.0001).vertices
    val topPR = pr.join(graph.vertices)
      .map { case (_, (rank, walletId)) => (walletId, rank) }
      .sortBy(-_._2)
      .take(10)
    val tPrSec = (System.nanoTime() - tPrStart) / 1e9
    println(f"\n--- Top 10 PageRank (calculé en $tPrSec%.3f s) ---")
    topPR.foreach { case (wid, rank) => println(f"  $wid%-12s : PageRank = $rank%.5f") }

    // 5. Assemblage & export Parquet
    val metricsDf = degRows
      .map { case (vid, wid, tot, inD, outD) => (vid, (wid, tot, inD, outD)) }
      .leftOuterJoin(cc)
      .leftOuterJoin(pr)
      .map { case (vid, (((wid, tot, inD, outD), ccOpt), prOpt)) =>
        (vid, wid, tot, inD, outD, ccOpt.getOrElse(-1L), prOpt.getOrElse(0.0))
      }
      .toDF("vertex_id_long", "id", "total_degree", "in_degree", "out_degree", "component_id", "pagerank")

    metricsDf.orderBy(F.desc("pagerank")).show(10, truncate = false)
    metricsDf.write.mode("overwrite").parquet(outputPath)

    val totalSec = (System.nanoTime() - t0) / 1e9
    println(f"\nExport GraphX Parquet réussi vers : $outputPath (temps total : $totalSec%.3f s)")
    println("=" * 70)

    spark.stop()
  }
}
