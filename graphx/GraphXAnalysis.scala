// =====================================================================================
// SahlPay - Partie 6 : analyse du graphe des transferts avec GraphX (API Scala / RDD)
//
// Entree  (ecrite par notebooks/partie6_graphframes.ipynb, section 4) :
//   lake/silver/graph/vertices  : vid (Long), id, type, ...
//   lake/silver/graph/edges     : src_vid, dst_vid, src, dst, relationship, nb_tx, montant_total_mad
// Sortie :
//   lake/gold/graphx/degrees     degres de chaque compte dans le graphe des transferts
//   lake/gold/graphx/components  composante connexe de chaque compte
//   lake/gold/graphx/pagerank    PageRank de chaque compte
//   lake/gold/graphx/timings     temps de chaque etape (comparaison avec GraphFrames)
//
// Lancement : bash graphx/run_graphx.sh   (spark-shell -i, voir le README)
// Versions  : Spark 3.5.3, Scala 2.12, GraphX fourni avec Spark (org.apache.spark.graphx)
// =====================================================================================
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

object GraphXAnalysis {

  def chrono[T](label: String, timings: scala.collection.mutable.ArrayBuffer[(String, Double)])(f: => T): T = {
    val t0 = System.nanoTime
    val r = f
    val s = (System.nanoTime - t0) / 1e9
    timings += ((label, s))
    println(f"[temps] $label%-45s : $s%.3f s")
    r
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val lake = sys.env.getOrElse("SAHLPAY_LAKE", "s3a://lake")
    val graphDir = s"$lake/silver/graph"
    val out = s"$lake/gold/graphx"
    val timings = scala.collection.mutable.ArrayBuffer[(String, Double)]()

    // ---------------------------------------------------------------- 1. sommets et aretes en RDD
    // VertexId = Long unique, attribue au moment de l'export (colonne vid)
    val vertices: RDD[(VertexId, (String, String))] = spark.read.parquet(s"$graphDir/vertices")
      .select("vid", "id", "type").rdd
      .map(r => (r.getLong(0), (r.getString(1), r.getString(2))))

    // attribut d'arete : (relation, nombre de transactions, montant total)
    val edges: RDD[Edge[(String, Long, Double)]] = spark.read.parquet(s"$graphDir/edges")
      .select("src_vid", "dst_vid", "relationship", "nb_tx", "montant_total_mad").rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), (r.getString(2), r.getLong(3), r.getDouble(4))))

    val graph = chrono("GraphX - construction du graphe complet", timings) {
      val g = Graph(vertices, edges).cache()
      g.numVertices; g.numEdges
      g
    }
    println(s"Graphe complet : ${graph.numVertices} sommets, ${graph.numEdges} aretes")
    graph.edges.map(_.attr._1).countByValue().toSeq.sortBy(_._1)
      .foreach { case (rel, n) => println(f"   $rel%-14s $n%7d aretes") }

    // ---------------------------------------------------------------- 2. sous-graphe des transferts
    val transfers = chrono("GraphX - sous-graphe des transferts", timings) {
      val t = graph.subgraph(epred = t => t.attr._1 == "TRANSFERS_TO",
                             vpred = (_, attr) => attr._2 == "wallet").cache()
      t.numVertices; t.numEdges
      t
    }
    println(s"Graphe des transferts : ${transfers.numVertices} comptes, ${transfers.numEdges} aretes TRANSFERS_TO")

    // ---------------------------------------------------------------- 3. degres
    val degDF = chrono("GraphX - degrees, inDegrees, outDegrees", timings) {
      val df = transfers.vertices
        .leftOuterJoin(transfers.degrees)
        .leftOuterJoin(transfers.inDegrees)
        .leftOuterJoin(transfers.outDegrees)
        .map { case (vid, ((((id, _), d), i), o)) => (vid, id, d.getOrElse(0), i.getOrElse(0), o.getOrElse(0)) }
        .toDF("vid", "id", "degree", "inDegree", "outDegree")
        .cache()
      df.count()
      df
    }
    println("Top 10 des comptes par nombre d'expediteurs distincts (inDegree) :")
    degDF.orderBy($"inDegree".desc, $"id").show(10, false)

    // ---------------------------------------------------------------- 4. composantes connexes
    val ccDF = chrono("GraphX - connectedComponents", timings) {
      val cc = transfers.connectedComponents().vertices
      val df = cc.join(transfers.vertices).map { case (vid, (comp, (id, _))) => (vid, id, comp) }
        .toDF("vid", "id", "component").cache()
      df.count()
      df
    }
    val sizes = ccDF.groupBy("component").count().withColumnRenamed("count", "taille").cache()
    println(s"Composantes connexes : ${sizes.count()} (dont ${sizes.filter($"taille" === 1).count()} comptes isoles, " +
            s"sans aucun transfert)")
    println("Les 5 plus grandes composantes :")
    sizes.orderBy($"taille".desc).show(5, false)

    // ---------------------------------------------------------------- 5. PageRank
    val prDF = chrono("GraphX - pageRank (tol = 0.0001)", timings) {
      val pr = transfers.pageRank(0.0001).vertices
      val df = pr.join(transfers.vertices).map { case (vid, (rank, (id, _))) => (vid, id, rank) }
        .toDF("vid", "id", "pagerank").cache()
      df.count()
      df
    }
    println("Top 10 PageRank (centralite dans le graphe des transferts) :")
    prDF.orderBy($"pagerank".desc).show(10, false)

    // ---------------------------------------------------------------- 6. exports Parquet
    degDF.write.mode("overwrite").parquet(s"$out/degrees")
    ccDF.join(sizes, "component").write.mode("overwrite").parquet(s"$out/components")
    prDF.write.mode("overwrite").parquet(s"$out/pagerank")
    timings.toSeq.toDF("etape", "secondes").write.mode("overwrite").parquet(s"$out/timings")
    println(s"Resultats ecrits dans $out (degrees, components, pagerank, timings)")
  }
}

GraphXAnalysis.main(Array())
System.exit(0)
