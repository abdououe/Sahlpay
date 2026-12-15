import org.apache.spark.graphx.{Edge, Graph}
import org.apache.spark.sql.functions._
import spark.implicits._

val graphVerticesPath = "s3a://lake/silver/graph/vertices"
val graphEdgesPath = "s3a://lake/silver/graph/edges"
val graphGoldPath = "s3a://lake/gold/graph_analysis"

val hadoopConf = spark.sparkContext.hadoopConfiguration
hadoopConf.set("fs.s3a.endpoint", "http://host.docker.internal:9000")
hadoopConf.set("fs.s3a.access.key", "minioadmin")
hadoopConf.set("fs.s3a.secret.key", "minioadmin")
hadoopConf.set("fs.s3a.path.style.access", "true")
hadoopConf.set("fs.s3a.connection.ssl.enabled", "false")
hadoopConf.set(
  "fs.s3a.aws.credentials.provider",
  "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(
  "s3a://lake/checkpoints/partie6/graphx"
)

case class VertexInfo(id: String, nodeType: String)
case class DegreeResult(
    id: String,
    node_type: String,
    in_degree_graphx: Long,
    out_degree_graphx: Long,
    total_degree_graphx: Long
)
case class ComponentResult(id: String, node_type: String, component_id: Long)
case class RankResult(id: String, node_type: String, page_rank: Double)

val vertexRows = (
  spark.read.parquet(graphVerticesPath)
    .filter(col("node_type") === "WALLET")
    .select("id", "node_type")
    .orderBy("id")
    .collect()
    .map(row => VertexInfo(row.getString(0), row.getString(1)))
)

require(vertexRows.nonEmpty, "Aucun sommet wallet dans les tables GraphFrames.")

val idMapping = vertexRows.zipWithIndex.map {
  case (vertex, index) =>
    vertex.id -> (index.toLong + 1L, (vertex.id, vertex.nodeType))
}.toMap
val idMappingBroadcast = spark.sparkContext.broadcast(idMapping)

val verticesRDD = spark.sparkContext.parallelize(
  idMapping.toSeq.map {
    case (_, (vertexId, vertexInfo)) =>
      (vertexId, vertexInfo)
  }
)

val transferRows = (
  spark.read.parquet(graphEdgesPath)
    .filter(col("edge_type") === "TRANSFERS_TO")
    .select("src", "dst", "tx_count")
    .rdd
    .map { row =>
      val src = row.getString(0)
      val dst = row.getString(1)
      (src, dst, row.getLong(2))
    }
    .filter { case (src, dst, _) =>
      idMappingBroadcast.value.contains(src) &&
      idMappingBroadcast.value.contains(dst)
    }
    .map { case (src, dst, count) =>
      Edge(
        idMappingBroadcast.value(src)._1,
        idMappingBroadcast.value(dst)._1,
        count
      )
    }
)

val graph = Graph(verticesRDD, transferRows)
val vertexCount = graph.vertices.count()
val edgeCount = graph.edges.count()
println(s"GraphX wallets=$vertexCount, transfer edges=$edgeCount")

val incomingDegrees = graph.inDegrees.mapValues(_.toLong)
val outgoingDegrees = graph.outDegrees.mapValues(_.toLong)
val degreeRows = (
  verticesRDD
    .leftOuterJoin(incomingDegrees)
    .leftOuterJoin(outgoingDegrees)
    .map { case (_, ((vertexInfo, inDegree), outDegree)) =>
      DegreeResult(
        vertexInfo._1,
        vertexInfo._2,
        inDegree.getOrElse(0L),
        outDegree.getOrElse(0L),
        inDegree.getOrElse(0L) + outDegree.getOrElse(0L)
      )
    }
)
val graphxDegrees = degreeRows.toDF()
graphxDegrees.write.mode("overwrite").parquet(
  s"$graphGoldPath/graphx_degrees"
)
println(s"Degrés GraphX : $graphGoldPath/graphx_degrees")
graphxDegrees.orderBy(desc("in_degree_graphx")).show(10, truncate = false)

val componentRows = (
  graph.connectedComponents().vertices
    .join(verticesRDD)
    .map { case (_, (componentId, vertexInfo)) =>
      ComponentResult(vertexInfo._1, vertexInfo._2, componentId)
    }
)
val components = componentRows.toDF()
components.write.mode("overwrite").parquet(
  s"$graphGoldPath/graphx_components"
)
println(s"Composantes GraphX : $graphGoldPath/graphx_components")
(
  components.groupBy("component_id").count()
    .orderBy(desc("count"))
).show(10, truncate = false)

val rankRows = (
  graph.pageRank(0.001).vertices
    .join(verticesRDD)
    .map { case (_, (rank, vertexInfo)) =>
      RankResult(vertexInfo._1, vertexInfo._2, rank)
    }
)
val ranks = rankRows.toDF()
ranks.write.mode("overwrite").parquet(s"$graphGoldPath/graphx_page_rank")
println(s"PageRank GraphX : $graphGoldPath/graphx_page_rank")
ranks.orderBy(desc("page_rank")).show(10, truncate = false)

val graphframesDegrees = (
  spark.read.parquet(s"$graphGoldPath/graphframes_transfer_degrees")
    .select(
      col("id"),
      col("in_degree").cast("long"),
      col("out_degree").cast("long")
    )
)
val comparison = (
  graphframesDegrees.join(
    graphxDegrees.select(
      col("id"),
      col("in_degree_graphx"),
      col("out_degree_graphx")
    ),
    Seq("id"),
    "inner"
  )
    .withColumn(
      "in_degree_match",
      col("in_degree") === col("in_degree_graphx")
    )
    .withColumn(
      "out_degree_match",
      col("out_degree") === col("out_degree_graphx")
    )
)
comparison.write.mode("overwrite").parquet(
  s"$graphGoldPath/degree_comparison"
)
val mismatchCount = comparison.filter(
  !col("in_degree_match") || !col("out_degree_match")
).count()
println(s"Comparaison des degrés GraphFrames/GraphX : $mismatchCount écarts")
comparison.filter(
  !col("in_degree_match") || !col("out_degree_match")
).show(20, truncate = false)
println(s"Comparaison Parquet : $graphGoldPath/degree_comparison")
