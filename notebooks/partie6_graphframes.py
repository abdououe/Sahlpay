"""Partie 6 — construction et analyse GraphFrames depuis la couche Silver."""

import argparse
import math
import sys
import time
from html import escape
from pathlib import Path

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
)

from sahlpay_spark import create_spark_session


SILVER_PATH = "s3a://lake/silver/transactions_clean"
VERTICES_PATH = "s3a://lake/silver/graph/vertices"
EDGES_PATH = "s3a://lake/silver/graph/edges"
GOLD_ROOT = "s3a://lake/gold/graph_analysis"
DEGREES_PATH = f"{GOLD_ROOT}/graphframes_transfer_degrees"
MOTIFS_PATH = f"{GOLD_ROOT}/motifs"
FINDINGS_PATH = f"{GOLD_ROOT}/findings"

SHARED_DEVICE_THRESHOLD = 4
MIN_INBOUND_TRANSACTIONS = 3
HIGH_VALUE_EDGE_THRESHOLD_MAD = 2500.0


class GraphFrame:
    """Expose the GraphFrames JVM API used by this job through Py4J."""

    def __init__(self, vertices, edges):
        self._spark = vertices.sparkSession
        jvm = self._spark.sparkContext._jvm
        api = (
            jvm.Thread.currentThread()
            .getContextClassLoader()
            .loadClass("org.graphframes.GraphFramePythonAPI")
            .newInstance()
        )
        self._jvm_graph = api.createGraph(vertices._jdf, edges._jdf)

    @property
    def inDegrees(self):
        return DataFrame(self._jvm_graph.inDegrees(), self._spark)

    @property
    def outDegrees(self):
        return DataFrame(self._jvm_graph.outDegrees(), self._spark)

    def find(self, pattern):
        return DataFrame(self._jvm_graph.find(pattern), self._spark)


def graph_vertices(transactions):
    wallet_payers = transactions.select(
        F.col("payer_wallet").alias("raw_id")
    )
    wallet_payees = transactions.filter(F.col("type") == "P2P").select(
        F.col("payee_id").alias("raw_id")
    )
    wallets = (
        wallet_payers.unionByName(wallet_payees)
        .filter(F.col("raw_id").isNotNull())
        .dropDuplicates(["raw_id"])
        .select(
            F.concat(F.lit("W:"), "raw_id").alias("id"),
            F.lit("WALLET").alias("node_type"),
            "raw_id",
        )
    )
    devices = (
        transactions.filter(F.col("device_id").isNotNull())
        .select("device_id")
        .dropDuplicates(["device_id"])
        .select(
            F.concat(F.lit("D:"), "device_id").alias("id"),
            F.lit("DEVICE").alias("node_type"),
            F.col("device_id").alias("raw_id"),
        )
    )
    merchants = (
        transactions.filter(
            (F.col("type") == "P2M") & F.col("merchant_id").isNotNull()
        )
        .select("merchant_id")
        .dropDuplicates(["merchant_id"])
        .select(
            F.concat(F.lit("M:"), "merchant_id").alias("id"),
            F.lit("MERCHANT").alias("node_type"),
            F.col("merchant_id").alias("raw_id"),
        )
    )
    return wallets.unionByName(devices).unionByName(merchants).dropDuplicates(
        ["id"]
    )


def aggregate_edges(transactions):
    uses_device = (
        transactions.filter(F.col("device_id").isNotNull())
        .groupBy("payer_wallet", "device_id")
        .agg(
            F.countDistinct("tx_id").cast(LongType()).alias("tx_count"),
            F.sum("amount_mad").cast(DoubleType()).alias("total_amount_mad"),
        )
        .select(
            F.concat(F.lit("W:"), "payer_wallet").alias("src"),
            F.concat(F.lit("D:"), "device_id").alias("dst"),
            F.lit("USES_DEVICE").alias("edge_type"),
            "tx_count",
            "total_amount_mad",
        )
    )
    pays = (
        transactions.filter(
            (F.col("type") == "P2M") & F.col("merchant_id").isNotNull()
        )
        .groupBy("payer_wallet", "merchant_id")
        .agg(
            F.countDistinct("tx_id").cast(LongType()).alias("tx_count"),
            F.sum("amount_mad").cast(DoubleType()).alias("total_amount_mad"),
        )
        .select(
            F.concat(F.lit("W:"), "payer_wallet").alias("src"),
            F.concat(F.lit("M:"), "merchant_id").alias("dst"),
            F.lit("PAYS").alias("edge_type"),
            "tx_count",
            "total_amount_mad",
        )
    )
    transfers = (
        transactions.filter(
            (F.col("type") == "P2P") & F.col("payee_id").isNotNull()
        )
        .groupBy("payer_wallet", "payee_id")
        .agg(
            F.countDistinct("tx_id").cast(LongType()).alias("tx_count"),
            F.sum("amount_mad").cast(DoubleType()).alias("total_amount_mad"),
        )
        .select(
            F.concat(F.lit("W:"), "payer_wallet").alias("src"),
            F.concat(F.lit("W:"), "payee_id").alias("dst"),
            F.lit("TRANSFERS_TO").alias("edge_type"),
            "tx_count",
            "total_amount_mad",
        )
    )
    return uses_device.unionByName(pays).unionByName(transfers)


def write_subgraph_svg(vertices, edges, node_ids, output_path):
    node_rows = (
        vertices.filter(F.col("id").isin(*node_ids))
        .select("id", "node_type")
        .collect()
    )
    edge_rows = (
        edges.filter(
            F.col("src").isin(*node_ids) & F.col("dst").isin(*node_ids)
        )
        .select("src", "dst", "edge_type")
        .collect()
    )
    if not node_rows:
        raise RuntimeError("Impossible de produire le SVG: aucun sommet choisi.")

    width, height = 1000, 760
    center_x, center_y = width / 2, height / 2
    radius = min(width, height) * 0.34
    positions = {}
    for index, row in enumerate(node_rows):
        angle = -math.pi / 2 + 2 * math.pi * index / len(node_rows)
        positions[row.id] = (
            center_x + radius * math.cos(angle),
            center_y + radius * math.sin(angle),
        )

    edge_colors = {
        "USES_DEVICE": "#667085",
        "PAYS": "#12a36d",
        "TRANSFERS_TO": "#2563eb",
    }
    node_colors = {
        "WALLET": "#dbeafe",
        "DEVICE": "#fef3c7",
        "MERCHANT": "#dcfce7",
    }
    elements = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" '
        f'height="{height}" viewBox="0 0 {width} {height}">',
        "<defs><marker id=\"arrow\" markerWidth=\"10\" markerHeight=\"7\" "
        'refX="9" refY="3.5" orient="auto"><polygon points="0 0, 10 3.5, '
        '0 7" fill="#667085"/></marker></defs>',
        '<rect width="100%" height="100%" fill="white"/>',
        '<text x="24" y="34" font-family="Arial" font-size="20" '
        'font-weight="bold">Sous-graphe suspect — SahlPay</text>',
    ]
    for row in edge_rows:
        x1, y1 = positions[row.src]
        x2, y2 = positions[row.dst]
        dx, dy = x2 - x1, y2 - y1
        length = max(math.hypot(dx, dy), 1)
        ux, uy = dx / length, dy / length
        start_x, start_y = x1 + ux * 32, y1 + uy * 32
        end_x, end_y = x2 - ux * 34, y2 - uy * 34
        color = edge_colors.get(row.edge_type, "#667085")
        midpoint_x, midpoint_y = (start_x + end_x) / 2, (start_y + end_y) / 2
        elements.append(
            f'<line x1="{start_x:.1f}" y1="{start_y:.1f}" '
            f'x2="{end_x:.1f}" y2="{end_y:.1f}" stroke="{color}" '
            'stroke-width="2" marker-end="url(#arrow)"/>'
        )
        elements.append(
            f'<text x="{midpoint_x:.1f}" y="{midpoint_y - 6:.1f}" '
            'font-family="Arial" font-size="11" text-anchor="middle" '
            f'fill="{color}">{escape(row.edge_type)}</text>'
        )
    for row in node_rows:
        x, y = positions[row.id]
        fill = node_colors.get(row.node_type, "#f2f4f7")
        elements.append(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="32" fill="{fill}" '
            'stroke="#344054" stroke-width="1.5"/>'
        )
        elements.append(
            f'<text x="{x:.1f}" y="{y + 4:.1f}" font-family="Arial" '
            'font-size="10" text-anchor="middle">'
            f'{escape(row.id)}</text>'
        )
    elements.append("</svg>")
    Path(output_path).write_text("\n".join(elements), encoding="utf-8")


parser = argparse.ArgumentParser(description="Analyse GraphFrames de SahlPay.")
parser.add_argument(
    "--resume-graph",
    action="store_true",
    help="Réutiliser les sommets et arêtes Parquet déjà construits.",
)
parser.add_argument(
    "--scenario-seed",
    type=int,
    default=42,
    help="Seed du producteur utilisée pour valider les scénarios injectés.",
)
args = parser.parse_args()

spark = create_spark_session(
    "SahlPay-Partie-6-GraphFrames",
    max_cores=2,
)
spark.conf.set("spark.sql.shuffle.partitions", "4")
started_at = time.perf_counter()

try:
    if args.resume_graph:
        print("Reprise depuis les sommets et arêtes Parquet existants.")
        vertices = spark.read.parquet(VERTICES_PATH)
        edges = spark.read.parquet(EDGES_PATH)
    else:
        silver = spark.read.parquet(SILVER_PATH)
        reversed_transactions = (
            silver.filter(F.col("status") == "REVERSED")
            .select("tx_id")
            .dropDuplicates(["tx_id"])
        )
        transactions = (
            silver.filter(F.col("status") == "COMPLETED")
            .join(reversed_transactions, on="tx_id", how="left_anti")
            .select(
                "tx_id",
                "type",
                "payer_wallet",
                "payee_id",
                "device_id",
                "merchant_id",
                "amount_mad",
            )
            .dropDuplicates(["tx_id"])
        )
        if transactions.limit(1).count() == 0:
            raise RuntimeError(
                "Aucune transaction completed non reversed dans Silver; "
                "la partie 6 ne peut pas construire son graphe."
            )

        vertices = graph_vertices(transactions)
        edges = aggregate_edges(transactions)
        vertex_ids = vertices.select("id")
        valid_edges = (
            edges.join(
                vertex_ids.select(F.col("id").alias("src")),
                "src",
                "left_semi",
            )
            .join(
                vertex_ids.select(F.col("id").alias("dst")),
                "dst",
                "left_semi",
            )
        )
        orphan_count = edges.count() - valid_edges.count()
        if orphan_count:
            print(f"Arêtes orphelines exclues : {orphan_count}")
        vertices = vertices.dropDuplicates(["id"])
        edges = valid_edges

        vertices.write.mode("overwrite").parquet(VERTICES_PATH)
        edges.write.mode("overwrite").parquet(EDGES_PATH)
    print(f"Sommets Parquet : {VERTICES_PATH}")
    print(f"Arêtes Parquet : {EDGES_PATH}")
    print("Sommets par type")
    vertices.groupBy("node_type").count().orderBy("node_type").show(
        truncate=False
    )
    print("Arêtes par type")
    edges.groupBy("edge_type").count().orderBy("edge_type").show(
        truncate=False
    )
    if not args.resume_graph:
        print(f"Arêtes orphelines restantes : 0 (exclues : {orphan_count})")

    graph = GraphFrame(vertices, edges)
    wallet_vertices = vertices.filter(F.col("node_type") == "WALLET")
    transfer_edges = edges.filter(F.col("edge_type") == "TRANSFERS_TO")
    if transfer_edges.limit(1).count() == 0:
        raise RuntimeError(
            "Aucune arête TRANSFERS_TO trouvée; les motifs compte-compte "
            "et les degrés ne peuvent pas être calculés."
        )
    transfer_graph = GraphFrame(wallet_vertices, transfer_edges)

    incoming_degrees = transfer_graph.inDegrees
    outgoing_degrees = transfer_graph.outDegrees
    inbound_totals = transfer_edges.groupBy("dst").agg(
        F.sum("tx_count").alias("inbound_tx_count"),
        F.countDistinct("src").alias("unique_senders"),
        F.sum("total_amount_mad").alias("inbound_amount_mad"),
        F.collect_set("src").alias("senders"),
    )
    degrees = (
        wallet_vertices.select("id", "raw_id")
        .join(
            incoming_degrees.select(
                F.col("id"),
                F.col("inDegree").cast(LongType()).alias("in_degree"),
            ),
            "id",
            "left",
        )
        .join(
            outgoing_degrees.select(
                F.col("id"),
                F.col("outDegree").cast(LongType()).alias("out_degree"),
            ),
            "id",
            "left",
        )
        .join(inbound_totals, F.col("id") == F.col("dst"), "left")
        .drop("dst")
        .fillna(
            0,
            subset=[
                "in_degree",
                "out_degree",
                "inbound_tx_count",
                "unique_senders",
                "inbound_amount_mad",
            ],
        )
        .withColumnRenamed("raw_id", "wallet_id")
    )
    degrees.write.mode("overwrite").parquet(DEGREES_PATH)
    print(f"Degrés GraphFrames : {DEGREES_PATH}")
    print("Comptes recevant le plus de virements")
    degrees.orderBy(F.desc("inbound_tx_count")).show(10, truncate=False)

    shared_links = edges.filter(F.col("edge_type") == "USES_DEVICE")
    shared_counts = shared_links.groupBy("dst").agg(
        F.countDistinct("src").alias("account_count"),
        F.collect_set("src").alias("wallet_ids"),
    )
    shared_anomalies = shared_counts.filter(
        F.col("account_count") >= SHARED_DEVICE_THRESHOLD
    )
    shared_graph = GraphFrame(vertices, shared_links)
    shared_pairs = (
        shared_graph.find("(a)-[e1]->(d); (b)-[e2]->(d)")
        .filter(
            (F.col("a.id") < F.col("b.id"))
            & (F.col("d.node_type") == "DEVICE")
            & (F.col("e1.edge_type") == "USES_DEVICE")
            & (F.col("e2.edge_type") == "USES_DEVICE")
        )
        .select(
            F.col("a.id").alias("wallet_a"),
            F.col("b.id").alias("wallet_b"),
            F.col("d.id").alias("device_id"),
        )
        .dropDuplicates()
    )

    quantiles = degrees.approxQuantile("inbound_tx_count", [0.99], 0.01)
    inbound_threshold = max(
        MIN_INBOUND_TRANSACTIONS,
        math.ceil(quantiles[0]) if quantiles else MIN_INBOUND_TRANSACTIONS,
    )
    collector_candidates = degrees.filter(
        F.col("inbound_tx_count") >= inbound_threshold
    )

    high_value_transfers = transfer_edges.filter(
        F.col("total_amount_mad") >= HIGH_VALUE_EDGE_THRESHOLD_MAD
    )
    cycle_graph = GraphFrame(wallet_vertices, high_value_transfers)
    cycles = (
        cycle_graph.find(
            "(a)-[ab]->(b); (b)-[bc]->(c); (c)-[ca]->(a)"
        )
        .filter(
            (F.col("a.id") != F.col("b.id"))
            & (F.col("b.id") != F.col("c.id"))
            & (F.col("a.id") != F.col("c.id"))
        )
        .select(
            F.array_sort(
                F.array(F.col("a.id"), F.col("b.id"), F.col("c.id"))
            ).alias("cycle_nodes"),
            (
                F.col("ab.total_amount_mad")
                + F.col("bc.total_amount_mad")
                + F.col("ca.total_amount_mad")
            ).alias("cycle_amount_mad"),
        )
        .withColumn("cycle_key", F.concat_ws("|", "cycle_nodes"))
        .dropDuplicates(["cycle_key"])
    )

    chain_edges = edges.filter(
        F.col("edge_type").isin("TRANSFERS_TO", "PAYS")
    )
    chain_graph = GraphFrame(vertices, chain_edges)
    chains = (
        chain_graph.find("(a)-[e1]->(b); (b)-[e2]->(m)")
        .filter(
            (F.col("e1.edge_type") == "TRANSFERS_TO")
            & (F.col("e2.edge_type") == "PAYS")
        )
        .select(
            F.array(
                F.col("a.id"),
                F.col("b.id"),
                F.col("m.id"),
            ).alias("node_ids"),
            (
                F.col("e1.total_amount_mad")
                + F.col("e2.total_amount_mad")
            ).alias("score"),
        )
        .dropDuplicates(["node_ids"])
        .limit(5000)
    )

    shared_findings = shared_anomalies.select(
        F.lit("SHARED_DEVICE").alias("anomaly_type"),
        F.col("dst").alias("subject_id"),
        F.col("wallet_ids").alias("related_ids"),
        F.col("account_count").cast(DoubleType()).alias("score"),
        F.lit(f">={SHARED_DEVICE_THRESHOLD} wallets/appareil").alias(
            "threshold"
        ),
        F.lit(
            "Appareil utilise par plusieurs comptes; a verifier, "
            "ce n'est pas une preuve de fraude."
        ).alias("reason"),
    )
    collector_findings = collector_candidates.select(
        F.lit("HIGH_INBOUND").alias("anomaly_type"),
        F.concat(F.lit("W:"), "wallet_id").alias("subject_id"),
        F.col("senders").alias("related_ids"),
        F.col("inbound_tx_count").cast(DoubleType()).alias("score"),
        F.lit(f">={inbound_threshold} virements recus").alias("threshold"),
        F.lit(
            "Volume entrant eleve par rapport au seuil P99; a verifier."
        ).alias("reason"),
    )
    cycle_findings = cycles.select(
        F.lit("HIGH_VALUE_CYCLE").alias("anomaly_type"),
        F.concat(F.lit("cycle:"), "cycle_key").alias("subject_id"),
        F.col("cycle_nodes").alias("related_ids"),
        F.col("cycle_amount_mad").cast(DoubleType()).alias("score"),
        F.lit(
            f"chaque arete >= {HIGH_VALUE_EDGE_THRESHOLD_MAD:.0f} MAD"
        ).alias("threshold"),
        F.lit(
            "Cycle dirige de transferts a montant eleve; a verifier."
        ).alias("reason"),
    )
    findings = (
        shared_findings.unionByName(collector_findings)
        .unionByName(cycle_findings)
    )

    shared_pair_motifs = shared_pairs.select(
        F.lit("SHARED_DEVICE_PAIR").alias("motif_type"),
        F.array("wallet_a", "wallet_b", "device_id").alias("node_ids"),
        F.lit(float(SHARED_DEVICE_THRESHOLD)).alias("score"),
    )
    cycle_motifs = cycles.select(
        F.lit("HIGH_VALUE_CYCLE").alias("motif_type"),
        F.col("cycle_nodes").alias("node_ids"),
        F.col("cycle_amount_mad").cast(DoubleType()).alias("score"),
    )
    chain_motifs = chains.select(
        F.lit("ACCOUNT_ACCOUNT_MERCHANT").alias("motif_type"),
        "node_ids",
        F.col("score").cast(DoubleType()).alias("score"),
    )
    motifs = (
        shared_pair_motifs.unionByName(cycle_motifs)
        .unionByName(chain_motifs)
    )
    motifs.write.mode("overwrite").partitionBy("motif_type").parquet(
        MOTIFS_PATH
    )
    findings.write.mode("overwrite").partitionBy("anomaly_type").parquet(
        FINDINGS_PATH
    )
    print(f"Motifs GraphFrames : {MOTIFS_PATH}")
    print(f"Cas a verifier : {FINDINGS_PATH}")
    findings.groupBy("anomaly_type").count().orderBy("anomaly_type").show(
        truncate=False
    )
    print("Exemples de cycles a montant eleve")
    cycles.select("cycle_nodes", "cycle_amount_mad").show(
        10,
        truncate=False,
    )

    visual_device = shared_anomalies.orderBy(
        F.desc("account_count")
    ).first()
    if visual_device:
        visual_node_ids = sorted(visual_device.wallet_ids)[:8]
        visual_node_ids.append(visual_device.dst)
    else:
        visual_cycle = cycles.first()
        if visual_cycle:
            visual_node_ids = list(visual_cycle.cycle_nodes)
        else:
            visual_collector = collector_candidates.orderBy(
                F.desc("inbound_tx_count")
            ).first()
            if visual_collector:
                visual_node_ids = [
                    "W:" + visual_collector.wallet_id,
                    *sorted(visual_collector.senders)[:8],
                ]
            else:
                visual_edge = transfer_edges.orderBy(
                    F.desc("tx_count")
                ).first()
                visual_node_ids = [visual_edge.src, visual_edge.dst]
    svg_path = "/workspace/partie6_sous_graphe_suspect.svg"
    write_subgraph_svg(vertices, edges, visual_node_ids, svg_path)
    print(f"Visualisation SVG : {svg_path}")

    sys.path.insert(0, "/producer")
    from producer import Population, load_merchants

    population = Population(
        load_merchants("/data/history/merchants.json"),
        args.scenario_seed,
    )
    observed_wallets = {
        row.raw_id for row in wallet_vertices.select("raw_id").distinct().collect()
    }
    strict_shared_rows = shared_anomalies.select("dst", "wallet_ids").collect()
    strict_shared_devices = {row.dst for row in strict_shared_rows}
    strict_shared_wallets = {
        wallet_id
        for row in strict_shared_rows
        for wallet_id in row.wallet_ids
    }
    pair_shared_wallets = {
        wallet_id
        for row in shared_pairs.select("wallet_a", "wallet_b").distinct().collect()
        for wallet_id in (row.wallet_a, row.wallet_b)
    }
    expected_shared = set(population.grp_a)
    shared_observed = expected_shared & observed_wallets
    shared_pair_detected = shared_observed & {
        wallet_id[2:] if wallet_id.startswith("W:") else wallet_id
        for wallet_id in pair_shared_wallets
    }
    shared_strict_detected = shared_observed & {
        wallet_id[2:] if wallet_id.startswith("W:") else wallet_id
        for wallet_id in strict_shared_wallets
    }

    detected_collectors = {
        row.wallet_id for row in collector_candidates.select("wallet_id").collect()
    }
    expected_collectors = set(population.grp_b)
    cycles_found = [
        set(row.cycle_nodes)
        for row in cycles.select("cycle_nodes").collect()
    ]
    expected_cycles = [
        {f"W:{wallet_id}" for wallet_id in ring}
        for ring in population.grp_c
    ]
    cycles_detected = sum(
        1 for expected in expected_cycles if expected in cycles_found
    )
    print(
        f"Verification scenarios injectes (seed {args.scenario_seed}): "
        f"motif appareil partage (paire) "
        f"{len(shared_pair_detected)}/{len(shared_observed)} comptes observes; "
        f"seuil strict >={SHARED_DEVICE_THRESHOLD}: "
        f"{len(shared_strict_detected)}/{len(shared_observed)} comptes dans "
        f"{len(strict_shared_devices)} appareil(s); "
        f"collecteurs {len(expected_collectors & detected_collectors)}/"
        f"{len(expected_collectors)}; "
        f"cycles complets {cycles_detected}/{len(expected_cycles)}."
    )
    if len(shared_observed) < SHARED_DEVICE_THRESHOLD:
        print(
            "Couverture Silver insuffisante pour confirmer l'anomalie "
            f"appareil partage au seuil {SHARED_DEVICE_THRESHOLD}: seulement "
            f"{len(shared_observed)} wallets du groupe injecte sont observes."
        )
    print(
        "Les cas hors scenarios connus sont des faux positifs potentiels, "
        "pas des faux positifs confirmes: Silver ne porte pas de label de fraude."
    )
    print(f"Duree analyse GraphFrames : {time.perf_counter() - started_at:.1f} s")
finally:
    spark.stop()
