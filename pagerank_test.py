"""Vérifie la formule du DM sur un petit graphe de 6 pages, contre networkx.

Graphe : 1->2, 2->1, 2->3, 3->1, 3->4, 4->1, 4->5, 6->1
(la page 5 n'a aucun lien sortant : c'est une page « sans issue »).
La page 3 joue le rôle de « Nantes » pour le PageRank personnalisé.

Usage : python tests/test_petit_graphe.py      (pyspark et networkx installés)
"""
import networkx as nx
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("test")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", 4).getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

ARETES = [(1, 2), (2, 1), (2, 3), (3, 1), (3, 4), (4, 1), (4, 5), (6, 1)]
d = 0.85

liens = spark.createDataFrame(ARETES, ["src", "dst"])
deg = liens.groupBy("src").agg(F.count("*").alias("deg"))
ids = liens.select(F.col("src").alias("page")).union(liens.select(F.col("dst").alias("page"))).distinct()
pages = (ids.join(deg, ids.page == deg.src, "left")
            .select("page", F.coalesce("deg", F.lit(0)).alias("deg")))
N = pages.count()


def pagerank(source=None, iterations=100):
    """Même formule que pagerank.py : r <- (1-d)v + d(somme r(u)/deg(u) + v*D)."""
    if source is None:
        rangs = pages.withColumn("v", F.lit(1.0 / N))
    else:
        rangs = pages.withColumn("v", F.when(F.col("page") == source, 1.0).otherwise(0.0))
    rangs = rangs.withColumn("rang", F.col("v")).localCheckpoint()
    for _ in range(iterations):
        D = rangs.filter(F.col("deg") == 0).agg(F.sum("rang")).first()[0] or 0.0
        contribs = (liens.join(rangs, liens.src == rangs.page)
                         .groupBy("dst").agg(F.sum(F.col("rang") / F.col("deg")).alias("s")))
        rangs = (rangs.join(contribs, rangs.page == contribs.dst, "left")
                      .select("page", "deg", "v",
                              ((1 - d) * F.col("v") + d * (F.coalesce("s", F.lit(0.0)) + F.col("v") * D)).alias("rang"))
                      .localCheckpoint())
    return {r.page: r.rang for r in rangs.collect()}


G = nx.DiGraph(ARETES)
for nom, source in [("PageRank", None), ("PPR depuis la page 3", 3)]:
    mien = pagerank(source)
    ref = nx.pagerank(G, alpha=d, personalization=None if source is None else {source: 1},
                      tol=1e-12, max_iter=1000)
    print(nom)
    for p in sorted(ref):
        print(f"  page {p} : Spark = {mien[p]:.4f}   networkx = {ref[p]:.4f}")
        assert abs(mien[p] - ref[p]) < 1e-6, f"écart sur la page {p}"
    assert abs(sum(mien.values()) - 1) < 1e-9, "la somme des rangs doit valoir 1"
print("OK : résultats identiques à networkx, somme des rangs = 1")
spark.stop()
