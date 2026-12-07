import io, json, sys, time
from contextlib import redirect_stdout
from pyspark.sql import SparkSession, functions as F

base, table_liens, run = sys.argv[1], sys.argv[2], sys.argv[3]
P = int(sys.argv[4]) if len(sys.argv) > 4 else 64
ITER = int(sys.argv[5]) if len(sys.argv) > 5 else 20
d, NANTES, SEUILS = 0.85, 67453, [1e-6, 1e-5, 1e-4]
sortie = f"{base}/resultats/{run}"

spark = (SparkSession.builder.appName(f"pagerank-{run}")
         .config("spark.sql.shuffle.partitions", P)
         .config("spark.sql.autoBroadcastJoinThreshold", -1)
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
temps = {"run": run, "table": table_liens, "partitions": P, "iterations": ITER}

def ecrire_csv(df, nom):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{sortie}/{nom}")

# ---------- preparation : lecture, partitionnement, cache
t0 = time.time()
liens = (spark.read.parquet(f"{base}/parquet/{table_liens}").select("src", "dst").dropDuplicates()
         .repartition(P, "src").cache())
n_liens = liens.count()
deg = liens.groupBy("src").agg(F.count("*").alias("deg"))
ids = liens.select(F.col("src").alias("page")).union(liens.select(F.col("dst").alias("page"))).distinct()
pages = (ids.join(deg, ids.page == deg.src, "left")
            .select("page", F.coalesce("deg", F.lit(0)).cast("int").alias("deg"))
            .repartition(P, "page").cache())
N = pages.count()
temps.update(preparation_s=round(time.time() - t0, 1), liens=n_liens, pages=N)
print(f"[preparation] {n_liens} liens, {N} pages, {temps['preparation_s']} s")

def iteration(rangs, D):
    contribs = (liens.join(rangs, liens.src == rangs.page)
                     .groupBy("dst").agg(F.sum(F.col("rang") / F.col("deg")).alias("s")))
    return (rangs.join(contribs, rangs.page == contribs.dst, "left")
                 .select("page", "deg", "v",
                         ((1 - d) * F.col("v") + d * (F.coalesce("s", F.lit(0.0)) + F.col("v") * F.lit(D))).alias("rang")))

def compter_exchanges(plan):
    n, ignore = 0, None
    for ligne in plan.splitlines():
        retrait = len(ligne) - len(ligne.lstrip(" :+-|"))
        if ignore is not None and retrait > ignore:
            continue
        ignore = None
        if "InMemoryRelation" in ligne:
            ignore = retrait
        elif "Exchange" in ligne:
            n += 1
    return n

def pagerank(nom, source=None):
    v = F.lit(1.0 / N) if source is None else F.when(F.col("page") == source, 1.0).otherwise(0.0)
    rangs = pages.withColumn("v", v).withColumn("rang", F.col("v")).localCheckpoint()
    durees = []
    for i in range(ITER):
        t = time.time()
        D = rangs.filter(F.col("deg") == 0).agg(F.sum("rang")).first()[0] or 0.0
        nouveau = iteration(rangs, D)
        if i == 1:
            buf = io.StringIO()
            with redirect_stdout(buf):
                nouveau.explain()
            plan = buf.getvalue()
            temps[f"{nom}_exchange_par_iteration"] = compter_exchanges(plan)
            print(f"[{nom}] plan d'une iteration ({temps[nom + '_exchange_par_iteration']} Exchange) :\n{plan}")
            spark.createDataFrame([(plan,)], "plan STRING").coalesce(1).write.mode("overwrite").text(f"{sortie}/plan_{nom}")
        rangs = nouveau.localCheckpoint()
        durees.append(time.time() - t)
        total = rangs.agg(F.sum("rang")).first()[0]
        print(f"[{nom}] iteration {i + 1}: {durees[-1]:.1f} s, somme des rangs = {total:.6f}")
    temps.update({f"{nom}_total_s": round(sum(durees), 1),
                  f"{nom}_moyenne_par_iteration_s": round(sum(durees) / len(durees), 2),
                  f"{nom}_somme_finale": total})
    return rangs.select("page", "rang")

pr = pagerank("PR").cache()
ppr = pagerank("PPR", source=NANTES).cache()

# ---------- resultats
titres = spark.read.parquet(f"{base}/parquet/titres")
def top(df, col, n=20):
    return df.orderBy(F.desc(col)).limit(n).join(titres, "page", "left").orderBy(F.desc(col))

top_pr, top_ppr = top(pr, "rang"), top(ppr, "rang")
print("=== TOP 20 PageRank ==="); top_pr.show(20, truncate=False)
print("=== TOP 20 PPR depuis Nantes ==="); top_ppr.show(20, truncate=False)
ecrire_csv(top_pr, "top20_pagerank"); ecrire_csv(top_ppr, "top20_ppr_nantes")

both = (ppr.withColumnRenamed("rang", "ppr").join(pr.withColumnRenamed("rang", "pr"), "page")
           .withColumn("ratio", F.col("ppr") / F.col("pr")))
for s in SEUILS:
    gardees = both.filter(F.col("ppr") >= s)
    n = gardees.count()
    t = top(gardees, "ratio")
    print(f"=== TOP 20 du rapport PPR/PR, pages avec PPR >= {s:g} ({n} pages gardees) ===")
    t.show(20, truncate=False)
    ecrire_csv(t, f"top20_ratio_seuil_{s:g}")

print("=== TEMPS ===")
print(json.dumps(temps, indent=2, ensure_ascii=False))
spark.createDataFrame([(json.dumps(temps, ensure_ascii=False),)], "t STRING").coalesce(1).write.mode("overwrite").text(f"{sortie}/temps")
spark.stop()
