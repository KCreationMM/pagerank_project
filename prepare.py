"""Étape de préparation (à faire UNE SEULE FOIS).

Le fichier .gz ne peut pas être découpé : Spark le lit avec un seul cœur.
On le lit donc une seule fois, on le redécoupe en 64 morceaux et on l'enregistre
en Parquet. Ensuite, PageRank lira le Parquet avec toutes les machines.

Usage : spark-submit prepare.py gs://DOSSIER_DE_SORTIE [FICHIER_GZ]
  - 2018 : prepare.py gs://NOM_DU_BUCKET   (lit gs://NOM_DU_BUCKET/raw/enwiki-2018.csv.gz)
  - 2008 : prepare.py gs://NOM_DU_BUCKET/2008 gs://NOM_DU_BUCKET/raw/enwiki-2008.csv.gz
"""
import sys
import time
from pyspark.sql import SparkSession, functions as F

base = sys.argv[1]                      # par ex. gs://pagerank_projet (ou gs://pagerank_projet/2008)
source = sys.argv[2] if len(sys.argv) > 2 else f"{base}/raw/enwiki-2018.csv.gz"
spark = SparkSession.builder.appName("preparation").getOrCreate()
t0 = time.time()

# 1) Lire le .gz (1 seul cœur, c'est inévitable) et le réécrire en Parquet, découpé en 64 morceaux
brut = (spark.read
        .option("sep", "\t")             # colonnes séparées par des tabulations
        .option("header", True)          # la 1re ligne est l'en-tête
        .option("quote", "\u0000")       # pas de guillemets spéciaux : certains titres contiennent des "
        .schema("page_id_from INT, page_title_from STRING, page_id_to INT, page_title_to STRING")
        .csv(source))
brut.repartition(64).write.mode("overwrite").parquet(f"{base}/parquet/brut")
t1 = time.time()
print(f"[1] .gz -> Parquet : {t1 - t0:.0f} s")

# 2) À partir du Parquet (lu par toutes les machines), fabriquer les tables utiles
brut = spark.read.parquet(f"{base}/parquet/brut")

liens = (brut.select(F.col("page_id_from").alias("src"), F.col("page_id_to").alias("dst"))
             .dropna())
liens.write.mode("overwrite").parquet(f"{base}/parquet/liens")

titres = (brut.select(F.col("page_id_from").alias("page"), F.col("page_title_from").alias("titre"))
          .union(brut.select(F.col("page_id_to").alias("page"), F.col("page_title_to").alias("titre")))
          .dropna().dropDuplicates(["page"]))
titres.write.mode("overwrite").parquet(f"{base}/parquet/titres")

# 3) Un échantillon de 10 % des liens, pour les premiers tests
liens.sample(fraction=0.1, seed=42).write.mode("overwrite").parquet(f"{base}/parquet/liens_10pct")
t2 = time.time()
print(f"[2] tables liens / titres / 10 % : {t2 - t1:.0f} s")

# 4) Quelques vérifications
n_liens = spark.read.parquet(f"{base}/parquet/liens").count()
n_10 = spark.read.parquet(f"{base}/parquet/liens_10pct").count()
nantes = spark.read.parquet(f"{base}/parquet/titres").filter(F.col("page") == 67453).collect()
print(f"nombre de liens : {n_liens}")
print(f"liens dans l'échantillon 10 % : {n_10}")
print(f"page 67453 : {nantes}")
print(f"temps total de préparation : {time.time() - t0:.0f} s")
spark.stop()
