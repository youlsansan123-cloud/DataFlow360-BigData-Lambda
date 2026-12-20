"""
Job PySpark Batch — DataFlow 360 (Batch Layer -> Serving Layer).

Lit le Data Lake Parquet (local `/opt/spark-data/ventes.parquet` ou HDFS),
nettoie les transactions, calcule les agrégations métier distribuées
(`kpi_produits` et `kpi_horaires`), archive les résultats en Parquet et
charge optionnellement la Serving Layer PostgreSQL.

Exécution dans le conteneur Spark :
    docker exec spark-master /spark/bin/spark-submit \
        /opt/spark-apps/jobs/ventes_batch_analytics.py

Avec chargement direct PostgreSQL (JDBC) :
    docker exec spark-master /spark/bin/spark-submit \
        --packages org.postgresql:postgresql:42.7.3 \
        /opt/spark-apps/jobs/ventes_batch_analytics.py --write-postgres
"""
import argparse
import os
import sys

from pyspark.sql import DataFrame, SparkSession, functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="DataFlow 360 — Job Spark Batch KPI Ventes")
    parser.add_argument(
        "--input",
        default=os.environ.get("SPARK_INPUT_PATH", "file:///opt/spark-data/ventes.parquet"),
        help="Chemin Parquet source (file:///... ou hdfs://namenode:9000/...)",
    )
    parser.add_argument(
        "--output",
        default=os.environ.get("SPARK_OUTPUT_DIR", "file:///opt/spark-data/batch_kpi"),
        help="Répertoire de sortie Parquet pour les tables KPI",
    )
    parser.add_argument(
        "--write-postgres",
        action="store_true",
        help="Charge les tables agrégées kpi_produits et kpi_horaires dans PostgreSQL via JDBC",
    )
    return parser.parse_args()


def clean_sales(df: DataFrame) -> DataFrame:
    """Nettoie les ventes brutes et ajoute les colonnes dérivées."""
    return (
        df.dropna(subset=["vente_id", "produit", "prix", "quantite", "timestamp"])
        .filter((F.col("prix") > 0) & (F.col("quantite") > 0))
        .withColumn("chiffre_affaires", (F.col("prix") * F.col("quantite")).cast("double"))
        .withColumn("date_heure", F.to_timestamp(F.col("timestamp")))
        .withColumn("heure_bucket", F.date_trunc("hour", F.col("date_heure")))
    )


def compute_kpi_produits(df_clean: DataFrame) -> DataFrame:
    """Agrégations métier par produit."""
    return (
        df_clean.groupBy("produit")
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("quantite").cast("long").alias("quantite_totale"),
            F.sum("chiffre_affaires").alias("ca_total"),
            F.round(F.avg("chiffre_affaires"), 2).alias("panier_moyen"),
            F.min("prix").cast("double").alias("prix_min"),
            F.max("prix").cast("double").alias("prix_max"),
            F.max("date_heure").alias("derniere_vente"),
        )
        .withColumn("calcule_le", F.current_timestamp())
        .orderBy(F.desc("ca_total"))
    )


def compute_kpi_horaires(df_clean: DataFrame) -> DataFrame:
    """Agrégations temporelles par heure et par produit."""
    return (
        df_clean.groupBy("heure_bucket", "produit")
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("quantite").cast("long").alias("quantite_totale"),
            F.sum("chiffre_affaires").alias("ca_total"),
        )
        .withColumn("calcule_le", F.current_timestamp())
        .orderBy(F.desc("heure_bucket"), F.desc("ca_total"))
    )


def write_to_postgres(df: DataFrame, table_name: str) -> None:
    """Écrit un DataFrame Spark dans la Serving Layer PostgreSQL via JDBC."""
    pg_host = os.environ.get("POSTGRES_HOST", "postgres")
    pg_port = os.environ.get("POSTGRES_PORT", "5432")
    pg_db = os.environ.get("POSTGRES_DB", "datadb")
    pg_user = os.environ.get("POSTGRES_USER", "user")
    pg_password = os.environ.get("POSTGRES_PASSWORD", "password")

    jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}"
    (
        df.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table_name)
        .option("user", pg_user)
        .option("password", pg_password)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )
    print(f"✔️ Table PostgreSQL mise à jour : {table_name} ({jdbc_url})")


def main() -> int:
    args = parse_args()

    spark = (
        SparkSession.builder.appName("DataFlow360_Batch_Analytics")
        .config("spark.sql.session.timeZone", os.environ.get("APP_TZ", "Africa/Abidjan"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"📥 Lecture du Data Lake : {args.input}")
        df_raw = spark.read.parquet(args.input)
        df_clean = clean_sales(df_raw).cache()

        total_rows = df_clean.count()
        if total_rows == 0:
            print("⚠️ Aucune transaction valide trouvée. Fin du job.")
            return 0

        kpi_produits = compute_kpi_produits(df_clean)
        kpi_horaires = compute_kpi_horaires(df_clean)

        print(f"📊 {total_rows} transactions valides traitées. Aperçu KPI Produits :")
        kpi_produits.show(truncate=False)

        out_base = args.output.rstrip("/")
        kpi_produits.coalesce(1).write.mode("overwrite").parquet(f"{out_base}/kpi_produits")
        kpi_horaires.coalesce(1).write.mode("overwrite").parquet(f"{out_base}/kpi_horaires")
        print(f"✔️ Agrégations Parquet enregistrées dans : {out_base}")

        if args.write_postgres:
            write_to_postgres(kpi_produits, "kpi_produits")
            write_to_postgres(kpi_horaires, "kpi_horaires")

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
