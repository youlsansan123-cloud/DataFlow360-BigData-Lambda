from pyspark.sql import SparkSession
from pyspark import SparkConf

def main():
    # Création de la session Spark
    spark = SparkSession.builder \
        .appName("WordCount_TP3") \
        .getOrCreate()

    sc = spark.sparkContext

    # 📌 Emplacement du fichier d'entrée dans le conteneur
    # Tu dois mettre ton fichier texte dans /opt/spark-data/
    input_path = "file:///opt/spark-data/input.txt"

    # 📌 Emplacement de sortie
    output_path = "file:///opt/spark-data/output"

    # On lit le fichier
    text_rdd = sc.textFile(input_path)

    # Nettoyage des mots + comptage
    words = (
        text_rdd.flatMap(lambda line: line.split())
                .map(lambda w: w.lower().strip(",.!?:;\"'()[]"))
                .filter(lambda w: w != "")
    )

    word_counts = (
        words.map(lambda w: (w, 1))
             .reduceByKey(lambda a, b: a + b)
             .sortBy(lambda x: x[1], ascending=False)
    )

    # Sauvegarde du résultat
    word_counts.saveAsTextFile(output_path)

    print("✔️ WordCount terminé ! Résultats dans /opt/spark-data/output/")

    spark.stop()


if __name__ == "__main__":
    main()

