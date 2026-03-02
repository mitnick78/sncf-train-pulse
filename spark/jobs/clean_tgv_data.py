"""
Job PySpark : Nettoyage des données TGV SNCF
Basé sur les vraies colonnes du dataset regularite-mensuelle-tgv-aqst
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.types import DoubleType, IntegerType

def create_spark_session():
    return SparkSession.builder\
    .appName("SNCF-TGV_Cleaning") \
    .master("spark://spark-master:7077") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

def load_raw_data(spark, path: str):
    print(path)
    return spark.read\
    .option("header", "true")\
    .option("sep", ";")\
    .option("encoding", "UTF-8")\
    .csv(path)


def clean_data(df):
    
    # Delete columns empty
    cols_to_drop = [
        "Commentaire annulations",
        "Commentaire retards au départ",
        "Commentaire retards à l'arrivée",
    ]

    df = df.drop(*cols_to_drop)

    # reanme columns

    df = df \
        .withColumnRenamed("Date", "date") \
        .withColumnRenamed("Service", "service") \
        .withColumnRenamed("Gare de départ", "gare_depart") \
        .withColumnRenamed("Gare d'arrivée", "gare_arrivee") \
        .withColumnRenamed("Durée moyenne du trajet", "duree_moy_min") \
        .withColumnRenamed("Nombre de circulations prévues", "nb_trains_prevus") \
        .withColumnRenamed("Nombre de trains annulés", "nb_annules") \
        .withColumnRenamed("Nombre de trains en retard au départ", "nb_retard_depart") \
        .withColumnRenamed("Retard moyen des trains en retard au départ", "retard_moy_depart") \
        .withColumnRenamed("Retard moyen de tous les trains au départ", "retard_moy_tous_depart") \
        .withColumnRenamed("Nombre de trains en retard à l'arrivée", "nb_retard_arrivee") \
        .withColumnRenamed("Retard moyen des trains en retard à l'arrivée", "retard_moy_arrivee") \
        .withColumnRenamed("Retard moyen de tous les trains à l'arrivée", "retard_moy_tous_arrivee") \
        .withColumnRenamed("Nombre trains en retard > 15min", "nb_retard_15min") \
        .withColumnRenamed("Retard moyen trains en retard > 15 (si liaison concurrencée par vol)", "retard_moy_15min") \
        .withColumnRenamed("Nombre trains en retard > 30min", "nb_retard_30min") \
        .withColumnRenamed("Nombre trains en retard > 60min", "nb_retard_60min") \
        .withColumnRenamed("Prct retard pour causes externes", "pct_cause_externe") \
        .withColumnRenamed("Prct retard pour cause infrastructure", "pct_cause_infra") \
        .withColumnRenamed("Prct retard pour cause gestion trafic", "pct_cause_trafic") \
        .withColumnRenamed("Prct retard pour cause matériel roulant", "pct_cause_materiel") \
        .withColumnRenamed("Prct retard pour cause gestion en gare et réutilisation de matériel", "pct_cause_gare") \
        .withColumnRenamed("Prct retard pour cause prise en compte voyageurs (affluence, gestions PSH, correspondances)", "pct_cause_voyageurs")
    
    # typage 
    int_cols = ["nb_trains_prevus", "nb_annules", "nb_retard_depart",
                "nb_retard_arrivee", "nb_retard_15min", "nb_retard_30min",
                "nb_retard_60min", "duree_moy_min"]

    float_cols = ["retard_moy_depart", "retard_moy_tous_depart", "retard_moy_arrivee",
                  "retard_moy_tous_arrivee", "retard_moy_15min", "pct_cause_externe",
                  "pct_cause_infra", "pct_cause_trafic", "pct_cause_materiel",
                  "pct_cause_gare", "pct_cause_voyageurs"]
    
    for col in int_cols:
        df = df.withColumn(col, f.col(col).cast(IntegerType()))

    for col in float_cols:
        df = df.withColumn(col, f.col(col).cast(IntegerType()))



    # filtrer les lignes avec une vraie date (format yyyy-MM)
    df = df.filter(f.col("date").rlike("^\d{4}-\d{2}$"))

    # date
    df = df.withColumn("date_parsed", f.to_date("date", "yyyy-MM")) \
       .withColumn("annee", f.year("date_parsed")) \
       .withColumn("mois", f.month("date_parsed"))
    

    df = df.withColumn("est_hiver", f.when(f.col("mois").isin([12, 1, 2]), 1).otherwise(0)) \
        .withColumn("est_ete", f.when(f.col("mois").isin([6, 7, 8]), 1).otherwise(0)) \
        .withColumn("taux_retard_arrivee",
            f.round(f.col("nb_retard_arrivee") / f.col("nb_trains_prevus") * 100, 2)) \
        .withColumn("taux_annulation",
            f.round(f.col("nb_annules") / f.col("nb_trains_prevus") * 100, 2)) \
        .withColumn("cause_principale",
            f.greatest("pct_cause_externe", "pct_cause_infra",
                        "pct_cause_trafic", "pct_cause_materiel",
                        "pct_cause_gare", "pct_cause_voyageurs"))
    
    print("******************************************************")
    # Compter les doublons sur toutes les colonnes
    # total = df.count()
    # sans_doublons = df.dropDuplicates().count()
    # nb_doublons = total - sans_doublons

    # print(f"Total lignes     : {total}")
    # print(f"Sans doublons    : {sans_doublons}")
    # print(f"Doublons trouvés : {nb_doublons}")

    # # Tester sur date + gare_depart + gare_arrivee
    # df.groupBy("date", "gare_depart", "gare_arrivee") \
    # .count() \
    # .filter(f.col("count") > 1) \
    # .show(10)

    # # Tester sur date + service
    # df.groupBy("date", "service") \
    # .count() \
    # .filter(f.col("count") > 1) \
    # .show(10)

    # df.groupBy("date", "gare_depart", "gare_arrivee") \
    #     .count() \
    #     .filter(f.col("count") > 1) \
    #     .show(10)
    
    # df.groupBy("date", "gare_depart", "gare_arrivee", "service") \
    #     .count() \
    #     .filter(f.col("count") > 1) \
    #     .show(10)

    print("*************************************************")
    # supprimer les ddoublons
    df = df.dropDuplicates(["date", "gare_depart", "gare_arrivee", "service"])

    return df

def compute_kpis(df):
    return df.groupBy("annee", "mois", "service").agg(
        f.round(f.avg("taux_retard_arrivee"), 2).alias("taux_retard_moyen"),
        f.round(f.avg("retard_moy_arrivee"), 2).alias("retard_moy_minutes"),
        f.sum("nb_trains_prevus").alias("total_trains"),
        f.sum("nb_retard_60min").alias("total_retard_60min"),
        f.round(f.avg("pct_cause_externe"), 2).alias("pct_cause_externe"),
        f.round(f.avg("pct_cause_infra"), 2).alias("pct_cause_infra"),
        f.round(f.avg("pct_cause_trafic"), 2).alias("pct_cause_trafic"),
        f.round(f.avg("pct_cause_materiel"), 2).alias("pct_cause_materiel"),
    ).orderBy("annee", "mois")

def save_to_postgres(df):
    df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres_sncf:5432/sncf_data") \
        .option("dbtable", "kpis_tgv") \
        .option("user", "sncf") \
        .option("password", "sncf123") \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()
    print("✅ KPIs chargés dans PostgreSQL")

def main():
    print("init spark")
    spark = create_spark_session()
    print("Chargement des données brutes...")
    raw_df = load_raw_data(spark, "/opt/data/raw/regularite-mensuelle-tgv-aqst.csv")
    print(f"{raw_df.count()} lignes chargées, {len(raw_df.columns)} colonnes")

    print("Nettoyage...")
    clean_df = clean_data(raw_df)
    print(f"   {clean_df.count()} lignes après nettoyage, {len(clean_df.columns)} colonnes")

    print("Calcul des KPIs...")
    kpis_df = compute_kpis(clean_df)

    print("💾 Sauvegarde en Parquet...")
    clean_df.write.mode("overwrite") \
            .partitionBy("annee", "mois") \
            .parquet("/opt/data/processed/tgv_clean")

    kpis_df.write.mode("overwrite") \
           .parquet("/opt/data/processed/tgv_kpis")

    print(f"✅ Done ! KPIs : {kpis_df.count()} lignes")
    kpis_df.show(10)
    print("Chargement dans PostgreSQL...")
    save_to_postgres(kpis_df)
    spark.stop()

    


if __name__ == "__main__":
    main()