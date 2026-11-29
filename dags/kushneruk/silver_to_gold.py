import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def main():
    import os

    if not os.environ.get("SPARK_ENV_LOADED"):
        os.environ["PYSPARK_SUBMIT_ARGS"] = "--driver-memory 2g pyspark-shell"
    import bootstrap_spark

    bootstrap_spark.prepare()
    from pyspark.sql.functions import avg, col, current_timestamp, round as spark_round, when

    from guards import publish_parquet, require_columns, require_path, require_rows
    from layout import GOLD, SILVER

    spark = bootstrap_spark.session("KushnerukSilverToGold")
    try:
        # Етап 3. Читання silver/athlete_bio і silver/athlete_event_results.
        require_path(SILVER / "athlete_bio", "silver/athlete_bio")
        require_path(SILVER / "athlete_event_results", "silver/athlete_event_results")
        bio = spark.read.parquet(str(SILVER / "athlete_bio"))
        events = spark.read.parquet(str(SILVER / "athlete_event_results"))
        require_columns(bio, ("athlete_id", "sex", "height", "weight"), "silver/athlete_bio")
        require_columns(
            events,
            ("athlete_id", "sport", "medal", "country_noc"),
            "silver/athlete_event_results",
        )

        # Зріст і вага мають бути числовими до розрахунку середнього.
        bio = (
            bio.withColumn("height", col("height").cast("double"))
            .withColumn("weight", col("weight").cast("double"))
            .filter(
                col("athlete_id").isNotNull()
                & col("height").isNotNull()
                & col("weight").isNotNull()
            )
            .dropDuplicates(["athlete_id"])
            .select(
                col("athlete_id").cast("int").alias("athlete_id"),
                "sex",
                "height",
                "weight",
            )
        )
        events = events.select(
            col("athlete_id").cast("int").alias("athlete_id"),
            "sport",
            when(col("medal").isNull() | (col("medal") == ""), "nan")
            .otherwise(col("medal"))
            .alias("medal"),
            "country_noc",
        )

        joined = events.join(bio, "athlete_id", "inner")
        df = (
            joined.groupBy("sport", "medal", "sex", "country_noc")
            .agg(
                spark_round(avg("height"), 2).alias("avg_height"),
                spark_round(avg("weight"), 2).alias("avg_weight"),
            )
            .withColumn("timestamp", current_timestamp())
        ).cache()
        require_columns(
            df,
            ("sport", "medal", "sex", "country_noc", "avg_height", "avg_weight", "timestamp"),
            "gold/avg_stats",
        )
        require_rows(df, "gold/avg_stats")
        # Етап 3. Запис агрегату в gold/avg_stats.
        publish_parquet(df, GOLD / "avg_stats")
        print("gold/avg_stats", flush=True)
        spark.read.parquet(str(GOLD / "avg_stats")).show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
