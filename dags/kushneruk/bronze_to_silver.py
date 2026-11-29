import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def clean_text(text):
    if text is None:
        return None
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', "", str(text))


def main():
    import os

    if not os.environ.get("SPARK_ENV_LOADED"):
        os.environ["PYSPARK_SUBMIT_ARGS"] = "--driver-memory 2g pyspark-shell"
    import bootstrap_spark

    bootstrap_spark.prepare()
    from pyspark.sql.functions import col, udf
    from pyspark.sql.types import StringType

    from guards import publish_parquet, require_columns, require_path, require_rows
    from layout import BRONZE, SILVER, TABLE_COLUMNS, TABLES

    # Етап 2. Чистка текстових колонок і дедублікація, запис у silver/{table}.
    clean_text_udf = udf(clean_text, StringType())
    spark = bootstrap_spark.session("KushnerukBronzeToSilver")
    try:
        for table in TABLES:
            require_path(BRONZE / table, f"bronze/{table}")
            df = spark.read.parquet(str(BRONZE / table))
            require_columns(df, TABLE_COLUMNS[table], f"bronze/{table}")
            for field in df.schema.fields:
                if isinstance(field.dataType, StringType):
                    df = df.withColumn(field.name, clean_text_udf(col(field.name)))
            df = df.distinct().cache()
            require_columns(df, TABLE_COLUMNS[table], f"silver/{table}")
            require_rows(df, f"silver/{table}")
            publish_parquet(df, SILVER / table)
            print(f"silver/{table}", flush=True)
            spark.read.parquet(str(SILVER / table)).show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
