import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def download_data(local_file_path):
    # Етап 1. Завантаження CSV з FTP в оригінальному форматі.
    import requests

    url = "https://ftp.goit.study/neoversity/"
    downloading_url = url + local_file_path + ".csv"
    print(f"Downloading from {downloading_url}", flush=True)
    response = requests.get(downloading_url, timeout=180)
    if response.status_code == 200:
        with open(local_file_path + ".csv", "wb") as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {local_file_path}", flush=True)
    else:
        raise SystemExit(f"Failed to download the file. Status code: {response.status_code}")


def _strip_bom(df):
    for name in df.columns:
        if name.startswith("\ufeff"):
            df = df.withColumnRenamed(name, name.replace("\ufeff", ""))
    return df


def main():
    import os
    import shutil

    if not os.environ.get("SPARK_ENV_LOADED"):
        os.environ["PYSPARK_SUBMIT_ARGS"] = "--driver-memory 2g pyspark-shell"
    import bootstrap_spark

    bootstrap_spark.prepare()
    from guards import (
        accept_landing,
        file_sha256,
        publish_parquet,
        reject_html,
        require_columns,
        require_rows,
        validate_csv,
    )
    from layout import BRONZE, FTP_URL, LANDING, TABLE_COLUMNS, TABLES

    # Етап 1. Обидва CSV мають пройти перевірку заголовка до публікації landing.
    staging = LANDING.parent / "landing_staging"
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)
    try:
        saved = os.getcwd()
        os.chdir(staging)
        try:
            for table in TABLES:
                download_data(table)
        finally:
            os.chdir(saved)

        files = {}
        for table in TABLES:
            path = staging / f"{table}.csv"
            reject_html(path)
            validate_csv(path, TABLE_COLUMNS[table])
            digest = file_sha256(path)
            files[path.name] = {"sha256": digest, "bytes": path.stat().st_size}
            print(f"{path.name}: bytes={files[path.name]['bytes']} sha256={digest}", flush=True)
        accept_landing(staging, LANDING, {"source": FTP_URL, "files": files})
    finally:
        if staging.exists():
            shutil.rmtree(staging)

    spark = bootstrap_spark.session("KushnerukLandingToBronze")
    try:
        for table in TABLES:
            df = _strip_bom(
                spark.read.option("header", True)
                .option("escape", '"')
                .csv(str(LANDING / f"{table}.csv"))
            ).cache()
            require_columns(df, TABLE_COLUMNS[table], f"bronze/{table}")
            require_rows(df, f"bronze/{table}")
            # Етап 1. Збереження прочитаного CSV у parquet, тека bronze/{table}.
            publish_parquet(df, BRONZE / table)
            print(f"bronze/{table}", flush=True)
            spark.read.parquet(str(BRONZE / table)).show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
