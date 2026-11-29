import csv
import os
import sys
import urllib.request

import pymysql

URL = "https://ftp.goit.study/neoversity/"
HOST = os.environ["MYSQL_HOST"]
PORT = int(os.environ.get("MYSQL_PORT", "3306"))
USER = os.environ["MYSQL_USER"]
PASSWORD = os.environ["MYSQL_PASSWORD"]
DATABASE = os.environ.get("MYSQL_DATABASE", "olympic_dataset")

BIO = (
    "athlete_id",
    "name",
    "sex",
    "born",
    "height",
    "weight",
    "country",
    "country_noc",
    "description",
    "special_notes",
)
EVENTS = (
    "edition",
    "edition_id",
    "country_noc",
    "sport",
    "event",
    "result_id",
    "athlete",
    "athlete_id",
    "pos",
    "medal",
    "isTeamSport",
)


def connect():
    return pymysql.connect(
        host=HOST,
        port=PORT,
        user=USER,
        password=PASSWORD,
        database=DATABASE,
        charset="utf8mb4",
        autocommit=False,
        local_infile=True,
    )


def as_int(value):
    value = (value or "").strip()
    if not value:
        return None
    try:
        return int(float(value))
    except ValueError:
        return None


def download(name, target):
    url = URL + name
    print(f"Downloading {url}", flush=True)
    urllib.request.urlretrieve(url, target)
    print(f"Saved {target}", flush=True)


def load_table(cur, table, path, columns, int_columns):
    placeholders = ", ".join(["%s"] * len(columns))
    names = ", ".join(columns)
    sql = f"INSERT INTO {table} ({names}) VALUES ({placeholders})"
    batch = []
    inserted = 0
    with open(path, encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        missing = [name for name in columns if name not in (reader.fieldnames or [])]
        if missing:
            raise SystemExit(f"{table}: missing columns {missing}")
        for row in reader:
            values = []
            for name in columns:
                raw = row.get(name)
                if name in int_columns:
                    values.append(as_int(raw))
                else:
                    values.append(raw if raw not in ("", None) else None)
            batch.append(values)
            if len(batch) >= 2000:
                cur.executemany(sql, batch)
                inserted += len(batch)
                batch.clear()
                if inserted % 50000 == 0:
                    print(f"{table}: {inserted}", flush=True)
    if batch:
        cur.executemany(sql, batch)
        inserted += len(batch)
    print(f"{table}: inserted {inserted}", flush=True)


def main():
    bio_path = "/tmp/athlete_bio.csv"
    events_path = "/tmp/athlete_event_results.csv"
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS athlete_bio (
                    athlete_id INT NULL,
                    name TEXT NULL,
                    sex TEXT NULL,
                    born TEXT NULL,
                    height TEXT NULL,
                    weight TEXT NULL,
                    country TEXT NULL,
                    country_noc TEXT NULL,
                    description TEXT NULL,
                    special_notes TEXT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS athlete_event_results (
                    edition TEXT NULL,
                    edition_id INT NULL,
                    country_noc TEXT NULL,
                    sport TEXT NULL,
                    event TEXT NULL,
                    result_id BIGINT NULL,
                    athlete TEXT NULL,
                    athlete_id INT NULL,
                    pos TEXT NULL,
                    medal TEXT NULL,
                    isTeamSport TEXT NULL
                )
                """
            )
            cur.execute("SELECT COUNT(*) FROM athlete_bio")
            bio_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM athlete_event_results")
            events_count = cur.fetchone()[0]
        conn.commit()
        if bio_count and events_count:
            print(
                f"Таблиці вже заповнені: athlete_bio={bio_count}, "
                f"athlete_event_results={events_count}",
                flush=True,
            )
            return
        download("athlete_bio.csv", bio_path)
        download("athlete_event_results.csv", events_path)
        with conn.cursor() as cur:
            if not bio_count:
                load_table(cur, "athlete_bio", bio_path, BIO, {"athlete_id"})
            if not events_count:
                load_table(
                    cur,
                    "athlete_event_results",
                    events_path,
                    EVENTS,
                    {"edition_id", "result_id", "athlete_id"},
                )
        conn.commit()
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(exc, file=sys.stderr)
        raise
