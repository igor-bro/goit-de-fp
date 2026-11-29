from pathlib import Path

ROOT = Path(__file__).resolve().parent
LANDING = ROOT / "data" / "landing"
BRONZE = ROOT / "bronze"
SILVER = ROOT / "silver"
GOLD = ROOT / "gold"
JAR = ROOT / "jars" / "mysql-connector-j-8.0.32.jar"

TABLES = ("athlete_bio", "athlete_event_results")
FTP_URL = "https://ftp.goit.study/neoversity/"

BIO_COLUMNS = (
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
EVENT_COLUMNS = (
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
TABLE_COLUMNS = {
    "athlete_bio": BIO_COLUMNS,
    "athlete_event_results": EVENT_COLUMNS,
}
