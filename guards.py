import csv
import hashlib
import json
import shutil
from pathlib import Path


def file_sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def reject_html(path):
    """Сторінка помилки з FTP не повинна пройти як CSV."""
    head = Path(path).read_bytes()[:300].lstrip().lower()
    if head.startswith(b"<") or b"<html" in head or b"<!doctype" in head:
        raise ValueError(f"{Path(path).name}: відповідь схожа на HTML, а не на CSV")


def validate_csv(path, columns):
    """Заголовок має збігатися зі списком колонок, включно з порядком."""
    path = Path(path)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        header = next(csv.reader(stream), [])
    expected = list(columns)
    missing = sorted(set(expected) - set(header))
    if missing:
        raise ValueError(
            f"{path.name}: missing required columns {missing}; header={header}"
        )
    if header != expected:
        raise ValueError(
            f"{path.name}: unexpected column order/extra columns; header={header}"
        )


def require_columns(df, columns, label):
    missing = [name for name in columns if name not in df.columns]
    if missing:
        raise SystemExit(
            f"{label}: missing required columns {missing}; header={df.columns}"
        )


def require_rows(df, label):
    count = df.count()
    if count == 0:
        raise SystemExit(f"{label}: порожній набір, запис скасовано")
    print(f"{label}: рядків {count}", flush=True)
    return count


def require_path(path, label):
    path = Path(path)
    if not path.exists():
        raise SystemExit(f"{label}: немає {path}. Спочатку запустіть попередній крок.")
    return path


def accept_landing(staging, landing, manifest):
    """Публікує landing лише коли обидва файли перевірені.

    Уже підписана тека з іншими байтами не замінюється.
    """
    staging = Path(staging)
    landing = Path(landing)
    text = json.dumps(manifest, ensure_ascii=False, indent=2) + "\n"
    if landing.exists():
        if not _same_signature(landing, manifest):
            raise ValueError(
                "Refusing to replace immutable landing input: "
                "data/landing уже містить інший підпис. "
                "Щоб свідомо замінити вхід, видаліть теку data/landing і запустіть крок знову."
            )
        (landing / "manifest.json").write_text(text, encoding="utf-8")
        print("Landing підпис збігається, файли не замінюю", flush=True)
        return
    (staging / "manifest.json").write_text(text, encoding="utf-8")
    landing.parent.mkdir(parents=True, exist_ok=True)
    staging.rename(landing)
    print(f"Опубліковано {landing}", flush=True)


def _same_signature(landing, manifest):
    prior_path = landing / "manifest.json"
    if prior_path.exists():
        prior = json.loads(prior_path.read_text(encoding="utf-8"))
        if prior.get("source") != manifest.get("source"):
            return False
        for name, details in manifest["files"].items():
            old = prior.get("files", {}).get(name)
            if not old or old.get("sha256") != details["sha256"]:
                return False
        return True
    for name, details in manifest["files"].items():
        current = landing / name
        if not current.exists() or file_sha256(current) != details["sha256"]:
            return False
    return True


def publish_parquet(df, final):
    """Пише parquet у тимчасову теку і підміняє цільову лише після успішного запису."""
    final = Path(final)
    tmp = final.parent / f".{final.name}.tmp"
    bak = final.parent / f".{final.name}.bak"
    final.parent.mkdir(parents=True, exist_ok=True)
    if tmp.exists():
        shutil.rmtree(tmp)
    df.write.mode("overwrite").parquet(str(tmp))
    if bak.exists():
        shutil.rmtree(bak)
    if final.exists():
        final.rename(bak)
    try:
        tmp.rename(final)
    except Exception:
        if bak.exists() and not final.exists():
            bak.rename(final)
        raise
    if bak.exists():
        shutil.rmtree(bak)
