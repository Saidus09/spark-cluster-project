"""Download the public Kaggle dataset and safely extract its CSV."""
import argparse
import shutil
import urllib.request
from pathlib import Path
from zipfile import ZipFile

DATA_URL = "https://www.kaggle.com/api/v1/datasets/download/nagasai524/nyc-taxi-trip-records-from-jan-2023-to-jun-2023"
CSV_NAME = "nyc_yellow_taxi_trip_records_from_Jan_to_Aug_2023.csv"
DATA_DIR = Path(__file__).resolve().parents[1] / "data"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="Use a previously downloaded Kaggle ZIP")
    args = parser.parse_args()
    DATA_DIR.mkdir(exist_ok=True)
    target = DATA_DIR / CSV_NAME
    if target.exists() and target.stat().st_size > 0:
        print(f"Dataset already extracted: {target}")
        return
    archive = args.archive or DATA_DIR / "nyc-taxi-kaggle.zip"
    if not archive.exists():
        temporary = archive.with_suffix(".zip.part")
        with urllib.request.urlopen(DATA_URL, timeout=120) as response, temporary.open("wb") as file:
            shutil.copyfileobj(response, file, length=1024 * 1024)
        temporary.replace(archive)
    with ZipFile(archive) as source:
        matching = [member for member in source.infolist() if Path(member.filename).name == CSV_NAME]
        if len(matching) != 1:
            raise ValueError(f"Expected a single {CSV_NAME} in the archive")
        temporary = target.with_suffix(".csv.part")
        with source.open(matching[0]) as src, temporary.open("wb") as dst:
            shutil.copyfileobj(src, dst, length=1024 * 1024)
        temporary.replace(target)
    print(f"Extracted {target.name} ({target.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
