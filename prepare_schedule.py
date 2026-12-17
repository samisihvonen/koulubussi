import app
from pathlib import Path
import shutil
count = app.download_gtfs()
shutil.copy2(app.DB, Path(__file__).resolve().parent / "seed.sqlite3")
print(f"Prepared {count} departures for startup")
