# TikTok Dataset Maintenance – Inline Scripts

This file contains a set of inline scripts (Python and shell) for checking, cleaning, and fixing TikTok datasets (`videos_dataset.csv` + `videos/` directory).  
Each block is self-contained and runnable directly from the terminal.

---

## 1. CSV ↔ Videos sync report
Compares `video_id` entries in `videos_dataset.csv` with actual `.mp4` names in `videos/`.  
Finds missing (`NONSYNCED`) and extra (`ORPHAN`) files.

```python
# Inline script to compare video_id values in videos_dataset.csv with actual .mp4 files in videos/, listing missing and orphan entries.
python3 - <<'PY'
import os, pandas as pd
from pathlib import Path

CSV_PATH = "videos_dataset.csv"
VIDEOS_DIR = "videos"

df = pd.read_csv(CSV_PATH, dtype=str, usecols=lambda c: c == "video_id" or True)

csv_ids = set(df["video_id"].dropna().astype(str))

actual_ids = set()
for f in os.listdir(VIDEOS_DIR):
    if f.endswith(".mp4"):
        actual_ids.add(Path(f).stem)

nonsynced_ids = sorted(csv_ids - actual_ids)
orphan_files  = sorted(actual_ids - csv_ids)

print("=== NONSYNCED VIDEO_IDS (missing mp4 files) ===")
print(f"count: {len(nonsynced_ids)}")
for vid in nonsynced_ids:
    print(vid)

print("\n=== ORPHAN FILES (mp4 present but not in CSV) ===")
print(f"count: {len(orphan_files)}")
for vid in orphan_files:
    print(f"{vid}.mp4")
PY
```

---

## 2. Detect duplicate `video_id`s
Shows total vs. unique counts and lists duplicate IDs.

```python
# Inline script to analyze videos_dataset.csv, reporting total vs unique video_id counts and listing duplicate IDs.
python3 - <<'PY'
import pandas as pd
CSV_PATH = "videos_dataset.csv"

df = pd.read_csv(CSV_PATH, dtype=str)

total  = len(df)
unique = df["video_id"].nunique()

print(f"Total rows in CSV: {total}")
print(f"Unique video_ids: {unique}")
print(f"Duplicate count: {total - unique}")

dupes = df[df.duplicated("video_id", keep=False)].sort_values("video_id")
print("\n=== DUPLICATE VIDEO_IDS ===")
for vid in dupes["video_id"].unique():
    print(vid)
PY
```

---

## 3. Find empty or invalid `.mp4` files
Flags zero-byte or non-MP4 files.

```bash
# Inline shell script to scan videos/ for empty or invalid .mp4 files, report corrupted ones, and print the total count.
count=0
for f in videos/*.mp4; do
    if [ ! -s "$f" ]; then
        echo "❌ Empty file: $f"
        count=$((count+1))
        continue
    fi
    if ! file "$f" | grep -qE "ISO Media|MP4"; then
        echo "❌ Corrupted (not MP4/ISO): $f"
        count=$((count+1))
        continue
    fi
done
echo "Total bad videos: $count"
```

---

## 4. Re-download corrupted HTML “mp4”s
Detects `.mp4` files that are actually HTML pages and re-downloads them correctly with `yt-dlp` into `fixed_videos/`.

```python
# Inline script to detect corrupted TikTok .mp4 files in videos/ (saved as HTML), re-download them with yt-dlp, and save fixed copies in fixed_videos/.
python3 - <<'PY'
import os, subprocess, shlex

SOURCE_DIR = "videos"
TARGET_DIR = "fixed_videos"
os.makedirs(TARGET_DIR, exist_ok=True)

bad_ids = []

for fname in os.listdir(SOURCE_DIR):
    if not fname.endswith(".mp4"):
        continue
    path = os.path.join(SOURCE_DIR, fname)
    with open(path, "rb") as f:
        head = f.read(256).lower()
        if b"<html" in head or b"<!doctype html" in head:
            vid = os.path.splitext(fname)[0]
            bad_ids.append(vid)
            print(f"❌ Corrupted: {vid}")

            url = f"https://www.tiktok.com/@tiktok/video/{vid}"
            out_template = os.path.join(TARGET_DIR, "%(id)s.%(ext)s")
            cmd = ["yt-dlp", "-o", out_template, url]

            print("→", " ".join(shlex.quote(c) for c in cmd))
            subprocess.run(cmd)

print(f"\nTotal corrupted videos re-downloaded: {len(bad_ids)}")
PY
```
