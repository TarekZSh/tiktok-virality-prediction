#!/usr/bin/env python3
import asyncio
import os
import csv
from datetime import datetime, timezone
from contextlib import suppress
from TikTokApi import TikTokApi

# ================== Config ==================
ms_token      = os.environ.get("ms_token", "YOUR_MS_TOKEN_HERE")
DOWNLOAD_DIR  = os.environ.get("DOWNLOAD_DIR", "videos")
DATA_CSV_PATH = os.environ.get("DATA_CSV_PATH", "data/videos_dataset.csv")

COUNT         = int(os.environ.get("COUNT", "10000"))
PAGE_SIZE     = int(os.environ.get("PAGE_SIZE", "20"))
MAX_LOOPS     = int(os.environ.get("MAX_LOOPS", "999999"))

TIKTOK_BROWSER = "chromium"
HEADLESS       = True

SEEN_IDS_PATH = os.environ.get("SEEN_IDS_PATH", "data/.seen_ids.txt")

# ================== Helpers ==================
def _to_iso(ts):
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat()
    except Exception:
        return None

def _extract_hashtags(data):
    tags = []
    for item in (data.get("textExtra") or []):
        name = item.get("hashtagName")
        if name:
            tags.append("#" + name)
    if not tags:
        desc = data.get("desc") or ""
        tags = [w for w in desc.split() if w.startswith("#")]
    return list(dict.fromkeys(tags))

def _load_existing_ids():
    existing = set()
    if os.path.exists(SEEN_IDS_PATH):
        with suppress(Exception):
            with open(SEEN_IDS_PATH, "r", encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        existing.add(line.strip())
    if os.path.isdir(DOWNLOAD_DIR):
        for fn in os.listdir(DOWNLOAD_DIR):
            if fn.lower().endswith(".mp4"):
                existing.add(os.path.splitext(fn)[0])
    if os.path.exists(DATA_CSV_PATH):
        with suppress(Exception):
            with open(DATA_CSV_PATH, "r", encoding="utf-8", newline="") as f:
                r = csv.reader(f)
                _ = next(r, None)
                for row in r:
                    if row:
                        existing.add(row[0])  # video_id is first column
    return existing

def _append_seen(batch_ids):
    if not batch_ids:
        return
    with suppress(Exception):
        with open(SEEN_IDS_PATH, "a", encoding="utf-8") as f:
            for vid in batch_ids:
                f.write(vid + "\n")

# ---- uint64 normalization & unwrap helpers ----
U32 = 1 << 32
U64 = 1 << 64

def _to_uint64(n, unwrap32=True):
    """
    Convert counters to uint64.
    - if unwrap32 and n < 0, assume 32-bit signed wrap and add 2^32
    - clamp to [0, 2^64-1]
    - return None when not parseable
    """
    try:
        v = int(n)
    except Exception:
        return None
    if unwrap32 and v < 0:
        v += U32
    if v < 0:
        return None
    return v % U64

def _unwrap_many(d, keys):
    """Unwrap and normalize multiple integer counters in-place to uint64."""
    if not isinstance(d, dict):
        return d
    for k in keys:
        if k in d and d[k] is not None:
            d[k] = _to_uint64(d[k])
    return d

def _s(x):
    """Stringify for CSV: None -> '', ints/floats -> plain str (no sci for ints)."""
    if x is None:
        return ""
    if isinstance(x, int):
        return str(x)
    if isinstance(x, float):
        # keep as default float string (avg)
        return str(x)
    return str(x)

async def _new_session(api):
    await api.create_sessions(
        ms_tokens=[ms_token],
        num_sessions=1,
        sleep_after=1.5,
        browser=TIKTOK_BROWSER,
        headless=HEADLESS
    )

# ================== Main ==================
async def trending_videos():
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)

    is_new_csv = not os.path.exists(DATA_CSV_PATH)
    csv_file = open(DATA_CSV_PATH, "a", newline="", encoding="utf-8")
    csv_writer = csv.writer(csv_file)
    if is_new_csv:
        csv_writer.writerow([
            "video_id","watch_url","username",
            "creator_followers","creator_video_count","creator_total_likes","avg_likes_per_video",
            "create_time_iso","video_duration_sec","hashtags",
            "caption","play_count","like_count","comment_count","share_count","download_path"
        ])

    seen_ids = _load_existing_ids()
    to_flush = []
    downloaded_count = 0
    loops = 0

    async with TikTokApi() as api:
        await _new_session(api)

        while downloaded_count < COUNT and loops < MAX_LOOPS:
            loops += 1
            need = COUNT - downloaded_count
            page_target = min(PAGE_SIZE, need)

            print(f"\n=== Page {loops} (need {need} more; requesting {page_target}) ===")

            try:
                videos = []
                async for video in api.trending.videos(count=page_target):
                    videos.append(video)

                # Oldest first (prefer older vids to avoid duplicates)
                def _ct(v):
                    d = v.as_dict or {}
                    return int(d.get("createTime") or 0)
                videos.sort(key=_ct)

                for video in videos:
                    if downloaded_count >= COUNT:
                        break
                    try:
                        data = video.as_dict or {}

                        # --- strict id/username/url & duration checks
                        vid = str((data.get("id") or "")).strip()
                        author = data.get("author") or {}
                        username = str((author.get("uniqueId") or "")).strip()
                        if not vid or not username:
                            continue
                        watch_url = f"https://www.tiktok.com/@{username}/video/{vid}"
                        if not watch_url.startswith("http"):
                            continue
                        video_obj = data.get("video") or {}
                        if not video_obj.get("duration"):
                            # likely LIVE/ad/invalid
                            continue
                        # --- /strict checks

                        # De-dup
                        if vid in seen_ids:
                            continue

                        # Pull full info using URL (enrichment)
                        t = api.video(url=watch_url)
                        try:
                            await t.info()
                            data = t.as_dict or data  # prefer enriched
                        except Exception as e:
                            msg = str(e)
                            if "206" in msg or "empty response" in msg or "Invalid URL" in msg:
                                continue
                            raise

                        # ===== Unwrap & normalize all relevant counters to uint64 =====
                        author_stats = (data.get("authorStats") or {})
                        stats        = (data.get("stats") or {})

                        # author stats
                        _unwrap_many(author_stats, ["followerCount", "followingCount", "videoCount", "heartCount"])
                        # video stats (diggCount vs likeCount both possible)
                        _unwrap_many(stats, ["playCount", "diggCount", "likeCount", "commentCount", "shareCount", "collectCount", "saveCount", "favoriteCount"])

                        creator_followers   = author_stats.get("followerCount")
                        creator_video_count = author_stats.get("videoCount")
                        creator_total_likes = author_stats.get("heartCount")

                        # normalize like_count field
                        like_count = stats.get("likeCount")
                        if like_count is None:
                            like_count = stats.get("diggCount")

                        play_count    = stats.get("playCount")
                        comment_count = stats.get("commentCount")
                        share_count   = stats.get("shareCount")

                        # video duration as uint64 too
                        duration_u64 = _to_uint64((video_obj.get("duration") or 0), unwrap32=False)

                        # Compute average (float) only with valid denominators
                        avg_likes = None
                        if isinstance(creator_total_likes, int) and isinstance(creator_video_count, int) and creator_video_count > 0:
                            avg_likes = creator_total_likes / creator_video_count
                        # ============================================================

                        create_time_iso = _to_iso(data.get("createTime"))
                        caption   = data.get("desc") or ""
                        hashtags  = _extract_hashtags(data)

                        out_path = os.path.join(DOWNLOAD_DIR, f"{vid}.mp4")
                        if os.path.exists(out_path):
                            seen_ids.add(vid)
                            continue

                        # Download bytes
                        video_bytes = await t.bytes()
                        with open(out_path, "wb") as f:
                            f.write(video_bytes)

                        # Write CSV row (clean strings)
                        csv_writer.writerow([
                            _s(vid), _s(watch_url), _s(username),
                            _s(creator_followers), _s(creator_video_count), _s(creator_total_likes), _s(avg_likes),
                            _s(create_time_iso), _s(duration_u64),
                            _s(" ".join(hashtags)), _s(caption),
                            _s(play_count), _s(like_count), _s(comment_count), _s(share_count),
                            _s(out_path)
                        ])
                        csv_file.flush()

                        downloaded_count += 1
                        seen_ids.add(vid)
                        to_flush.append(vid)
                        if len(to_flush) >= 500:
                            _append_seen(to_flush)
                            to_flush.clear()

                        print(f"   ✓ saved {downloaded_count}/{COUNT}")

                    except Exception:
                        # quiet-skip item-level errors
                        continue

            except Exception as e:
                print(f"⚠️ Page error: {e} — refreshing session…")
                await _new_session(api)
                continue

    csv_file.close()
    if to_flush:
        _append_seen(to_flush)

    print(f"\n✅ Done. {downloaded_count}/{COUNT} new videos saved."
          f"\n  • CSV: {DATA_CSV_PATH}"
          f"\n  • Videos: {DOWNLOAD_DIR}/"
          f"\n  • Seen cache: {SEEN_IDS_PATH}")

if __name__ == "__main__":
    asyncio.run(trending_videos())
