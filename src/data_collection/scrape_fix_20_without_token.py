#!/usr/bin/env python3
import asyncio, argparse, os, shutil, re
from contextlib import suppress
import pandas as pd

from playwright.async_api import async_playwright, TimeoutError as PWTimeout

U32 = 1 << 32
U64 = 1 << 64

TARGET_IDS = {
    "7523647935788190998","7550357705232321814","7552319522443709716","7545213539451931934",
    "7544471317018463518","7544113797141728542","7545584121171463455","7544842032141880606",
    "7545702930188422413","7536252488899513622","7552887637363674390","7552265145372708126",
    "7547439655399066910","7548247865705942280","7537294677339327766","7531841561655610637",
    "7548300686522387725","7547810754842332446","7554337570235239702","7529682521433459989",
    "7529601822810475783","7546697412484599070","7551471018808724758",
}

# ---------- helpers ----------
def to_uint64(n, unwrap32=True):
    try:
        v = int(str(n).strip())
    except Exception:
        return None
    if unwrap32 and v < 0:
        v += U32
    if v < 0:
        return None
    return v % U64

_SUFFIX_RX = re.compile(r"^\s*([0-9.,]+)\s*([KMB])?\s*$", re.IGNORECASE)

def parse_count(text: str):
    """
    Convert TikTok's compact counters (e.g., '1.2M', '3,456') to int.
    Returns None if not parseable.
    """
    if not text:
        return None
    t = text.strip()
    m = _SUFFIX_RX.match(t)
    if not m:
        # Some locales show like '1.2M likes'; try to extract the first token
        t = t.split()[0]
        m = _SUFFIX_RX.match(t)
        if not m:
            return None
    num, suf = m.groups()
    num = num.replace(",", "").replace(".", ".")
    try:
        base = float(num)
    except Exception:
        return None
    mult = 1
    if suf:
        s = suf.upper()
        if s == "K": mult = 1_000
        elif s == "M": mult = 1_000_000
        elif s == "B": mult = 1_000_000_000
    val = int(base * mult)
    return to_uint64(val, unwrap32=False)

def pick_int(v):
    """Ensure clean uint64 or None."""
    if v is None:
        return None
    return to_uint64(v, unwrap32=True)

async def click_consent_if_present(page):
    # Try a few common consent popups
    selectors = [
        'button:has-text("Accept all")',
        'button:has-text("I agree")',
        'button:has-text("Accept")',
        '[data-e2e="cookie-banner-accept-button"]',
        'button[aria-label="Accept all"]',
    ]
    for sel in selectors:
        try:
            btn = page.locator(sel)
            if await btn.count() > 0:
                await btn.first.click(timeout=1000)
                break
        except PWTimeout:
            pass
        except Exception:
            pass

async def get_video_stats(page, url):
    # Navigate & wait for counters; try multiple selectors
    await page.goto(url, timeout=60000, wait_until="domcontentloaded")
    await click_consent_if_present(page)

    # Sometimes need a small scroll to trigger hydration
    with suppress(Exception):
        await page.mouse.wheel(0, 800)
        await page.wait_for_timeout(500)

    stats = {}

    # Primary counters on video page
    sels = {
        "like_count": [
            'strong[data-e2e="like-count"]',
            '[data-e2e="like-count"]',
        ],
        "comment_count": [
            'strong[data-e2e="comment-count"]',
            '[data-e2e="comment-count"]',
        ],
        "share_count": [
            'strong[data-e2e="share-count"]',
            '[data-e2e="share-count"]',
        ],
        # play_count is trickier; try multiple:
        "play_count": [
            'strong[data-e2e="video-views"]',
            '[data-e2e="video-views"]',
            'span:has-text("Views") >> xpath=preceding-sibling::*[1]',
            'span:has-text("views") >> xpath=preceding-sibling::*[1]',
        ],
        # caption (optional)
        "caption": [
            '[data-e2e="video-desc"]',
            'h1[data-e2e="browse-video-desc"]',
        ],
    }

    for key, candidates in sels.items():
        for sel in candidates:
            try:
                loc = page.locator(sel)
                if await loc.count() > 0:
                    txt = (await loc.first.inner_text()).strip()
                    if key.endswith("_count"):
                        stats[key] = parse_count(txt)
                    elif key == "caption":
                        stats[key] = txt
                    else:
                        stats[key] = txt
                    break
            except Exception:
                continue

    # Fallback: sometimes counts are in aria-label tooltips; ignore if missing
    return stats

async def get_profile_stats(page, username):
    url = f"https://www.tiktok.com/@{username}"
    await page.goto(url, timeout=60000, wait_until="domcontentloaded")
    await click_consent_if_present(page)

    # gentle nudge for hydration
    with suppress(Exception):
        await page.mouse.wheel(0, 600)
        await page.wait_for_timeout(400)

    out = {
        "creator_followers": None,
        "creator_total_likes": None,
        "creator_video_count": None,
    }

    # Preferred data-e2e selectors (TikTok changes often; try several)
    candidates = [
        ('[data-e2e="followers-count"]', "creator_followers"),
        ('[data-e2e="likes-count"]', "creator_total_likes"),
        ('[data-e2e="videos-count"]', "creator_video_count"),
    ]

    for sel, field in candidates:
        try:
            loc = page.locator(sel)
            if await loc.count() > 0:
                txt = (await loc.first.inner_text()).strip()
                out[field] = parse_count(txt)
        except Exception:
            pass

    # Fallback parse: profile header often shows three numbers + labels (Following • Followers • Likes)
    if out["creator_followers"] is None or out["creator_total_likes"] is None:
        # grab any numbers near 'Followers' / 'Likes'
        try:
            header = page.locator('[data-e2e="user-info"]').first
            text = (await header.inner_text()).replace("\n", " ")
            # Find tokens like "123.4K Followers" / "1.2M Likes"
            m_followers = re.search(r'([0-9][0-9.,]*\s*[KMB]?)\s+Followers', text, re.I)
            m_likes     = re.search(r'([0-9][0-9.,]*\s*[KMB]?)\s+Likes', text, re.I)
            if m_followers and out["creator_followers"] is None:
                out["creator_followers"] = parse_count(m_followers.group(1))
            if m_likes and out["creator_total_likes"] is None:
                out["creator_total_likes"] = parse_count(m_likes.group(1))
        except Exception:
            pass

    # Video count: scrape tab label like "Videos" + count; otherwise leave None
    if out["creator_video_count"] is None:
        with suppress(Exception):
            # sometimes it's a number next to "Videos"
            page_text = await page.content()
            m_vids = re.search(r'([0-9][0-9,\.]*)\s+Videos', page_text, re.I)
            if m_vids:
                out["creator_video_count"] = parse_count(m_vids.group(1))

    return out

# ---------- main flow ----------
async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, help="Path to videos_dataset.csv")
    ap.add_argument("--backup-suffix", default=".bak")
    ap.add_argument("--browser", default="webkit", choices=["webkit","chromium","firefox"])
    ap.add_argument("--no-headless", action="store_true", help="Run visible browser (recommended)")
    args = ap.parse_args()

    csv_path = args.csv
    if not os.path.exists(csv_path):
        print(f"❌ CSV not found: {csv_path}")
        return

    df = pd.read_csv(csv_path, dtype=str)
    if "video_id" not in df.columns or "username" not in df.columns:
        print("❌ CSV must contain 'video_id' and 'username' columns.")
        return

    mask = df["video_id"].astype(str).isin(TARGET_IDS)
    idxs = df[mask].index.tolist()
    if not idxs:
        print("✅ No target rows found in CSV (maybe already fixed).")
        return

    # Backup
    backup = csv_path + args.backup_suffix
    shutil.copy2(csv_path, backup)
    print(f"📦 Backup saved → {backup}")
    print(f"🔎 Updating {len(idxs)} rows by scraping public pages (no token)…")

    headless = not args.no_headless

    async with async_playwright() as p:
        if args.browser == "webkit":
            browser = await p.webkit.launch(headless=headless)
        elif args.browser == "chromium":
            browser = await p.chromium.launch(headless=headless)
        else:
            browser = await p.firefox.launch(headless=headless)

        # Use one page, reuse context (looks more human, fewer bot checks)
        context = await browser.new_context(
            locale="en-US",
            user_agent=None,   # let engine pick a realistic UA
            viewport={"width": 1280, "height": 900},
        )
        page = await context.new_page()

        for i in idxs:
            vid = df.at[i, "video_id"]
            username = df.at[i, "username"]
            watch_url = f"https://www.tiktok.com/@{username}/video/{vid}"

            # Fetch video stats
            vstats = {}
            try:
                vstats = await get_video_stats(page, watch_url)
            except PWTimeout:
                print(f"⏱️ timeout video: {vid}")
            except Exception as e:
                print(f"⚠️ video fetch failed {vid}: {e}")

            # Fetch profile stats
            pstats = {}
            try:
                pstats = await get_profile_stats(page, username)
            except PWTimeout:
                print(f"⏱️ timeout profile: @{username}")
            except Exception as e:
                print(f"⚠️ profile fetch failed @{username}: {e}")

            # Normalize and apply
            like_count    = pick_int(vstats.get("like_count"))
            comment_count = pick_int(vstats.get("comment_count"))
            share_count   = pick_int(vstats.get("share_count"))
            play_count    = pick_int(vstats.get("play_count"))
            caption       = vstats.get("caption")

            creator_followers   = pick_int(pstats.get("creator_followers"))
            creator_total_likes = pick_int(pstats.get("creator_total_likes"))
            creator_video_count = pick_int(pstats.get("creator_video_count"))

            # Recompute avg when possible
            avg_likes = None
            if isinstance(creator_total_likes, int) and isinstance(creator_video_count, int) and creator_video_count and creator_video_count > 0:
                avg_likes = creator_total_likes / creator_video_count

            # Update dataframe only when we actually got values
            def set_if(col, val):
                if col in df.columns and val is not None:
                    df.at[i, col] = str(val)

            set_if("like_count", like_count)
            set_if("comment_count", comment_count)
            set_if("share_count", share_count)
            set_if("play_count", play_count)
            if caption and "caption" in df.columns:
                df.at[i, "caption"] = caption

            set_if("creator_followers", creator_followers)
            set_if("creator_total_likes", creator_total_likes)
            set_if("creator_video_count", creator_video_count)
            set_if("avg_likes_per_video", avg_likes)

            print(f"✅ {vid} → likes={like_count} com={comment_count} share={share_count} plays={play_count} | followers={creator_followers} total_likes={creator_total_likes} videos={creator_video_count}")

        await context.close()
        await browser.close()

    # Write back
    df = df.fillna("")
    df.to_csv(csv_path, index=False)
    print(f"✅ CSV updated in place: {csv_path}")
    print("Tip: If some rows were missing, re-run with --no-headless and/or switch --browser chromium")
    
if __name__ == "__main__":
    asyncio.run(main())
