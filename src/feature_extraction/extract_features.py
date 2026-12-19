#!/usr/bin/env python3
import argparse
import json
import math
import re
import sys
import pandas as pd

# Optional tqdm progress
try:
    from tqdm import tqdm
    HAVE_TQDM = True
except Exception:
    HAVE_TQDM = False

# ---------- Regexes ----------
EMOJI_RE = re.compile(
    "["  # common emoji blocks
    "\U0001F600-\U0001F64F"
    "\U0001F300-\U0001F5FF"
    "\U0001F680-\U0001F6FF"
    "\U0001F1E0-\U0001F1FF"
    "\U00002700-\U000027BF"
    "\U0001F900-\U0001F9FF"
    "\U00002600-\U000026FF"
    "\U00002B50"
    "]+",
    flags=re.UNICODE,
)
URL_RE = re.compile(r"(https?://|www\.)\S+", flags=re.I)
MENTION_RE = re.compile(r"(?<!\w)@([A-Za-z0-9_\.]{1,30})")
HASHTAG_RE = re.compile(r"(?<!\w)#([^\s#]+)")
WORD_RE = re.compile(r"[A-Za-z\u0590-\u05FF\u0621-\u064A\u0660-\u0669]+", flags=re.UNICODE)

# ---------- Tiny lexicons ----------
EMOJI_SENTIMENT = {
    "🔥": 2, "❤️": 2, "😍": 2, "😊": 1, "😁": 1, "👍": 1, "👏": 1, "💯": 2, "🤣": 2, "😅": 1,
    "😢": -1, "💔": -2, "😡": -2, "😠": -2, "😞": -1, "😭": -2, "🤬": -2, "😱": -1, "🤯": 1,
}
CTA_PHRASES = [
    "like", "share", "comment", "follow", "tag", "save", "subscribe", "duet", "stitch",
    "link in bio", "watch till the end", "watch to the end", "turn on notifications",
]
PROMO_TAGS = {"ad","ads","sponsored","promo","promotion","gifted","affiliate","collab","partnership"}

POS_WORDS = {"amazing","wow","great","love","cool","fun","awesome","cute","beautiful","best","win","viral"}
NEG_WORDS = {"bad","hate","worst","angry","sad","boring","fail","problem","issue","ugly","cringe"}

# ---------- Utils ----------
def safe_text(x):
    if x is None:
        return ""
    try:
        return str(x)
    except Exception:
        return ""

def tokenize_words(text: str):
    return WORD_RE.findall(text.lower())

def extract_hashtags(field):
    """
    Accepts:
      - JSON-like list in string (e.g., '["cat","fun"]')
      - Python list/tuple
      - Plain text with #tags
    Returns a list of normalized hashtags (no '#', lowercased).
    """
    if field is None:
        return []
    if isinstance(field, (list, tuple)):
        return [str(t).strip().lstrip("#").lower() for t in field if str(t).strip()]
    s = safe_text(field).strip()
    if not s:
        return []
    # Try JSON list
    try:
        obj = json.loads(s)
        if isinstance(obj, (list, tuple)):
            return [str(t).strip().lstrip("#").lower() for t in obj if str(t).strip()]
    except Exception:
        pass
    # Fallback: regex from text
    return [m.group(1).lower() for m in HASHTAG_RE.finditer(s)]

def emoji_sentiment_from_runs(runs):
    total = 0
    for run in runs:
        vals = [EMOJI_SENTIMENT.get(ch, 0) for ch in run]
        total += max(vals) if vals else 0
    return total

def basic_sentiment(text: str) -> float:
    toks = tokenize_words(text)
    if not toks:
        return 0.0
    pos = sum(1 for t in toks if t in POS_WORDS)
    neg = sum(1 for t in toks if t in NEG_WORDS)
    return (pos - neg) / max(1, len(toks))

def compute_text_features(caption_raw, hashtags_raw):
    caption = safe_text(caption_raw)
    # If hashtags column empty, also try to mine them from caption
    tags = extract_hashtags(hashtags_raw)
    if not tags:
        tags = extract_hashtags(caption)

    # Basic counts
    caption_chars = len(caption)
    caption_words = tokenize_words(caption)
    caption_wc = len(caption_words)

    hashtag_count = len(tags)
    unique_tags = set(tags)
    unique_ratio = (len(unique_tags) / hashtag_count) if hashtag_count else 0.0

    lengths = [len(h) for h in tags] if tags else []
    avg_tag_len = (sum(lengths) / len(lengths)) if lengths else 0.0
    max_tag_len = max(lengths) if lengths else 0
    promo_tag_count = sum(1 for h in tags if h in PROMO_TAGS)

    # Mentions / URLs
    mention_count = len(MENTION_RE.findall(caption))
    url_count = len(URL_RE.findall(caption))

    # Punctuation / case
    exclam_count = caption.count("!")
    quest_count = caption.count("?")
    contains_question = 1 if "?" in caption else 0
    cap_words = sum(1 for w in caption.split() if len(w) >= 3 and w.isupper())

    # Emojis (count runs; sentiment by run max)
    emoji_runs = EMOJI_RE.findall(caption)  # e.g., ["🔥", "❤️❤️", "😭"]
    emoji_count = len(emoji_runs)
    emoji_sent = emoji_sentiment_from_runs(emoji_runs)
    emoji_mean = (emoji_sent / emoji_count) if emoji_count > 0 else 0.0
    emoji_valence = math.tanh(emoji_sent / 3.0)

    # CTA + lexicon sentiment
    cap_lower = caption.lower()
    contains_cta = 1 if any(p in cap_lower for p in CTA_PHRASES) else 0
    caption_sent = basic_sentiment(caption)

    # Densities
    hashtag_density = (hashtag_count / caption_wc) if caption_wc > 0 else 0.0
    emoji_density = (emoji_count / max(1, caption_chars)) if caption_chars > 0 else 0.0

    # Overlap: caption tokens vs hashtag tokens
    tag_tokens = []
    for h in unique_tags:
        tag_tokens += tokenize_words(h)
    cap_set = set(caption_words)
    tag_set = set(tag_tokens)
    jaccard = (len(cap_set & tag_set) / max(1, len(cap_set | tag_set))) if (cap_set or tag_set) else 0.0

    return {
        # caption
        "caption_length_chars": caption_chars,
        "caption_word_count": caption_wc,
        "caption_num_mentions": mention_count,
        "caption_num_urls": url_count,
        "caption_num_exclam": exclam_count,
        "caption_num_question": quest_count,
        "caption_contains_question": contains_question,
        "caption_num_cap_words": cap_words,
        "caption_num_emojis": emoji_count,
        "caption_emoji_sentiment": emoji_sent,
        "caption_emoji_sentiment_mean": round(emoji_mean, 6),
        "caption_emoji_valence_tanh": round(emoji_valence, 6),
        "caption_contains_cta": contains_cta,
        "caption_sentiment_lex": round(caption_sent, 6),
        "emoji_density": round(emoji_density, 6),

        # hashtags
        "hashtag_count": hashtag_count,
        "hashtag_unique_ratio": round(unique_ratio, 6),
        "hashtag_avg_len": round(avg_tag_len, 6),
        "hashtag_max_len": max_tag_len,
        "hashtag_num_promotional": promo_tag_count,
        "hashtag_density": round(hashtag_density, 6),
        "hashtag_caption_jaccard": round(jaccard, 6),
    }

# ---------- Time features ----------
def compute_time_features(series, tz: str):
    """
    series: pandas Series of ISO-like datetimes (may include timezone).
    tz: IANA timezone string (e.g., 'Asia/Jerusalem'). If input is tz-naive,
        we assume it's UTC and convert to tz.
    Returns a DataFrame with derived time features.
    """
    # Parse to datetime (coerce errors to NaT), keep/assume UTC then convert to tz
    s = pd.to_datetime(series, errors="coerce", utc=True)
    try:
        s = s.dt.tz_convert(tz)
    except Exception:
        # if tz invalid, keep UTC
        pass

    out = pd.DataFrame(index=series.index)
    out["dt_year"]        = s.dt.year
    out["dt_month"]       = s.dt.month
    out["dt_day"]         = s.dt.day
    out["dt_hour"]        = s.dt.hour
    out["dt_minute"]      = s.dt.minute
    out["dt_dayofweek"]   = s.dt.dayofweek               # 0=Mon..6=Sun
    out["dt_day_name"]    = s.dt.day_name()
    out["dt_is_weekend"]  = out["dt_dayofweek"].isin([5,6]).astype(int)
    # ISO week/quarter
    iso = s.dt.isocalendar()
    out["dt_iso_week"]    = iso.week.astype("Int64")
    out["dt_quarter"]     = s.dt.quarter
    out["dt_dayofyear"]   = s.dt.dayofyear

    # Seasons (rough, N-hemisphere)
    def season(m):
        if m in (12,1,2):  return "winter"
        if m in (3,4,5):   return "spring"
        if m in (6,7,8):   return "summer"
        return "autumn"
    out["dt_season"] = out["dt_month"].apply(lambda m: season(int(m)) if pd.notna(m) else None)

    # Part-of-day buckets
    def part_of_day(h):
        if pd.isna(h): return None
        h = int(h)
        if   0 <= h <= 4:   return "late_night"
        elif 5 <= h <= 8:   return "early_morning"
        elif 9 <= h <= 11:  return "morning"
        elif 12 <= h <= 16: return "afternoon"
        elif 17 <= h <= 20: return "evening"
        else:               return "night"
    out["dt_part_of_day"] = out["dt_hour"].apply(part_of_day)

    # Work-hour-ish flags (customizable)
    out["dt_is_work_hours"]   = ((out["dt_dayofweek"] < 5) & (out["dt_hour"].between(9, 17))).astype(int)
    out["dt_is_after_hours"]  = (~out["dt_is_work_hours"].astype(bool)).astype(int)

    return out

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, help="Input CSV (your metadata)")
    ap.add_argument("--out", required=True, help="Output CSV with appended features")
    ap.add_argument("--id-col", default="video_id", help="ID column to preserve (if exists)")
    ap.add_argument("--caption-col", default="caption", help="Caption column name")
    ap.add_argument("--hashtags-col", default="hashtags", help="Hashtags column name")
    ap.add_argument("--time-col", default="create_time_iso", help="Datetime column to expand")
    ap.add_argument("--tz", default="Asia/Jerusalem", help="IANA timezone for time features (if input naive/UTC)")
    ap.add_argument("--progress", action="store_true", help="Show progress bar/prints")
    ap.add_argument(
        "--drop-cols",
        nargs="*",
        default=[
            # link/path/media-ish
            "watch_url","video_url","video_path","download_path","filepath","file_path",
            "thumbnail_url","cover_url","cover","sound_url","music_url",
            "author_avatar","author_avatar_url","qr_code_url","share_link","permalink","href",
            "downloads","local_path","relative_path",
            # plus raw text columns we want removed
            "username","caption","hashtags",
            # the raw datetime we'll replace with features
            "create_time_iso"
        ],
        help="Exact column names to drop from the final output (if present)."
    )
    ap.add_argument(
        "--drop-like",
        nargs="*",
        default=["url","_url","_path","thumbnail","cover","avatar","link","permalink","href"],
        help="Substring patterns; any column containing one of these strings will be dropped."
    )
    args = ap.parse_args()

    df = pd.read_csv(args.csv, low_memory=False)
    total = len(df)
    print(f"[INFO] Found {total} rows in {args.csv}")

    # Determine column names
    caption_col  = args.caption_col  if args.caption_col  in df.columns else ("caption" if "caption" in df.columns else None)
    hashtags_col = args.hashtags_col if args.hashtags_col in df.columns else ("hashtags" if "hashtags" in df.columns else None)
    time_col     = args.time_col     if args.time_col     in df.columns else (None)

    # --- text features ---
    iterator = df.iterrows()
    if args.progress:
        if HAVE_TQDM:
            iterator = tqdm(iterator, total=total, desc="Text+Time features", unit="row")
        else:
            print("[INFO] tqdm not installed — showing basic progress every 500 rows.")

    processed = 0
    feats_acc = []
    for i, row in iterator:
        if not HAVE_TQDM and args.progress and processed % 500 == 0 and processed > 0:
            print(f"Progress: {processed}/{total} rows...")

        cap_raw  = row[caption_col]  if caption_col  and caption_col  in row else None
        hash_raw = row[hashtags_col] if hashtags_col and hashtags_col in row else None
        feats_acc.append(compute_text_features(cap_raw, hash_raw))
        processed += 1

    text_df = pd.DataFrame(feats_acc, index=df.index)
    merged = pd.concat([df, text_df], axis=1)

    # --- time features (if time column exists) ---
    if time_col is not None:
        time_feats = compute_time_features(merged[time_col], tz=args.tz)
        merged = pd.concat([merged, time_feats], axis=1)

    # --- drop undesirable columns ---
    to_drop = []
    # exact names
    for c in args.drop_cols:
        if c in merged.columns:
            to_drop.append(c)
    # by substring patterns
    for patt in args.drop_like:
        patt_low = patt.lower()
        for c in list(merged.columns):
            if c in to_drop:  # already queued
                continue
            if patt_low in c.lower():
                to_drop.append(c)

    # never drop id column if present
    if args.id_col in merged.columns:
        to_drop = [c for c in to_drop if c != args.id_col]

    if to_drop:
        merged = merged.drop(columns=sorted(set(to_drop)))

    # --- move target columns to the end ---
    TARGET_COLS = ["play_count", "like_count", "share_count", "comment_count"]
    cols = list(merged.columns)
    reordered = [c for c in cols if c not in TARGET_COLS] + [c for c in TARGET_COLS if c in cols]
    merged = merged[reordered]

    merged.to_csv(args.out, index=False)
    print(f"Done. Wrote {len(merged)} rows, {len(merged.columns)} columns → {args.out}")


if __name__ == "__main__":
    main()
