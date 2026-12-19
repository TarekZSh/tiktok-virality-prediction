#!/usr/bin/env python3
# make_processed_dataset.py
import argparse
import re
import sys
import numpy as np
import pandas as pd

# ==== config ====
TARGETS = ["play_count", "like_count", "comment_count", "share_count"]

# columns to remove if present (IDs/URLs/paths/usernames/known empty/you requested)
NON_PREDICTIVE_EXPLICIT = [
    "video_id", "watch_url", "download_path", "path", "share_url",
    "thumbnail_url", "music_id", "username", "music_uses_count",
    "popular_sound_reason",
]

# text columns to replace with numeric counts
TEXT_TO_COUNTS = {
    "caption": "caption_word_count",   # count of words
    "hashtags": "hashtags_count",      # count of hashtag tokens
}

TIME_COL = "create_time_iso"           # will convert to numeric create_time_ts and drop original
# ==============


def count_words(val: str) -> int:
    if pd.isna(val):
        return 0
    # counts alphanumeric word tokens
    return len(re.findall(r"\b\w+\b", str(val)))


def count_hashtags(val: str) -> int:
    if pd.isna(val):
        return 0
    # counts tokens like #tag123 (letters/numbers/underscore)
    return len(re.findall(r"#\w+", str(val)))


def add_engineered_counts(df: pd.DataFrame):
    df = df.copy()
    created = []

    if "caption" in df.columns:
        df["caption_word_count"] = df["caption"].apply(count_words)
        df = df.drop(columns=["caption"])
        created.append("caption_word_count")

    if "hashtags" in df.columns:
        df["hashtags_count"] = df["hashtags"].apply(count_hashtags)
        df = df.drop(columns=["hashtags"])
        created.append("hashtags_count")

    return df, created


def convert_time(df: pd.DataFrame):
    df = df.copy()
    created = None
    removed = None
    if TIME_COL in df.columns:
        ts = pd.to_datetime(df[TIME_COL], errors="coerce").astype("int64", copy=False) // 10**9
        df["create_time_ts"] = ts
        df = df.drop(columns=[TIME_COL])
        created = "create_time_ts"
        removed = TIME_COL
    return df, created, removed


def drop_noise_and_all_nan(df: pd.DataFrame):
    df = df.copy()
    removed = []

    # explicit drops
    to_drop = [c for c in NON_PREDICTIVE_EXPLICIT if c in df.columns]

    # drop any columns that are entirely NaN (but never drop targets here)
    all_nan_cols = [c for c in df.columns if c not in TARGETS and df[c].isna().all()]
    for c in all_nan_cols:
        if c not in to_drop:
            to_drop.append(c)

    if to_drop:
        df = df.drop(columns=to_drop)
        removed.extend(to_drop)

    return df, removed


def reorder_columns(df: pd.DataFrame, put_targets_last: bool = True):
    if not put_targets_last:
        return df
    cols = list(df.columns)
    t = [c for c in TARGETS if c in cols]
    f = [c for c in cols if c not in t]
    return df[f + t]


def main():
    ap = argparse.ArgumentParser(description="Process TikTok dataset: drop IDs/URLs, replace text with counts, convert time, write CSV.")
    ap.add_argument("--in", dest="in_path", required=True, help="Input CSV path")
    ap.add_argument("--out", dest="out_path", required=True, help="Output CSV path")
    ap.add_argument("--exclude-targets", action="store_true", help="Drop target columns from the output")
    args = ap.parse_args()

    # read
    try:
        df = pd.read_csv(args.in_path)
    except Exception as e:
        print(f"Failed to read input CSV: {e}", file=sys.stderr)
        sys.exit(1)

    # 0) keep only rows where not all targets are missing (optional: comment out if you want to keep all rows)
    if any(t in df.columns for t in TARGETS):
        df = df.dropna(subset=[t for t in TARGETS if t in df.columns], how="all").copy()

    # 1) engineer text counts (caption_word_count, hashtags_count) and drop originals
    df, created_counts = add_engineered_counts(df)

    # 2) convert time to numeric seconds and drop original ISO time
    df, created_time, removed_time = convert_time(df)

    # 3) drop non-predictive & all-NaN columns
    df, removed_cols = drop_noise_and_all_nan(df)

    # 4) optionally drop targets from output
    actually_dropped_targets = []
    if args.exclude_targets:
        to_drop = [t for t in TARGETS if t in df.columns]
        if to_drop:
            df = df.drop(columns=to_drop)
            actually_dropped_targets = to_drop

    # 5) reorder columns (targets last if kept)
    df = reorder_columns(df, put_targets_last=not args.exclude_targets)

    # write
    try:
        df.to_csv(args.out_path, index=False)
    except Exception as e:
        print(f"Failed to write output CSV: {e}", file=sys.stderr)
        sys.exit(1)

    # report
    print("\n=== Processed dataset written ===")
    print(f"Output: {args.out_path}")
    print(f"Rows: {len(df)} | Cols: {df.shape[1]}")

    print("\n=== Engineered numeric features ===")
    if created_counts:
        for c in created_counts:
            print(f"+ {c}")
    else:
        print("(none)")

    if created_time:
        print(f"+ {created_time} (from {removed_time})")

    print("\n=== Explicit/All-NaN columns removed ===")
    # include time col if it was removed
    removed_all = removed_cols.copy()
    if removed_time:
        removed_all.append(removed_time)
    if removed_all:
        for c in removed_all:
            print(f"- {c}")
    else:
        print("(none)")

    if actually_dropped_targets:
        print("\n=== Targets excluded from output ===")
        for c in actually_dropped_targets:
            print(f"- {c}")
    else:
        print("\n=== Targets kept in output ===")
        present_targets = [t for t in TARGETS if t in df.columns]
        if present_targets:
            for c in present_targets:
                print(f"* {c}")
        else:
            print("(none present in file)")

if __name__ == "__main__":
    main()
