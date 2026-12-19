#!/usr/bin/env python3
import argparse, re, sys
import numpy as np
import pandas as pd

TARGETS = ["play_count", "like_count", "comment_count", "share_count"]

NON_PREDICTIVE_EXPLICIT = [
    "video_id", "watch_url", "download_path", "path", "share_url",
    "thumbnail_url", "music_id", "username", "music_uses_count",
    "popular_sound_reason",
]

TIME_COL = "create_time_iso"

def count_words(x): 
    if pd.isna(x): return 0
    return len(re.findall(r"\b\w+\b", str(x)))

def count_hashtags(x):
    if pd.isna(x): return 0
    return len(re.findall(r"#\w+", str(x)))

def engineer_counts(df):
    made = []
    if "caption" in df.columns:
        df["caption_word_count"] = df["caption"].apply(count_words)
        df.drop(columns=["caption"], inplace=True)
        made.append("caption_word_count")
    if "hashtags" in df.columns:
        df["hashtags_count"] = df["hashtags"].apply(count_hashtags)
        df.drop(columns=["hashtags"], inplace=True)
        made.append("hashtags_count")
    return df, made

def convert_time(df):
    made, removed = None, None
    if TIME_COL in df.columns:
        df["create_time_ts"] = pd.to_datetime(df[TIME_COL], errors="coerce").astype("int64", copy=False)//10**9
        df.drop(columns=[TIME_COL], inplace=True)
        made, removed = "create_time_ts", TIME_COL
    return df, made, removed

def drop_noise_and_all_nan(df):
    to_drop = [c for c in NON_PREDICTIVE_EXPLICIT if c in df.columns]
    all_nan = [c for c in df.columns if c not in TARGETS and df[c].isna().all()]
    to_drop += [c for c in all_nan if c not in to_drop]
    removed = to_drop.copy()
    if to_drop:
        df.drop(columns=to_drop, inplace=True)
    return df, removed

def reorder_cols(df):
    cols = list(df.columns)
    t = [c for c in TARGETS if c in cols]
    f = [c for c in cols if c not in t]
    return df[f + t]

def main():
    p = argparse.ArgumentParser(description="Combine two CSVs with debug report, then clean & engineer features.")
    p.add_argument("--left", required=True)
    p.add_argument("--right", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--on", default=None)
    p.add_argument("--how", default="outer", choices=["inner","left","right","outer"])
    p.add_argument("--keep-source-tag", action="store_true")
    p.add_argument("--drop-duplicates", action="store_true")
    args = p.parse_args()

    left = pd.read_csv(args.left)
    right = pd.read_csv(args.right)

    print("=== Input summary ===")
    print(f"LEFT  : {args.left}  shape={left.shape}")
    print(f"RIGHT : {args.right} shape={right.shape}")

    # Column diffs BEFORE cleaning
    left_only_cols  = sorted(set(left.columns)  - set(right.columns))
    right_only_cols = sorted(set(right.columns) - set(left.columns))
    both_cols       = sorted(set(left.columns).intersection(right.columns))

    print("\nColumns only in LEFT :", left_only_cols if left_only_cols else "(none)")
    print("Columns only in RIGHT:", right_only_cols if right_only_cols else "(none)")
    print(f"Columns in BOTH ({len(both_cols)}):", both_cols[:20], "..." if len(both_cols)>20 else "")

    if args.on and args.on in left.columns and args.on in right.columns:
        # Merge with indicator to see match stats
        merged = left.merge(right, on=args.on, how=args.how, suffixes=("_left","_right"), indicator=True)
        print(f"\n=== Merge on '{args.on}' (how={args.how}) ===")
        print(merged["_merge"].value_counts(dropna=False))
        combined = merged
        source_col = None
    else:
        # Concat with source tag if requested
        l = left.copy(); r = right.copy()
        source_col = None
        if args.keep_source_tag:
            l["__source__"] = "left"
            r["__source__"] = "right"
            source_col = "__source__"
        combined = pd.concat([l, r], axis=0, ignore_index=True, sort=False)
        print("\n=== Row-wise concatenation ===")
        print(f"Combined raw shape: {combined.shape}")
        if source_col:
            print(combined[source_col].value_counts(dropna=False))

    # Optional: drop exact duplicate rows
    if args.drop_duplicates:
        before = len(combined)
        combined = combined.drop_duplicates()
        print(f"Dropped {before - len(combined)} exact duplicate rows. New shape: {combined.shape}")

    # If targets exist, drop rows where all targets are missing
    if any(t in combined.columns for t in TARGETS):
        before = len(combined)
        combined = combined.dropna(subset=[t for t in TARGETS if t in combined.columns], how="all").copy()
        print(f"Dropped rows with all targets missing: {before - len(combined)} (now {len(combined)} rows)")

    # Engineer features
    combined, created_counts = engineer_counts(combined)
    combined, created_time, removed_time = convert_time(combined)

    # Show if any RIGHT-only columns will be dropped by the cleaner
    safe_cols_before = set(combined.columns)
    combined, removed_cols = drop_noise_and_all_nan(combined)
    right_only_would_be_dropped = [c for c in right_only_cols if c in safe_cols_before and c not in combined.columns]

    # Keep source tag if requested
    if source_col and source_col not in combined.columns:
        combined[source_col] = np.nan

    combined = reorder_cols(combined)

    combined.to_csv(args.out, index=False)

    print("\n=== Output summary ===")
    print(f"OUT: {args.out}  shape={combined.shape}")

    print("\n=== Engineered numeric features ===")
    if created_counts:
        for c in created_counts: print(f"+ {c}")
    else:
        print("(none)")
    if created_time:
        print(f"+ {created_time} (from {removed_time})")

    print("\n=== Columns removed by cleaner ===")
    if removed_cols:
        for c in removed_cols: print(f"- {c}")
    else:
        print("(none)")

    if right_only_cols:
        print("\nRIGHT-only columns present initially:", right_only_cols)
        if right_only_would_be_dropped:
            print("RIGHT-only columns that were dropped by cleaner:", right_only_would_be_dropped)

if __name__ == "__main__":
    main()
