# Data

| File | Rows | Description |
|------|------|-------------|
| `extracted_tiktok_features.csv` | ~5,600 | Metadata + caption/time features produced by `src/feature_extraction/extract_features.py`. |
| `tiktok_features_enriched.csv.gz` | ~5,600 | Final multimodal dataset: metadata + visual/audio features + VideoMAE/CLIP/GPT-description embeddings (output of `src/feature_extraction/dna.py`). |
| `processed_dataset.csv` | ~5,600 | Compact metadata dataset from `experiments/make_processed_dataset.py`. |
| `processed_dataset_with_time_features.csv` | ~5,600 | Same as above with posting-time features. |
| `processed_dataset_enriched.csv.gz` | ~5,600 | `processed_dataset.csv` enriched with visual/audio features + VideoMAE embeddings (`experiments/enrich_with_visual_audio_vmae.py`). |

The `.gz` files can be read directly with `pd.read_csv("data/tiktok_features_enriched.csv.gz")`
(or `gunzip -k` them first if a script expects a plain `.csv`).

**Not included:** the raw scraped table (`videos_dataset.csv`, which holds creator usernames,
URLs and captions) and the downloaded `.mp4` videos. Regenerate them with
`src/data_collection/downloading_script.py`.
