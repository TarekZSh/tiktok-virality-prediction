# TikTok Virality Prediction

![Predicting TikTok engagement](docs/images/tiktok_engagement.png)

Predicting the engagement of a TikTok video **before it is published** — a Technion AI/ML course project.

Instead of a binary "viral / not viral" label, the task is framed as **multi-target regression** over four
heavy-tailed targets: `play_count`, `like_count`, `comment_count` and `share_count`.
The model combines metadata, hand-crafted visual/audio features and deep multimodal embeddings
(CLIP, VideoMAE, and embeddings of GPT-generated video descriptions).

📄 Full write-up: [`docs/final_report.pdf`](docs/final_report.pdf)

## Results

~5,500 public TikTok videos, 80/20 train/test split, 5-fold CV on the training set, Optuna tuning,
SelectKBest + correlation filtering, and PCA on embeddings (776 → 32 dims). LightGBM was the best model on every target:

| Target | RMSLE | sMAPE (%) | Pearson r |
|---|---|---|---|
| Plays | 1.483 | 94.0 | 0.44 |
| Likes | 1.464 | 91.8 | 0.56 |
| Comments | 1.569 | 94.5 | 0.33 |
| Shares | 1.931 | 110.5 | 0.51 |

How the feature sets compare (averaged over the four targets):

| Experiment | RMSLE | sMAPE | Pearson |
|---|---|---|---|
| Metadata only (1k videos) | 1.57 | 94.5 | 0.33 |
| Metadata only (5.5k videos) | 1.56 | 93.8 | 0.55 |
| + hand-crafted visual & audio | 1.44 | 90.9 | 0.58 |
| + CLIP & VideoMAE embeddings | 1.43 | 89.7 | 0.60 |

## Pipeline

```
TikTok (TikTokApi) ─► videos + metadata ─► feature extraction ─► unified dataset ─► multi-target regression
                                            ├─ metadata / caption / posting-time features
                                            ├─ visual: brightness, colourfulness, motion, scene cuts, YOLO, OCR
                                            ├─ audio: RMS, tempo, spectral centroid / bandwidth / rolloff
                                            └─ embeddings: CLIP frames, VideoMAE clip, GPT description
```

## Repository structure

```
├── src/
│   ├── data_collection/
│   │   ├── downloading_script.py          # scrape trending videos + metadata (TikTokApi)
│   │   └── scrape_fix_20_without_token.py # re-scrape missing creator stats from public pages
│   ├── feature_extraction/
│   │   ├── extract_features.py            # metadata, caption and posting-time features
│   │   ├── videos_proccessing.py          # frame/audio content features
│   │   ├── dna.py                         # visual + audio features + VideoMAE embeddings (resume-safe)
│   │   └── tiktok_super_prompt_bank.yaml  # prompt bank for semantic descriptions
│   ├── dataset/
│   │   ├── combine_and_process_tiktok.py  # merge / clean scraped batches
│   │   └── make_processed_dataset.py      # build the model-ready table
│   └── modeling/
│       ├── train_knn_tiktok.py            # main trainer: KNN / RF / LightGBM, Optuna, feature selection, CV
│       ├── train_all_targets.py           # compare many regressors on all four targets
│       ├── train_knn_rf_on_combined.py
│       └── predict_comments.py
├── experiments/      # later iterations of the dataset build / enrichment / training scripts (Optuna, CatBoost, ensembles)
├── data/             # feature datasets (see data/README.md)
├── results/
│   ├── final/        # per-video predictions from the main model
│   ├── experiments/  # metrics_summary / best_models_by_target per experiment run
│   └── screenshots/
├── notebooks/        # BLIP frame-captioning notebook (Colab)
├── examples/         # sample captions + summary for one video
└── docs/             # final report, dataset-maintenance snippets
```

## Getting started

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Train and evaluate on the final dataset:

```bash
gunzip -k data/tiktok_features_enriched.csv.gz
python src/modeling/train_knn_tiktok.py --csv data/tiktok_features_enriched.csv \
    --use-log-target --tune-lgbm --tune-knn --cv-folds 5 \
    --save-output results/final/predictions.csv
```

Run `python src/modeling/train_knn_tiktok.py --help` for every option (feature selection, GBM objective, calibration, …).

Rebuilding the dataset from scratch needs your own TikTok `ms_token`:

```bash
export ms_token=...                              # from your browser cookies on tiktok.com
python src/data_collection/downloading_script.py # → videos/ + data/videos_dataset.csv
python src/feature_extraction/extract_features.py --csv data/videos_dataset.csv --out data/extracted_tiktok_features.csv
python src/feature_extraction/dna.py             # visual/audio features + VideoMAE embeddings
```

## Notes

- Raw videos and the raw scraped table (usernames, URLs, captions) are not part of the repo.
- Data was collected read-only from publicly available videos via the unofficial
  [TikTok-Api](https://github.com/davidteather/TikTok-Api).
