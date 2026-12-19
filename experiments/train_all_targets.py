#!/usr/bin/env python3
# train_all_targets.py

import argparse, warnings
from pathlib import Path
import numpy as np
import pandas as pd

from sklearn.model_selection import train_test_split
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.pipeline import Pipeline
from sklearn.impute import SimpleImputer
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
from sklearn.linear_model import ElasticNet
from sklearn.ensemble import RandomForestRegressor, HistGradientBoostingRegressor
from sklearn.neighbors import KNeighborsRegressor
from sklearn.compose import TransformedTargetRegressor

warnings.filterwarnings("ignore", category=UserWarning)

# ---- Optional LightGBM (used if available) ----
HAVE_LGBM = False
LGBM_IMPORT_ERROR = None
try:
    from lightgbm import LGBMRegressor
    HAVE_LGBM = True
except Exception as e:
    LGBM_IMPORT_ERROR = str(e)


# ---- Targets (typo tolerant) ----
TARGETS = ["play_count", "like_count", "share_count", "comment_count"]
ALIASES = {"comment_coumt": "comment_count"}

NON_FEATURE_ALWAYS = set(TARGETS)  # excluded from features every time
ID_COL_CANDIDATES = ["video_id", "id", "tiktok_id"]

# <<< NEW: per-target minimum actual for ratio metrics
RATIO_MIN_BY_TARGET = {
    "play_count":   5000,  # skip smaller actuals in RatioMean/Median
    "like_count":     1000,
    "share_count":     500,
    "comment_count":    100,
}

def log1p_clip(x):
    return np.log1p(np.clip(x, a_min=0, a_max=None))


def expm1_clip(x):
    return np.clip(np.expm1(x), a_min=0, a_max=None)


def safe_rmsle(y_true, y_pred):
    yt = np.clip(np.asarray(y_true), 0, None)
    yp = np.clip(np.asarray(y_pred), 0, None)
    return float(np.sqrt(np.mean((np.log1p(yp) - np.log1p(yt)) ** 2)))


def smape(y_true, y_pred):
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    denom = (np.abs(yt) + np.abs(yp))
    mask = denom > 0
    if not mask.any():
        return np.nan
    return float(100 * np.mean(2.0 * np.abs(yp[mask] - yt[mask]) / denom[mask]))


def mape(y_true, y_pred):
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    mask = yt != 0
    if not mask.any():
        return np.nan
    return float(100 * np.mean(np.abs((yp[mask] - yt[mask]) / yt[mask])))


def mean_pred_over_actual(y_true, y_pred):
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    mask = yt != 0
    if not mask.any():
        return np.nan
    return float(np.mean(yp[mask] / yt[mask]))


def mean_median_pred_over_actual(y_true, y_pred, min_actual=0.0):
    """
    Compute mean/median(pred/actual) only where actual >= min_actual and != 0.
    Returns: (mean_ratio, median_ratio, n_used, n_skipped)
    """
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    mask = (yt >= float(min_actual)) & (yt != 0)
    n_used = int(mask.sum())
    n_skipped = int((~mask).sum())
    if n_used == 0:
        return np.nan, np.nan, n_used, n_skipped
    ratio = yp[mask] / yt[mask]
    return float(np.mean(ratio)), float(np.median(ratio)), n_used, n_skipped


def find_video_id_column(df: pd.DataFrame) -> str:
    for c in ID_COL_CANDIDATES:
        if c in df.columns:
            return c
    # fallback: create a synthetic id to keep file structure consistent
    df.insert(0, "video_id", np.arange(len(df)).astype(str))
    return "video_id"


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    # normalize alias typos if needed
    for bad, good in ALIASES.items():
        if bad in df.columns and good not in df.columns:
            df = df.rename(columns={bad: good})
    return df


def build_preprocessor(df: pd.DataFrame, excluded: set):
    features = [c for c in df.columns if c not in excluded and not df[c].isna().all()]
    num_cols = [c for c in features if pd.api.types.is_numeric_dtype(df[c])]
    cat_cols = [c for c in features if c not in num_cols]

    numeric = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler()),  # helps KNN/ElasticNet; trees are fine with it too
    ])
    categorical = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("onehot", OneHotEncoder(handle_unknown="ignore", min_frequency=5)),
    ])

    pre = ColumnTransformer(
        transformers=[
            ("num", numeric, num_cols),
            ("cat", categorical, cat_cols),
        ],
        remainder="drop",
        n_jobs=None,
    )
    return pre, num_cols, cat_cols


def build_models():
    models = {}

    # ElasticNet (robust linear with L1+L2)
    models["ElasticNet"] = ElasticNet(alpha=0.001, l1_ratio=0.2, max_iter=2000, random_state=42)

    # RandomForest (nonlinear, robust to mixed features)
    models["RandomForest"] = RandomForestRegressor(
        n_estimators=300, max_depth=None, min_samples_split=4, n_jobs=-1, random_state=42
    )

    # KNN (benefits from scaling)
    models["KNN"] = KNeighborsRegressor(n_neighbors=15, weights="distance", p=2)

    # HistGradientBoosting (strong baseline, no external deps)
    models["HistGBR"] = HistGradientBoostingRegressor(
        max_depth=None, learning_rate=0.08, max_iter=600, l2_regularization=0.0, random_state=42
    )

    # LightGBM (optional, usually strong on tabular)
    if HAVE_LGBM:
        models["LightGBM"] = LGBMRegressor(
            n_estimators=1500,
            learning_rate=0.05,
            subsample=0.8,
            colsample_bytree=0.8,
            max_depth=-1,
            random_state=42,
            n_jobs=-1,
            verbose=-1,
        )

    return models


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, help="Path to processed TikTok CSV")
    ap.add_argument("--outdir", default="results", help="Directory to write outputs")
    ap.add_argument("--test-size", type=float, default=0.2)
    ap.add_argument("--random-state", type=int, default=42)
    args = ap.parse_args()

    outdir = Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(args.csv)
    df = normalize_columns(df)
    
        # Tell us if LightGBM will run
    if HAVE_LGBM:
        print("✅ LightGBM is available and will be trained as model name 'LightGBM'.")
    else:
        print("⚠️ LightGBM is NOT available. Install it with `pip install lightgbm` to enable it.")
        if LGBM_IMPORT_ERROR:
            print("   LightGBM import error:", LGBM_IMPORT_ERROR)


    id_col = find_video_id_column(df)

    # ensure all TARGETS exist (if not, create as NaN so we can skip gracefully)
    for t in TARGETS:
        if t not in df.columns:
            df[t] = np.nan

    # storage
    all_pred_rows = []
    all_metric_rows = []

    print("Training on targets:", ", ".join(TARGETS))
    print(f"Found {len(df)} rows. ID column: {id_col}")
    print()

    for target in TARGETS:
        # drop rows with missing target
        sub = df[~df[target].isna()].copy()
        if sub.empty:
            print(f"[WARN] Skipping {target}: no rows with non-missing target.")
            continue

        # Exclude all target columns from features every time
        excluded = set(NON_FEATURE_ALWAYS) | {id_col}
        preprocessor, num_cols, cat_cols = build_preprocessor(sub, excluded)

        X = sub.drop(columns=list(excluded))
        y = sub[target].astype(float)
        vid = sub[id_col].astype(str)

        X_train, X_test, y_train, y_test, vid_train, vid_test = train_test_split(
            X, y, vid,
            test_size=args.test_size,
            random_state=args.random_state,
            stratify=None,
        )

        models = build_models()
        print(f"=== Target: {target} (train={len(X_train)}, test={len(X_test)}) ===")

        best_rmse = float("inf")
        best_name = None
        # <<< NEW: pick per-target ratio threshold, fallback to 0 if missing
        ratio_min_actual = float(RATIO_MIN_BY_TARGET.get(target, 0.0))

        for name, base_model in models.items():
            # Wrap each model to predict on log1p(target), invert with expm1
            model = TransformedTargetRegressor(
                regressor=Pipeline(steps=[("pre", preprocessor), ("reg", base_model)]),
                func=log1p_clip,
                inverse_func=expm1_clip,
            )

            model.fit(X_train, y_train)

            # predictions ONLY for test
            y_pred_te = model.predict(X_test)

            def _metrics(y_true, y_pred):
                rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
                mae = float(mean_absolute_error(y_true, y_pred))
                r2 = float(r2_score(y_true, y_pred))
                rmsle = safe_rmsle(y_true, y_pred)
                sm = smape(y_true, y_pred)
                mp = mape(y_true, y_pred)
                mean_ratio = mean_pred_over_actual(y_true, y_pred)
                ratio_mean, ratio_median, ratio_used, ratio_skipped = \
                    mean_median_pred_over_actual(
                        y_true, y_pred, min_actual=ratio_min_actual
                    )
                pearson = float(np.corrcoef(y_true, y_pred)[0, 1]) if len(y_true) > 1 else np.nan
                return {
                    "RMSE": rmse,
                    "MAE": mae,
                    "R2": r2,
                    "RMSLE": rmsle,
                    "sMAPE_%": sm,
                    "MAPE_%": mp,
                    "MeanPredOverActual": mean_ratio,
                    "RatioMean": ratio_mean,
                    "RatioMedian": ratio_median,
                    "RatioUsed": ratio_used,
                    "RatioSkipped": ratio_skipped,
                    "PearsonR": pearson,
                }

            m_te = _metrics(y_test, y_pred_te)

            # keep best by RMSE on test
            if m_te["RMSE"] < best_rmse:
                best_rmse = m_te["RMSE"]
                best_name = name

            # safe formatter
            def _fmt(x):
                return float(x) if x == x else float("nan")

            # ✅ Only TEST metrics are printed
            print(f"\nModel: {name}")
            print(
                f"  Test : RMSE={m_te['RMSE']:.3f} | MAE={m_te['MAE']:.3f} | R²={m_te['R2']:.4f} | "
                f"RMSLE={m_te['RMSLE']:.4f} | sMAPE={m_te['sMAPE_%']:.2f}% | MAPE={m_te['MAPE_%']:.2f}% | "
                f"MeanPred/Actual={m_te['MeanPredOverActual']:.3f} | "
                f"RatioMean(>= {ratio_min_actual:.0f})={_fmt(m_te['RatioMean']):.3f} | "
                f"r={_fmt(m_te['PearsonR']):.3f}"
            )

            # only TEST metrics saved
            all_metric_rows.append({
                "target": target, "model": name, "split": "test", **m_te
            })

            # only TEST predictions saved
            all_pred_rows.extend([
                {
                    "video_id": v,
                    "target": target,
                    "model": name,
                    "split": "test",
                    "y_true": float(yt),
                    "y_pred": float(yp),
                }
                for v, yt, yp in zip(vid_test, y_test, y_pred_te)
            ])

        print(f"\n→ Best model for {target} by Test RMSE: {best_name} (RMSE={best_rmse:.3f})\n")

    # Write outputs (TEST only)
    pred_df = pd.DataFrame(all_pred_rows)
    met_df = pd.DataFrame(all_metric_rows)

    pred_path = Path(args.outdir) / "predictions_all.csv"
    met_path = Path(args.outdir) / "metrics_summary.csv"
    pred_df.to_csv(pred_path, index=False)
    met_df.to_csv(met_path, index=False)

    # Best-by-RMSE per target (on test split)
    best_by_target = (
        met_df[met_df["split"] == "test"]
        .sort_values(["target", "RMSE"])
        .groupby("target", as_index=False)
        .first()[[
            "target", "model",
            "RMSE", "MAE", "R2", "RMSLE",
            "sMAPE_%", "MAPE_%",
            "MeanPredOverActual", "RatioMean", "RatioMedian",
            "RatioUsed", "RatioSkipped", "PearsonR"
        ]]
    )
    best_path = Path(args.outdir) / "best_models_by_target.csv"
    best_by_target.to_csv(best_path, index=False)

    print(f"Saved TEST predictions → {pred_path}")
    print(f"Saved TEST metrics     → {met_path}")
    print(f"Saved best table       → {best_path}")


if __name__ == "__main__":
    main()