#!/usr/bin/env python3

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
from sklearn.compose import TransformedTargetRegressor

from sklearn.ensemble import HistGradientBoostingRegressor
warnings.filterwarnings("ignore", category=UserWarning)

# LightGBM
HAVE_LGBM = False
try:
    from lightgbm import LGBMRegressor
    HAVE_LGBM = True
except:
    pass

# CatBoost
HAVE_CAT = False
try:
    from catboost import CatBoostRegressor
    HAVE_CAT = True
except:
    pass

TARGETS = ["play_count", "like_count", "share_count", "comment_count"]
NON_FEATURE_ALWAYS = set(TARGETS)
ID_COL_CANDIDATES = ["video_id", "id", "tiktok_id"]

def log1p_clip(x):
    return np.log1p(np.clip(x, 0, None))

def expm1_clip(x):
    return np.clip(np.expm1(x), 0, None)

def safe_rmsle(y_true, y_pred):
    yt = np.clip(y_true, 0, None)
    yp = np.clip(y_pred, 0, None)
    return float(np.sqrt(np.mean((np.log1p(yp) - np.log1p(yt)) ** 2)))

def smape(y_true, y_pred):
    yt = np.abs(y_true)
    yp = np.abs(y_pred)
    return float(100 * np.mean(2 * np.abs(yp-yt) / (yp+yt+1e-9)))

def mape(y_true, y_pred):
    yt = np.abs(y_true)
    yp = np.abs(y_pred)
    mask = yt != 0
    if not mask.any(): return np.nan
    return float(100 * np.mean(np.abs((yp[mask] - yt[mask]) / yt[mask])))

def find_video_id_column(df):
    for c in ID_COL_CANDIDATES:
        if c in df.columns:
            return c
    df.insert(0, "video_id", np.arange(len(df)))
    return "video_id"


def build_preprocessor(df, excluded):
    features = [c for c in df.columns if c not in excluded and not df[c].isna().all()]
    num_cols = [c for c in features if pd.api.types.is_numeric_dtype(df[c])]
    cat_cols = [c for c in features if c not in num_cols]

    numeric = Pipeline([
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler())
    ])

    categorical = Pipeline([
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("onehot", OneHotEncoder(handle_unknown="ignore", min_frequency=5))
    ])

    pre = ColumnTransformer([
        ("num", numeric, num_cols),
        ("cat", categorical, cat_cols),
    ])

    return pre, num_cols, cat_cols


def build_models():
    models = {}

    if HAVE_LGBM:
        models["LightGBM"] = LGBMRegressor(
            n_estimators=600,
            learning_rate=0.05,
            subsample=0.8,
            colsample_bytree=0.8,
            random_state=42
        )

    if HAVE_CAT:
        models["CatBoost"] = CatBoostRegressor(
            depth=8,
            learning_rate=0.06,
            iterations=700,
            verbose=False,
            random_state=42,
        )

    models["HistGBR"] = HistGradientBoostingRegressor(
        max_depth=None,
        learning_rate=0.06,
        max_iter=600,
        random_state=42
    )

    return models


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True)
    ap.add_argument("--outdir", default="results_clean")
    args = ap.parse_args()

    outdir = Path(args.outdir)
    outdir.mkdir(exist_ok=True)

    df = pd.read_csv(args.csv)
    id_col = find_video_id_column(df)

    metric_rows = []

    for target in TARGETS:
        sub = df[~df[target].isna()].copy()

        excluded = set(NON_FEATURE_ALWAYS) | {id_col}
        preprocessor, _, _ = build_preprocessor(sub, excluded)

        X = sub.drop(columns=list(excluded))
        y = sub[target].astype(float)
        vid = sub[id_col]

        X_tr, X_te, y_tr, y_te, vid_tr, vid_te = train_test_split(
            X, y, vid, test_size=0.2, random_state=42
        )

        models = build_models()
        best_rmse = float("inf")
        best_name = None

        for name, base_model in models.items():
            model = TransformedTargetRegressor(
                regressor=Pipeline([("pre", preprocessor), ("reg", base_model)]),
                func=log1p_clip,
                inverse_func=expm1_clip
            )

            model.fit(X_tr, y_tr)
            y_pred = model.predict(X_te)

            rmse = np.sqrt(mean_squared_error(y_te, y_pred))
            mae = mean_absolute_error(y_te, y_pred)
            r2 = r2_score(y_te, y_pred)
            rmsle = safe_rmsle(y_te, y_pred)
            sm = smape(y_te, y_pred)
            mp = mape(y_te, y_pred)

            metric_rows.append({
                "target": target,
                "model": name,
                "RMSE": rmse,
                "MAE": mae,
                "R2": r2,
                "RMSLE": rmsle,
                "sMAPE_%": sm,
                "MAPE_%": mp,
            })

            if rmse < best_rmse:
                best_rmse = rmse
                best_name = name

        print(f"Best model for {target}: {best_name} (RMSE={best_rmse:.4f})")

    pd.DataFrame(metric_rows).to_csv(outdir / "metrics_summary.csv", index=False)


if __name__ == "__main__":
    main()
