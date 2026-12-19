#!/usr/bin/env python3
# train_knn_rf_xgb_lgbm_on_combined.py
import argparse
import numpy as np
import pandas as pd
import warnings

from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.metrics import r2_score, mean_absolute_error, mean_squared_error
from sklearn.model_selection import train_test_split
from sklearn.neighbors import KNeighborsRegressor
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler, FunctionTransformer
from sklearn.ensemble import RandomForestRegressor

# Optional models
try:
    from xgboost import XGBRegressor
    HAVE_XGB = True
except Exception:
    HAVE_XGB = False

try:
    from lightgbm import LGBMRegressor
    HAVE_LGBM = True
except Exception:
    HAVE_LGBM = False

# Targets we predict (must never be used as features)
TARGETS = ["play_count", "like_count", "comment_count", "share_count"]

# Time handling
TIME_ISO_COL = "create_time_iso"  # parsed to seconds if present
TIME_TS_COL  = "create_time_ts"   # we will drop this as requested


def smape(y_true, y_pred):
    y_true = np.asarray(y_true, dtype=float)
    y_pred = np.asarray(y_pred, dtype=float)
    denom = (np.abs(y_true) + np.abs(y_pred)) / 2.0
    mask = denom != 0
    out = np.zeros_like(y_true, dtype=float)
    out[mask] = np.abs(y_true[mask] - y_pred[mask]) / denom[mask]
    return 100 * np.mean(out)


def maybe_log1p(y: pd.Series) -> pd.Series:
    return np.log1p(y.clip(lower=0))


def inv_log1p(yhat: np.ndarray) -> np.ndarray:
    return np.expm1(yhat)


def build_preprocessor(df: pd.DataFrame, scale_numeric: bool) -> ColumnTransformer:
    """
    Dynamically infer numeric/categorical columns from df (excluding targets).
    If create_time_iso exists, parse to seconds via a small pipeline.
    scale_numeric=True adds StandardScaler (helpful for KNN); trees/boosting can skip it.
    """
    cols = df.columns.tolist()
    base_cols = [c for c in cols if c not in TARGETS]

    numeric_cols = df[base_cols].select_dtypes(include=[np.number]).columns.tolist()
    categorical_cols = df[base_cols].select_dtypes(include=["object", "bool", "category"]).columns.tolist()

    time_cols = []
    if TIME_ISO_COL in base_cols:
        if TIME_ISO_COL in categorical_cols:
            categorical_cols.remove(TIME_ISO_COL)
        time_cols = [TIME_ISO_COL]

    transformers = []

    num_steps = [("imputer", SimpleImputer(strategy="median"))]
    if scale_numeric:
        num_steps.append(("scale", StandardScaler()))
    if numeric_cols:
        transformers.append(("num", Pipeline(num_steps), numeric_cols))

    if time_cols:
        transformers.append((
            "time",
            Pipeline([
                ("iso_to_ts", FunctionTransformer(
                    lambda x: pd.to_datetime(x.squeeze(), errors="coerce").astype("int64", copy=False) / 1e9,
                    validate=False
                )),
                ("reshape", FunctionTransformer(lambda x: x.to_frame(), validate=False)),
                ("imputer", SimpleImputer(strategy="median")),
            ] + ([("scale", StandardScaler())] if scale_numeric else [])),
            time_cols
        ))

    if categorical_cols:
        transformers.append((
            "cat",
            Pipeline([
                ("fillna", FunctionTransformer(lambda X: pd.DataFrame(X).fillna("NA"), validate=False)),
                ("onehot", OneHotEncoder(handle_unknown="ignore")),
            ]),
            categorical_cols
        ))

    return ColumnTransformer(transformers=transformers, remainder="drop", sparse_threshold=0.3)


def fit_and_eval(model_name, prep, X_train, X_test, y_train, y_test, use_log):
    # Pick the regressor
    if model_name == "knn":
        reg = KNeighborsRegressor(n_neighbors=8, weights="distance", p=2)
    elif model_name == "rf":
        reg = RandomForestRegressor(
            n_estimators=500, max_depth=None, n_jobs=-1, random_state=42,
            min_samples_split=2, min_samples_leaf=1
        )
    elif model_name == "xgb":
        if not HAVE_XGB:
            return None  # skipped
        # Reasonable defaults for tabular; uses sklearn API (accepts sparse)
        reg = XGBRegressor(
            n_estimators=600, learning_rate=0.05, max_depth=8,
            subsample=0.8, colsample_bytree=0.8, reg_lambda=1.0,
            random_state=42, tree_method="hist", n_jobs=-1
        )
    elif model_name == "lgbm":
        if not HAVE_LGBM:
            return None  # skipped
        reg = LGBMRegressor(
            n_estimators=800, learning_rate=0.05, num_leaves=63,
            subsample=0.8, colsample_bytree=0.8, random_state=42, n_jobs=-1
        )
    else:
        raise ValueError("unknown model")

    pipe = Pipeline([("prep", prep), ("reg", reg)])

    y_train_model = maybe_log1p(y_train) if use_log else y_train
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pipe.fit(X_train, y_train_model)

    y_pred_model = pipe.predict(X_test)
    y_pred = inv_log1p(y_pred_model) if use_log else y_pred_model

    r2 = r2_score(y_test, y_pred)
    mae = mean_absolute_error(y_test, y_pred)
    rmse = mean_squared_error(y_test, y_pred, squared=False)
    s_mape = smape(y_test.values, y_pred)

    feat_dim = pipe.named_steps["prep"].fit_transform(X_train).shape[1]
    return {"r2": r2, "mae": mae, "rmse": rmse, "smape": s_mape, "feat_dim": int(feat_dim)}


def main():
    ap = argparse.ArgumentParser(description="Train KNN, RF, XGBoost, LightGBM on combined/processed TikTok dataset (no leakage).")
    ap.add_argument("--csv", required=True, help="Path to combined/processed CSV")
    ap.add_argument("--use-log-target", action="store_true", help="Train on log1p(target) and report metrics in original scale")
    ap.add_argument("--list-features", action="store_true", help="Print the feature columns used")
    args = ap.parse_args()

    df = pd.read_csv(args.csv)

    # Drop create_time_ts entirely if present (per your request)
    if TIME_TS_COL in df.columns:
        df = df.drop(columns=[TIME_TS_COL])
        print("Dropped column:", TIME_TS_COL)

    available_targets = [t for t in TARGETS if t in df.columns]
    if not available_targets:
        raise ValueError(f"No expected targets found. Need any of: {TARGETS}")

    # For KNN we scale numeric; for trees/boosting we don't need scaling.
    preprocessor_knn  = build_preprocessor(df, scale_numeric=True)
    preprocessor_tree = build_preprocessor(df, scale_numeric=False)

    # Optionally list features (after inferring columns)
    if args.list_features:
        base_cols = [c for c in df.columns if c not in TARGETS]
        num_cols = df[base_cols].select_dtypes(include=[np.number]).columns.tolist()
        cat_cols = df[base_cols].select_dtypes(include=["object", "bool", "category"]).columns.tolist()
        if TIME_ISO_COL in cat_cols:
            cat_cols.remove(TIME_ISO_COL)
        time_cols = [TIME_ISO_COL] if TIME_ISO_COL in base_cols else []
        print("\n=== Feature columns (by dtype) ===")
        print("Numeric :", num_cols)
        print("Categorical :", cat_cols)
        print("Time (ISO to seconds) :", time_cols if time_cols else "(none)")

    # Which models to run
    model_names = ["knn", "rf"]
    if HAVE_XGB:
        model_names.append("xgb")
    else:
        print("Note: xgboost not installed, skipping XGBRegressor.")
    if HAVE_LGBM:
        model_names.append("lgbm")
    else:
        print("Note: lightgbm not installed, skipping LGBMRegressor.")

    rows = []
    for target in available_targets:
        # Features: all columns except targets
        X_all = df.drop(columns=[c for c in TARGETS if c in df.columns], errors="ignore")
        y_all = df[target]
        mask = ~y_all.isna()
        X = X_all.loc[mask].copy()
        y = y_all.loc[mask].astype(float).copy()

        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

        # Run each model; use appropriate preprocessor
        for name in model_names:
            prep = preprocessor_knn if name == "knn" else preprocessor_tree
            res = fit_and_eval(name, prep, X_train, X_test, y_train, y_test, args.use_log_target)
            if res is None:
                continue  # skipped due to missing package
            rows.append({
                "target": target,
                "model": name.upper(),
                "n_train": len(X_train),
                "n_test": len(X_test),
                "feat_dim": res["feat_dim"],
                "r2": res["r2"],
                "mae": res["mae"],
                "rmse": res["rmse"],
                "smape%": res["smape"],
            })

    # Pretty print grouped by target
    targets_order = list(dict.fromkeys([r["target"] for r in rows]))
    print("\n=== Model comparison (log-target={} ) ===".format(args.use_log_target))
    print("target        model   n_train  n_test  feat_dim |     r2        mae        rmse     smape%")
    for tgt in targets_order:
        for r in [rr for rr in rows if rr["target"] == tgt]:
            print(f"{r['target']:>12} {r['model']:>7} {r['n_train']:>8} {r['n_test']:>7} {r['feat_dim']:>8} | "
                  f"{r['r2']:>7.4f} {r['mae']:>10,.1f} {r['rmse']:>10,.1f} {r['smape%']:>10.1f}")

if __name__ == "__main__":
    main()
