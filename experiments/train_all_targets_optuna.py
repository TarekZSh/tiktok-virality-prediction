#!/usr/bin/env python3
# train_all_targets_optuna.py

import argparse, warnings, json
from pathlib import Path

import numpy as np
import pandas as pd

from sklearn.model_selection import train_test_split
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.pipeline import Pipeline
from sklearn.impute import SimpleImputer
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.compose import TransformedTargetRegressor
from sklearn.decomposition import PCA
from sklearn.feature_selection import SelectKBest, f_regression

import optuna
from joblib import dump

warnings.filterwarnings("ignore", category=UserWarning)

# ---- REQUIRED: LightGBM + CatBoost ----
try:
    from lightgbm import LGBMRegressor
except Exception as e:
    raise ImportError(
        "LightGBM is required. Install it with `pip install lightgbm`.\n"
        f"Original error: {e}"
    )

try:
    from catboost import CatBoostRegressor
except Exception as e:
    raise ImportError(
        "CatBoost is required. Install it with `pip install catboost`.\n"
        f"Original error: {e}"
    )

# ---- Targets ----
TARGETS = ["play_count", "like_count", "share_count", "comment_count"]
ALIASES = {"comment_coumt": "comment_count"}

NON_FEATURE_ALWAYS = set(TARGETS)
ID_COL_CANDIDATES = ["video_id", "id", "tiktok_id"]

# per-target minimum actual for ratio metrics
RATIO_MIN_BY_TARGET = {
    "play_count":   5000,
    "like_count":   1000,
    "share_count":   500,
    "comment_count": 100,
}

# PCA dims for vmae_* (fixed, can be tuned later if you want)
VMAE_PCA_COMPONENTS = 32

# KBest features (fixed for robustness)
K_BEST = 80

# Optuna trials per model
TRIALS_LGBM = 60
TRIALS_CAT  = 60
TRIALS_HIST = 60


# ---------- Utils ----------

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
    df.insert(0, "video_id", np.arange(len(df)).astype(str))
    return "video_id"


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    for bad, good in ALIASES.items():
        if bad in df.columns and good not in df.columns:
            df = df.rename(columns={bad: good})
    return df


# ---------- Preprocessor builder ----------

def build_preprocessor(df: pd.DataFrame, excluded: set):
    """
    ColumnTransformer:
      - num (non-vmae numeric): imputer+scaler
      - vmae_*: imputer+scaler+PCA
      - cat (non-numeric): imputer+onehot
    """
    features = [c for c in df.columns if c not in excluded and not df[c].isna().all()]

    vmae_cols = [c for c in features if c.startswith("vmae_")]
    num_cols_base = [
        c for c in features
        if pd.api.types.is_numeric_dtype(df[c]) and c not in vmae_cols
    ]
    cat_cols = [c for c in features if c not in num_cols_base and c not in vmae_cols]

    numeric_base = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler()),
    ])

    vmae_pipe = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler()),
        ("pca", PCA(
            n_components=min(VMAE_PCA_COMPONENTS, len(vmae_cols)) if vmae_cols else 1,
            random_state=42,
        )),
    ])

    categorical = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("onehot", OneHotEncoder(
            handle_unknown="ignore",
            min_frequency=5,
            sparse_output=False
        )),
    ])

    transformers = []
    if num_cols_base:
        transformers.append(("num", numeric_base, num_cols_base))
    if vmae_cols:
        transformers.append(("vmae", vmae_pipe, vmae_cols))
    if cat_cols:
        transformers.append(("cat", categorical, cat_cols))

    pre = ColumnTransformer(
        transformers=transformers,
        remainder="drop",
        n_jobs=None,
    )

    return pre


# ---------- Model builders for Optuna ----------

def make_regressor(model_name: str, trial: optuna.Trial):
    if model_name == "LightGBM":
        params = {
            "n_estimators": trial.suggest_int("n_estimators", 400, 1500),
            "learning_rate": trial.suggest_float("learning_rate", 1e-3, 0.2, log=True),
            "num_leaves": trial.suggest_int("num_leaves", 31, 255),
            "max_depth": trial.suggest_int("max_depth", 4, 12),
            "min_child_samples": trial.suggest_int("min_child_samples", 10, 200),
            "subsample": trial.suggest_float("subsample", 0.6, 1.0),
            "colsample_bytree": trial.suggest_float("colsample_bytree", 0.6, 1.0),
            "reg_lambda": trial.suggest_float("reg_lambda", 0.0, 10.0),
            "random_state": 42,
            "n_jobs": -1,
            "verbose": -1,
        }
        return LGBMRegressor(**params)

    if model_name == "CatBoost":
        params = {
            "depth": trial.suggest_int("depth", 4, 10),
            "learning_rate": trial.suggest_float("learning_rate", 1e-3, 0.2, log=True),
            "n_estimators": trial.suggest_int("n_estimators", 400, 1500),
            "l2_leaf_reg": trial.suggest_float("l2_leaf_reg", 1.0, 10.0),
            "loss_function": "RMSE",
            "random_seed": 42,
            "verbose": False,
        }
        return CatBoostRegressor(**params)

    if model_name == "HistGBR":
        params = {
            "max_depth": trial.suggest_int("max_depth", 3, 12),
            "learning_rate": trial.suggest_float("learning_rate", 1e-3, 0.2, log=True),
            "max_iter": trial.suggest_int("max_iter", 300, 1500),
            "l2_regularization": trial.suggest_float("l2_regularization", 1e-8, 1.0, log=True),
            "max_leaf_nodes": trial.suggest_int("max_leaf_nodes", 15, 63),
            "random_state": 42,
        }
        return HistGradientBoostingRegressor(**params)

    raise ValueError(f"Unknown model_name: {model_name}")


def tune_model_for_target(
    model_name: str,
    target: str,
    preprocessor: ColumnTransformer,
    X_tr, X_val, y_tr, y_val,
    n_trials: int,
):

    def objective(trial: optuna.Trial):
        reg = make_regressor(model_name, trial)

        pipe = Pipeline(steps=[
            ("pre", preprocessor),
            ("scale_all", StandardScaler()),
            ("fs", SelectKBest(score_func=f_regression, k=K_BEST)),
            ("reg", reg),
        ])

        model = TransformedTargetRegressor(
            regressor=pipe,
            func=log1p_clip,
            inverse_func=expm1_clip,
        )

        model.fit(X_tr, y_tr)
        y_pred = model.predict(X_val)
        y_pred = np.clip(y_pred, 0, None)
        rmsle = float(np.sqrt(
            mean_squared_error(
                np.log1p(y_val),
                np.log1p(y_pred),
            )
        ))
        return rmsle

    study = optuna.create_study(direction="minimize", study_name=f"{target}_{model_name}")
    study.optimize(objective, n_trials=n_trials)

    return study


def build_final_model(
    model_name: str,
    best_params: dict,
    preprocessor: ColumnTransformer,
    X_train, y_train,
):

    # rebuild regressor from best params
    class DummyTrial:
        def __init__(self, params):
            self._params = params
        def suggest_int(self, name, *args, **kwargs):
            return int(self._params[name])
        def suggest_float(self, name, *args, **kwargs):
            return float(self._params[name])

    reg = make_regressor(model_name, DummyTrial(best_params))

    pipe = Pipeline(steps=[
        ("pre", preprocessor),
        ("scale_all", StandardScaler()),
        ("fs", SelectKBest(score_func=f_regression, k=K_BEST)),
        ("reg", reg),
    ])

    model = TransformedTargetRegressor(
        regressor=pipe,
        func=log1p_clip,
        inverse_func=expm1_clip,
    )
    model.fit(X_train, y_train)
    return model


# ---------- Main ----------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, help="Path to processed TikTok CSV")
    ap.add_argument("--outdir", default="results_optuna", help="Directory to write outputs")
    ap.add_argument("--test-size", type=float, default=0.2)
    ap.add_argument("--random-state", type=int, default=42)
    args = ap.parse_args()

    outdir = Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    models_dir = outdir / "models"
    models_dir.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(args.csv)
    df = normalize_columns(df)

    id_col = find_video_id_column(df)

    # ensure all TARGETS exist
    for t in TARGETS:
        if t not in df.columns:
            df[t] = np.nan

    all_pred_rows = []
    all_metric_rows = []
    meta_info = []

    print("Training on targets:", ", ".join(TARGETS))
    print(f"Found {len(df)} rows. ID column: {id_col}")
    print()

    for target in TARGETS:
        sub = df[~df[target].isna()].copy()
        if sub.empty:
            print(f"[WARN] Skipping {target}: no rows with non-missing target.")
            continue

        excluded = set(NON_FEATURE_ALWAYS) | {id_col}
        pre = build_preprocessor(sub, excluded)

        X = sub.drop(columns=list(excluded))
        y = sub[target].astype(float)
        vid = sub[id_col].astype(str)

        # outer train/test split
        X_train, X_test, y_train, y_test, vid_train, vid_test = train_test_split(
            X, y, vid,
            test_size=args.test_size,
            random_state=args.random_state,
            stratify=None,
        )

        # inner train/val for Optuna
        X_tr, X_val, y_tr, y_val = train_test_split(
            X_train, y_train,
            test_size=0.2,
            random_state=args.random_state,
            stratify=None,
        )

        print(f"=== Target: {target} (train={len(X_train)}, test={len(X_test)}) ===")

        tuned_models = {}
        tuned_studies = {}

        # --- Optuna tuning for each model type ---
        for model_name, n_trials in [
            ("LightGBM", TRIALS_LGBM),
            ("CatBoost", TRIALS_CAT),
            ("HistGBR", TRIALS_HIST),
        ]:
            print(f"\n[Optuna] Tuning {model_name} for target={target} ...")
            study = tune_model_for_target(
                model_name, target, pre, X_tr, X_val, y_tr, y_val, n_trials=n_trials
            )
            tuned_studies[model_name] = study
            print(f"[Optuna] Best {model_name} RMSE={study.best_value:.3f}")
            print(f"[Optuna] Best params: {study.best_params}")

            # build final model on full training (X_train)
            best_model = build_final_model(
                model_name,
                study.best_params,
                pre,
                X_train,
                y_train,
            )
            tuned_models[model_name] = best_model

            # save model
            model_path = models_dir / f"{target}_{model_name}.pkl"
            dump(best_model, model_path)
            print(f"[SAVE] {model_name} for {target} → {model_path}")

        # --- Evaluate each tuned model on test ---
        ratio_min_actual = float(RATIO_MIN_BY_TARGET.get(target, 0.0))

        def compute_metrics(y_true, y_pred):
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

        best_rmse = float("inf")
        best_name = None
        preds_per_model = {}

        for model_name, model in tuned_models.items():
            y_pred_te = model.predict(X_test)
            preds_per_model[model_name] = y_pred_te

            m_te = compute_metrics(y_test, y_pred_te)

            if m_te["RMSE"] < best_rmse:
                best_rmse = m_te["RMSE"]
                best_name = model_name

            def _fmt(x):
                return float(x) if x == x else float("nan")

            print(f"\nModel: {model_name}")
            print(
                f"  Test : RMSE={m_te['RMSE']:.3f} | MAE={m_te['MAE']:.3f} | R²={m_te['R2']:.4f} | "
                f"RMSLE={m_te['RMSLE']:.4f} | sMAPE={m_te['sMAPE_%']:.2f}% | MAPE={m_te['MAPE_%']:.2f}% | "
                f"MeanPred/Actual={m_te['MeanPredOverActual']:.3f} | "
                f"RatioMean(>= {ratio_min_actual:.0f})={_fmt(m_te['RatioMean']):.3f} | "
                f"r={_fmt(m_te['PearsonR']):.3f}"
            )

            all_metric_rows.append({
                "target": target, "model": model_name, "split": "test", **m_te
            })

            all_pred_rows.extend([
                {
                    "video_id": v,
                    "target": target,
                    "model": model_name,
                    "split": "test",
                    "y_true": float(yt),
                    "y_pred": float(yp),
                }
                for v, yt, yp in zip(vid_test, y_test, y_pred_te)
            ])

        # --- Simple equal-weight ensemble of 3 tuned models ---
        if len(preds_per_model) == 3:
            names = sorted(preds_per_model.keys())
            y_ens = (preds_per_model[names[0]] +
                     preds_per_model[names[1]] +
                     preds_per_model[names[2]]) / 3.0

            m_ens = compute_metrics(y_test, y_ens)

            print(f"\nEnsemble[{', '.join(names)}]")
            print(f"  Test : RMSE={m_ens['RMSE']:.3f} | MAE={m_ens['MAE']:.3f} | "
                  f"R²={m_ens['R2']:.4f} | RMSLE={m_ens['RMSLE']:.4f}")

            all_metric_rows.append({
                "target": target, "model": "Ensemble", "split": "test", **m_ens
            })

            all_pred_rows.extend([
                {
                    "video_id": v,
                    "target": target,
                    "model": "Ensemble",
                    "split": "test",
                    "y_true": float(yt),
                    "y_pred": float(yp),
                }
                for v, yt, yp in zip(vid_test, y_test, y_ens)
            ])

            # Save ensemble metadata (just equal weights + underlying models)
            ens_meta = {
                "target": target,
                "models": names,
                "weights": [1/3, 1/3, 1/3],
                "note": "Ensemble = simple average of tuned LightGBM, CatBoost, HistGBR",
            }
            meta_info.append(ens_meta)
            with open(models_dir / f"{target}_ensemble.json", "w", encoding="utf-8") as f:
                json.dump(ens_meta, f, indent=2)

        print(f"\n→ Best single model for {target} by Test RMSE: {best_name} (RMSE={best_rmse:.3f})\n")

    # ---- Save outputs ----
    pred_df = pd.DataFrame(all_pred_rows)
    met_df = pd.DataFrame(all_metric_rows)

    pred_path = outdir / "predictions_all.csv"
    met_path = outdir / "metrics_summary.csv"
    pred_df.to_csv(pred_path, index=False)
    met_df.to_csv(met_path, index=False)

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
    best_path = outdir / "best_models_by_target.csv"
    best_by_target.to_csv(best_path, index=False)

    meta_path = outdir / "ensembles_summary.json"
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta_info, f, indent=2)

    print(f"Saved TEST predictions → {pred_path}")
    print(f"Saved TEST metrics     → {met_path}")
    print(f"Saved best table       → {best_path}")
    print(f"Saved ensemble meta    → {meta_path}")
    print(f"Saved tuned models     → {models_dir}")


if __name__ == "__main__":
    main()
