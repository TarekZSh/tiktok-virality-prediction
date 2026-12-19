#!/usr/bin/env python3
# train_knn_tiktok.py — auto features + FE + (opt) LGBM/KNN/RF tuning + FS sweep + pretty output + CSV of predictions
import argparse
import numpy as np
import pandas as pd

from typing import Optional, Tuple, List, Dict

from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.metrics import r2_score, mean_absolute_error, mean_squared_error
from sklearn.model_selection import train_test_split, KFold, TimeSeriesSplit
from sklearn.neighbors import KNeighborsRegressor
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler, FunctionTransformer
from sklearn.ensemble import RandomForestRegressor
from sklearn.feature_selection import SelectKBest, f_regression, mutual_info_regression, SelectFromModel
from sklearn.base import clone



def _rmse(y_true, y_pred):
    """
    Backward-compatible RMSE:
    - New sklearn: mean_squared_error(..., squared=False)
    - Old sklearn:   mean_squared_error(...) then sqrt it
    """
    try:
        return mean_squared_error(y_true, y_pred, squared=False)
    except TypeError:
        return np.sqrt(mean_squared_error(y_true, y_pred))


# Optional LightGBM
HAVE_LGBM = False
try:
    from lightgbm import LGBMRegressor
    HAVE_LGBM = True
except Exception:
    HAVE_LGBM = False

# Optional Optuna
HAVE_OPTUNA = False
try:
    import optuna
    HAVE_OPTUNA = True
except Exception:
    HAVE_OPTUNA = False

# Optional GridSearchCV (fallback for KNN tuning)
from sklearn.model_selection import GridSearchCV

# Targets we predict
TARGETS = ["play_count", "like_count", "comment_count", "share_count"]

# Likely time column
TIME_COL = "create_time_iso"

# Columns to exclude as IDs/URLs if present
ID_LIKE_COLS = {"video_id", "watch_url", "username"}

# Candidate numeric columns we may build interactions from if present
INTERACTION_NUMERICS_CANDIDATES = [
    "creator_followers", "creator_video_count", "creator_total_likes",
    "avg_likes_per_video", "video_duration_sec",
    "tempo_bpm", "pace_motion", "pace_cuts", "duration_sec_merge",
    "music_uses_count", "caption_wc", "hashtags_count"
]

# ---------- metrics ----------
def smape(y_true, y_pred):
    y_true = np.asarray(y_true, dtype=float)
    y_pred = np.asarray(y_pred, dtype=float)
    denom = (np.abs(y_true) + np.abs(y_pred)) / 2.0
    mask = denom != 0
    out = np.zeros_like(y_true, dtype=float)
    out[mask] = np.abs(y_true[mask] - y_pred[mask]) / denom[mask]
    return 100 * np.mean(out)

def mean_median_pred_over_actual(y_true, y_pred, min_actual=0.0):
    y_true = np.asarray(y_true, dtype=float)
    y_pred = np.asarray(y_pred, dtype=float)
    mask = y_true >= float(min_actual)
    n_used = int(mask.sum())
    n_skipped = int((~mask).sum())
    if n_used == 0:
        return np.nan, np.nan, n_used, n_skipped
    ratio = y_pred[mask] / y_true[mask]
    return float(np.mean(ratio)), float(np.median(ratio)), n_used, n_skipped

# ---------- lightweight feature engineering (safe: no target leakage) ----------
def add_safe_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    if "hashtags" in df.columns and "hashtags_count" not in df.columns:
        df["hashtags_count"] = (
            df["hashtags"].astype(str)
            .str.replace(r"[,\[\]]", " ", regex=True)
            .str.findall(r"#\w+")
            .apply(len)
        )
    if "caption" in df.columns and "caption_word_count" not in df.columns:
        df["caption_word_count"] = df["caption"].astype(str).str.split().apply(len)
        df["caption_wc"] = df["caption_word_count"]

    numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
    for col in numeric_cols:
        if col in TARGETS:
            continue
        if col.startswith("log1p_"):
            continue
        s = df[col].astype(float)
        if (s > 0).sum() > max(10, int(0.05 * len(s))):
            skew = s.skew()
            if np.isfinite(skew) and abs(skew) > 1.0:
                df[f"log1p_{col}"] = np.log1p(s.clip(lower=0))

    present = [c for c in INTERACTION_NUMERICS_CANDIDATES if c in df.columns]
    core = []
    for name in ["creator_followers", "avg_likes_per_video", "video_duration_sec",
                 "tempo_bpm", "pace_motion", "music_uses_count"]:
        if name in present:
            core.append(name)
    for c in present:
        if len(core) >= 6:
            break
        if c not in core:
            core.append(c)
    for i in range(len(core)):
        for j in range(i + 1, min(len(core), i + 3)):
            a, b = core[i], core[j]
            new_name = f"ix_{a}__{b}"
            if new_name not in df.columns:
                try:
                    df[new_name] = df[a].astype(float) * df[b].astype(float)
                except Exception:
                    pass
    return df

# ---------- preprocessing (auto-detect) ----------
def build_preprocessor_dynamic(df, scale_numeric=True):
    base_cols = [c for c in df.columns if c not in TARGETS]
    base_cols = [c for c in base_cols if c not in ID_LIKE_COLS]

    numeric_cols = df[base_cols].select_dtypes(include=[np.number]).columns.tolist()
    categorical_cols = df[base_cols].select_dtypes(include=["object", "bool", "category"]).columns.tolist()

    if TIME_COL in categorical_cols:
        categorical_cols.remove(TIME_COL)
    has_time = TIME_COL in base_cols

    transformers = []

    if numeric_cols:
        transformers.append((
            "num",
            Pipeline([
                ("imputer", SimpleImputer(strategy="median")),
                ("scale", StandardScaler()) if scale_numeric else ("passthrough", "passthrough")
            ]),
            numeric_cols
        ))

    if has_time:
        transformers.append((
            "time",
            Pipeline([
                ("iso_to_ts", FunctionTransformer(
                    lambda x: pd.to_datetime(x.squeeze(), errors="coerce").astype("int64", copy=False) / 1e9,
                    validate=False
                )),
                ("reshape", FunctionTransformer(lambda x: x.to_frame(), validate=False)),
                ("imputer", SimpleImputer(strategy="median")),
                ("scale", StandardScaler()) if scale_numeric else ("passthrough", "passthrough")
            ]),
            [TIME_COL]
        ))

    if categorical_cols:
        try:
            ohe = OneHotEncoder(handle_unknown="ignore", sparse_output=False)
        except TypeError:
            ohe = OneHotEncoder(handle_unknown="ignore", sparse=False)
        transformers.append((
            "cat",
            Pipeline([
                ("fillna", FunctionTransformer(lambda X: pd.DataFrame(X).fillna("NA"), validate=False)),
                ("onehot", ohe)
            ]),
            categorical_cols
        ))

    return ColumnTransformer(transformers=transformers, remainder="drop", sparse_threshold=0.0)

# ---------- feature selection (manual choice) ----------
def build_feature_selector(args):
    if args.fs == "none":
        return ("none", None)
    if args.fs == "kbest":
        score_func = mutual_info_regression if args.kbest_score == "mi" else f_regression
        return ("kbest", SelectKBest(score_func=score_func, k=args.kbest_k))
    if args.fs == "model":
        est = RandomForestRegressor(
            n_estimators=300, max_depth=None, n_jobs=-1, random_state=123
        )
        return ("model", SelectFromModel(estimator=est, threshold=args.model_fs_threshold))
    return ("none", None)

# ---------- auto-FS helpers ----------
def _parse_k_grid(fs_k_grid_str: str, n_features_after_prep: int) -> List:
    out = []
    for tok in fs_k_grid_str.split(","):
        tok = tok.strip().lower()
        if tok == "all":
            out.append("all")
        else:
            try:
                k = int(tok)
                if k >= 1:
                    out.append(min(k, n_features_after_prep))
            except Exception:
                pass
    if not out:
        out = ["all", min(32, n_features_after_prep), min(64, n_features_after_prep)]
    seen = set(); uniq = []
    for v in out:
        if v not in seen:
            seen.add(v); uniq.append(v)
    return uniq

def _get_feature_names_after_preprocessor(prep: ColumnTransformer, X: pd.DataFrame) -> List[str]:
    try:
        return list(prep.get_feature_names_out())
    except Exception:
        names = []
        for name, trans, cols in prep.transformers_:
            if name == "remainder":
                continue
            try:
                if hasattr(trans, "get_feature_names_out"):
                    fn = trans.get_feature_names_out(cols)
                elif isinstance(trans, Pipeline):
                    last = trans.steps[-1][1]
                    if hasattr(last, "get_feature_names_out"):
                        fn = last.get_feature_names_out(cols)
                    else:
                        fn = [f"{name}__{c}" for c in (cols if isinstance(cols, list) else [cols])]
                else:
                    fn = [f"{name}__{c}" for c in (cols if isinstance(cols, list) else [cols])]
                names.extend(list(map(str, fn)))
            except Exception:
                if isinstance(cols, list):
                    names.extend([f"{name}__{c}" for c in cols])
                else:
                    names.append(f"{name}__{cols}")
        if not names:
            Xp = prep.fit_transform(X.iloc[: min(200, len(X))])
            return [f"f{i}" for i in range(Xp.shape[1])]
        return names

# ---------- NEW: robust names & k-grid for CV FS ----------
def _robust_feature_names(prep_fitted: ColumnTransformer, X_ref: pd.DataFrame, n_cols_actual: int) -> List[str]:
    names = []
    try:
        names = list(prep_fitted.get_feature_names_out())
    except Exception:
        pass
    if not names or len(names) != n_cols_actual:
        names = [f"f{i}" for i in range(n_cols_actual)]
    return names

def _adaptive_k_grid(n_features: int) -> List[int]:
    if n_features <= 20:
        return list(range(2, n_features + 1))
    bases = [8, 12, 16, 24, 32, 42, 48, 50, 56]
    ks = [k for k in bases if 2 <= k < n_features]
    fracs = [0.2, 0.33, 0.5, 0.67, 0.8, 0.9]
    ks += [int(max(2, round(n_features * f))) for f in fracs if int(round(n_features * f)) < n_features]
    ks.append(n_features)
    ks = sorted(set(ks))
    return ks

# ---------- NEW: per-selector training & evaluation (used in CV sweep) ----------
def _eval_models_for_selector(
    X_tr, X_va, y_tr, y_va,
    preprocessor: ColumnTransformer,
    selector,
    use_log_target: bool,
    gbm_objective: str,
    tweedie_variance_power: float,
    knn_neighbors: int,
) -> Dict[str, Dict[str, float]]:
    results: Dict[str, Dict[str, float]] = {}

    # KNN
    knn = KNeighborsRegressor(n_neighbors=knn_neighbors, weights="distance", p=2)
    steps = [("prep", clone(preprocessor))]
    if selector is not None:
        steps.append(("fs", clone(selector)))
    steps.append(("reg", knn))
    pipe = Pipeline(steps)
    y_tr_knn = maybe_log1p(y_tr) if use_log_target else y_tr
    pipe.fit(X_tr, y_tr_knn)
    pred = pipe.predict(X_va)
    pred = inv_log1p(pred) if use_log_target else pred
    results["KNN"] = {
        "R2": r2_score(y_va, pred),
        "RMSE": _rmse(y_va, pred),
        "MAE": mean_absolute_error(y_va, pred),
        "SMAPE": smape(y_va.values, pred),
    }

    # RF
    rf = RandomForestRegressor(
        n_estimators=600, max_depth=20, min_samples_leaf=5, min_samples_split=10,
        n_jobs=-1, random_state=42
    )
    steps = [("prep", clone(preprocessor))]
    if selector is not None:
        steps.append(("fs", clone(selector)))
    steps.append(("reg", rf))
    pipe = Pipeline(steps)
    y_tr_rf = maybe_log1p(y_tr) if use_log_target else y_tr
    pipe.fit(X_tr, y_tr_rf)
    pred = pipe.predict(X_va)
    pred = inv_log1p(pred) if use_log_target else pred
    results["RF"] = {
        "R2": r2_score(y_va, pred),
        "RMSE": _rmse(y_va, pred),
        "MAE": mean_absolute_error(y_va, pred),
        "SMAPE": smape(y_va.values, pred),
    }
    rf_pred = pred.copy()

    # LGBM
    lgbm_pred = None
    if HAVE_LGBM:
        common = dict(
            learning_rate=0.05, n_estimators=1200, num_leaves=127, max_depth=-1,
            min_data_in_leaf=10, max_bin=255,
            feature_fraction=1.0, bagging_fraction=1.0, bagging_freq=0,
            random_state=42, n_jobs=-1, verbosity=-1
        )
        if gbm_objective == "poisson":
            lgbm = LGBMRegressor(objective="poisson", **common)
        else:
            lgbm = LGBMRegressor(objective="tweedie", tweedie_variance_power=tweedie_variance_power, **common)
        steps = [("prep", clone(preprocessor))]
        if selector is not None:
            steps.append(("fs", clone(selector)))
        steps.append(("reg", lgbm))
        pipe = Pipeline(steps)
        pipe.fit(X_tr, y_tr)  # raw scale
        lgbm_pred = pipe.predict(X_va)
        results["LGBM"] = {
            "R2": r2_score(y_va, lgbm_pred),
            "RMSE": _rmse(y_va, lgbm_pred),
            "MAE": mean_absolute_error(y_va, lgbm_pred),
            "SMAPE": smape(y_va.values, lgbm_pred),
        }

    # Ensemble
    if HAVE_LGBM and lgbm_pred is not None:
        ens = (rf_pred + lgbm_pred) / 2.0
        results["ENS"] = {
            "R2": r2_score(y_va, ens),
            "RMSE": _rmse(y_va, ens),
            "MAE": mean_absolute_error(y_va, ens),
            "SMAPE": smape(y_va.values, ens),
        }

    return results

# ---------- NEW: RF tuning (Optuna if available, else small grid) ----------
def tune_rf_with_optuna(X_train, y_train, args, prep, selector):
    if args.use_log_target:
        y_train_model = pd.Series(maybe_log1p(y_train.values), index=y_train.index)
        invert_needed = True
    else:
        y_train_model = y_train
        invert_needed = False

    def build_pipe(**p):
        steps = [("prep", prep)]
        if selector is not None:
            steps.append(("fs", clone(selector)))
        rf = RandomForestRegressor(
            n_estimators=p.get("n_estimators", 600),
            max_depth=p.get("max_depth", 20),
            min_samples_leaf=p.get("min_samples_leaf", 5),
            min_samples_split=p.get("min_samples_split", 10),
            max_features=p.get("max_features", "sqrt"),
            n_jobs=-1, random_state=42
        )
        steps.append(("reg", rf))
        return Pipeline(steps)

    kf = KFold(n_splits=3, shuffle=True, random_state=123)

    if HAVE_OPTUNA and args.tune_rf:
        def objective(trial):
            params = {
                "n_estimators": trial.suggest_int("n_estimators", 300, 1200),
                "max_depth": trial.suggest_int("max_depth", 8, 28),
                "min_samples_leaf": trial.suggest_int("min_samples_leaf", 1, 8),
                "min_samples_split": trial.suggest_int("min_samples_split", 2, 16),
                "max_features": trial.suggest_categorical("max_features", ["sqrt", "log2", 0.4, 0.6, 0.8]),
            }
            pipe = build_pipe(**params)
            scores = []
            for tr_idx, va_idx in kf.split(X_train):
                X_tr, X_va = X_train.iloc[tr_idx], X_train.iloc[va_idx]
                y_tr, y_va = y_train_model.iloc[tr_idx], y_train.iloc[va_idx]
                pipe.fit(X_tr, y_tr)
                pred_m = pipe.predict(X_va)
                pred = inv_log1p(pred_m) if invert_needed else pred_m
                scores.append(r2_score(y_va, pred))
            return float(np.mean(scores))

        study = optuna.create_study(direction="maximize")
        study.optimize(objective, n_trials=args.tune_rf_trials, show_progress_bar=False)
        print(f"[tune] Best RF params: {study.best_params}", flush=True)
        return study.best_params

    # Grid fallback
    if args.tune_rf:
        grid = {
            "n_estimators": [300, 600, 900],
            "max_depth": [12, 20, None],
            "min_samples_leaf": [1, 3, 5],
            "min_samples_split": [2, 6, 10],
            "max_features": ["sqrt", "log2", 0.6],
        }
        best = {"score": -1e9, "params": None}
        import itertools
        for vals in itertools.product(*grid.values()):
            params = dict(zip(grid.keys(), vals))
            pipe = build_pipe(**params)
            scores = []
            for tr_idx, va_idx in kf.split(X_train):
                X_tr, X_va = X_train.iloc[tr_idx], X_train.iloc[va_idx]
                y_tr, y_va = y_train_model.iloc[tr_idx], y_train.iloc[va_idx]
                pipe.fit(X_tr, y_tr)
                pred_m = pipe.predict(X_va)
                pred = inv_log1p(pred_m) if invert_needed else pred_m
                scores.append(r2_score(y_va, pred))
            mean_score = float(np.mean(scores))
            if mean_score > best["score"]:
                best = {"score": mean_score, "params": params}
        print(f"[tune] Best RF params (Grid): {best['params']} (R2={best['score']:.4f})", flush=True)
        return best["params"]
    return None

# ---------- NEW: CV feature selection sweep ----------
def _select_topk_and_eval_cv(
    X: pd.DataFrame,
    y: pd.Series,
    preprocessor: ColumnTransformer,
    score_func_name: str,
    use_log_target: bool,
    selection_metric: str,
    gbm_objective: str,
    tweedie_variance_power: float,
    knn_neighbors: int,
    cv_folds: int,
    time_series_cv: bool,
) -> Tuple[int, List[str], Dict[int, Dict[str, Dict[str, float]]]]:
    splitter = TimeSeriesSplit(n_splits=cv_folds) if time_series_cv else KFold(n_splits=cv_folds, shuffle=True, random_state=2025)

    prep_full = clone(preprocessor).fit(X)
    Xp_full = prep_full.transform(X)
    n_features_full = Xp_full.shape[1]
    feat_names_full = _robust_feature_names(prep_full, X, n_features_full)

    ks = _adaptive_k_grid(n_features_full)
    score_func = mutual_info_regression if score_func_name == "mi" else f_regression

    fold_metrics_by_k: Dict[int, List[Dict[str, Dict[str, float]]]] = {k: [] for k in ks}

    for fold_idx, (tr, va) in enumerate(splitter.split(X)):
        X_tr, X_va = X.iloc[tr], X.iloc[va]
        y_tr, y_va = y.iloc[tr], y.iloc[va]

        prep = clone(preprocessor).fit(X_tr)
        Xp_tr = prep.transform(X_tr)

        for k in ks:
            if k < Xp_tr.shape[1]:
                selector = SelectKBest(score_func=score_func, k=k)
                selector.fit(Xp_tr, y_tr.values.astype(float))
            else:
                selector = None  # "all"

            metrics = _eval_models_for_selector(
                X_tr, X_va, y_tr, y_va,
                preprocessor=prep,
                selector=selector,
                use_log_target=use_log_target,
                gbm_objective=gbm_objective,
                tweedie_variance_power=tweedie_variance_power,
                knn_neighbors=knn_neighbors,
            )
            fold_metrics_by_k[k].append(metrics)

    metrics_by_k: Dict[int, Dict[str, Dict[str, float]]] = {}
    for k, folds in fold_metrics_by_k.items():
        agg: Dict[str, Dict[str, float]] = {}
        all_models = set().union(*[set(m.keys()) for m in folds]) if folds else set()
        for model in all_models:
            R2s, RMSEs, MAEs, SMAPEs = [], [], [], []
            for fm in folds:
                if model in fm:
                    R2s.append(fm[model]["R2"])
                    RMSEs.append(fm[model]["RMSE"])
                    MAEs.append(fm[model]["MAE"])
                    SMAPEs.append(fm[model]["SMAPE"])
            if R2s:
                agg[model] = {
                    "R2": float(np.mean(R2s)),
                    "RMSE": float(np.mean(RMSEs)),
                    "MAE": float(np.mean(MAEs)),
                    "SMAPE": float(np.mean(SMAPEs)),
                }
        metrics_by_k[k] = agg

    def agg_score(k: int) -> float:
        m = metrics_by_k[k]
        if selection_metric == "ensemble" and "ENS" in m:
            return m["ENS"]["R2"]
        r2s = [v["R2"] for v in m.values()]
        return float(np.mean(r2s)) if r2s else -1e9

    best_k = max(ks, key=agg_score)

    if best_k < n_features_full:
        selector_full = SelectKBest(score_func=score_func, k=best_k)
        selector_full.fit(Xp_full, y.values.astype(float))
        mask = selector_full.get_support()
        best_features = np.array(feat_names_full)[mask].tolist()
    else:
        best_features = feat_names_full[:]

    return best_k, best_features, metrics_by_k

def print_k_sweep(metrics_by_k: Dict[int, Dict[str, Dict[str, float]]]):
    rows = []
    for k, mm in metrics_by_k.items():
        row = {"k": k}
        for model_name, stats in mm.items():
            row[f"{model_name}_R2"] = stats["R2"]
        r2_vals = [v["R2"] for v in mm.values()]
        row["AVG_R2"] = float(np.mean(r2_vals)) if r2_vals else np.nan
        row["ENS_R2"] = mm.get("ENS", {}).get("R2", np.nan)
        rows.append(row)
    df = pd.DataFrame(rows).sort_values("k")
    with pd.option_context('display.max_columns', None, 'display.width', 160):
        print("\n=== CV K-sweep summary (higher R² is better) ===")
        print(df.to_string(index=False))

# ---------- log helpers ----------
def maybe_log1p(y):
    y = np.asarray(y)
    y = np.clip(y, a_min=0, a_max=None)
    return np.log1p(y)

def inv_log1p(yhat):
    return np.expm1(yhat)

# ---------- KNN tuning (Optuna / Grid fallback) ----------
def tune_knn_with_optuna(X_train, y_train, args, prep, selector):
    safe_selector = clone(selector) if selector is not None else None
    if safe_selector is not None:
        try:
            prep_tmp = clone(prep)
            n_fit = min(len(X_train), 500)
            X_prep_probe = prep_tmp.fit_transform(X_train.iloc[:n_fit])
            n_features_after_prep = X_prep_probe.shape[1]
            if isinstance(safe_selector, SelectKBest):
                k = safe_selector.k
                if isinstance(k, int) and k > n_features_after_prep:
                    safe_selector = SelectKBest(score_func=safe_selector.score_func, k="all")
                    print(f"[tune] Adjusted SelectKBest k to 'all' (n_features={n_features_after_prep}).", flush=True)
        except Exception as e:
            print(f"[tune] Could not probe feature count for FS safety: {e}", flush=True)

    def build_pipe(n_neighbors=25, weights="distance", p=2):
        steps = [("prep", prep)]
        if safe_selector is not None:
            steps.append(("fs", clone(safe_selector)))
        steps.append(("reg", KNeighborsRegressor(n_neighbors=n_neighbors, weights=weights, p=p)))
        return Pipeline(steps)

    if args.use_log_target:
        y_train_model = pd.Series(maybe_log1p(y_train.values), index=y_train.index)
        invert_needed = True
    else:
        y_train_model = y_train
        invert_needed = False

    kf = KFold(n_splits=3, shuffle=True, random_state=123)
    max_k_bound = max(5, min(len(X_train) - 1, max(75, int(np.sqrt(len(X_train))) * 3)))

    if HAVE_OPTUNA:
        def objective(trial):
            params = {
                "n_neighbors": trial.suggest_int("n_neighbors", 3, max_k_bound),
                "weights": trial.suggest_categorical("weights", ["uniform", "distance"]),
                "p": trial.suggest_categorical("p", [1, 2]),
            }
            pipe = build_pipe(**params)
            scores = []
            for tr_idx, va_idx in kf.split(X_train):
                X_tr, X_va = X_train.iloc[tr_idx], X_train.iloc[va_idx]
                y_tr, y_va = y_train_model.iloc[tr_idx], y_train.iloc[va_idx]
                pipe.fit(X_tr, y_tr)
                pred_model = pipe.predict(X_va)
                pred = inv_log1p(pred_model) if invert_needed else pred_model
                scores.append(r2_score(y_va, pred))
            return float(np.mean(scores))

        study = optuna.create_study(direction="maximize")
        study.optimize(objective, n_trials=args.tune_knn_trials, show_progress_bar=False)
        print(f"[tune] Best KNN params: {study.best_params}", flush=True)
        return study.best_params

    print("[note] Optuna not available; using GridSearchCV-style manual CV for KNN.", flush=True)
    try:
        k_grid = [int(v) for v in args.knn_k_grid.split(",") if v.strip()]
        k_grid = sorted({max(3, min(k, max_k_bound)) for k in k_grid})
        if not k_grid:
            k_grid = [3, 5, 10, 15, 20, 30, 40, 50]
    except Exception:
        k_grid = [3, 5, 10, 15, 20, 30, 40, 50]
    k_grid = [k for k in k_grid if 3 <= k <= max_k_bound]
    if not k_grid:
        k_grid = list(range(3, min(max_k_bound, 50) + 1, 2))

    best = {"score": -1e9, "params": None}
    for n in k_grid:
        for w in ["uniform", "distance"]:
            for p in [1, 2]:
                pipe = build_pipe(n_neighbors=n, weights=w, p=p)
                scores = []
                for tr_idx, va_idx in kf.split(X_train):
                    X_tr, X_va = X_train.iloc[tr_idx], X_train.iloc[va_idx]
                    y_tr, y_va = y_train_model.iloc[tr_idx], y_train.iloc[va_idx]
                    pipe.fit(X_tr, y_tr)
                    pred_model = pipe.predict(X_va)
                    pred = inv_log1p(pred_model) if invert_needed else pred_model
                    scores.append(r2_score(y_va, pred))
                mean_score = float(np.mean(scores))
                if mean_score > best["score"]:
                    best = {"score": mean_score, "params": {"n_neighbors": n, "weights": w, "p": p}}
    print(f"[tune] Best KNN params (Grid): {best['params']} (R2={best['score']:.4f})", flush=True)
    return best["params"]

# ---------- LGBM tuning with Optuna (optional) ----------
def tune_lgbm_with_optuna(X_train, y_train, args, prep, selector):
    if not (HAVE_LGBM and HAVE_OPTUNA):
        print("[note] Optuna or LightGBM not installed; skipping tuning.", flush=True)
        return None

    def objective(trial):
        params = {
            "objective": "poisson" if args.gbm_objective == "poisson" else "tweedie",
            "tweedie_variance_power": trial.suggest_float("tweedie_variance_power", 1.1, 1.9) if args.gbm_objective == "tweedie" else None,
            "learning_rate": trial.suggest_float("learning_rate", 0.02, 0.15, log=True),
            "n_estimators": trial.suggest_int("n_estimators", 600, 2500),
            "num_leaves": trial.suggest_int("num_leaves", 31, 255),
            "max_depth": trial.suggest_int("max_depth", -1, 16),
            "min_data_in_leaf": trial.suggest_int("min_data_in_leaf", 5, 40),
            "min_gain_to_split": trial.suggest_float("min_gain_to_split", 0.0, 0.1),
            "feature_fraction": trial.suggest_float("feature_fraction", 0.8, 1.0),
            "bagging_fraction": trial.suggest_float("bagging_fraction", 0.8, 1.0),
            "bagging_freq": trial.suggest_int("bagging_freq", 0, 5),
            "max_bin": trial.suggest_int("max_bin", 128, 255),
            "lambda_l1": trial.suggest_float("lambda_l1", 0.0, 2.0),
            "lambda_l2": trial.suggest_float("lambda_l2", 0.0, 2.0),
            "random_state": 42,
            "n_jobs": -1,
            "verbosity": -1
        }
        if params["objective"] != "tweedie":
            params.pop("tweedie_variance_power", None)

        steps = [("prep", prep)]
        if selector is not None:
            steps.append(("fs", clone(selector)))
        steps.append(("reg", LGBMRegressor(**params)))
        pipe = Pipeline(steps)

        kf = KFold(n_splits=3, shuffle=True, random_state=123)
        scores = []
        for tr_idx, va_idx in kf.split(X_train):
            X_tr, X_va = X_train.iloc[tr_idx], X_train.iloc[va_idx]
            y_tr, y_va = y_train.iloc[tr_idx], y_train.iloc[va_idx]
            pipe.fit(X_tr, y_tr)
            pred = pipe.predict(X_va)
            scores.append(r2_score(y_va, pred))
        return np.mean(scores)

    study = optuna.create_study(direction="maximize")
    study.optimize(objective, n_trials=args.tune_trials, show_progress_bar=False)
    print(f"[tune] Best LGBM params: {study.best_params}", flush=True)
    return study.best_params

# ---------- fit & eval ----------
def fit_and_eval(model_name, prep, selector, X_train, X_test, y_train, y_test, args, tuned_lgbm_params=None, tuned_knn_params=None, tuned_rf_params=None):
    if model_name == "knn":
        if tuned_knn_params is not None:
            reg = KNeighborsRegressor(
                n_neighbors=tuned_knn_params.get("n_neighbors", args.knn_k),
                weights=tuned_knn_params.get("weights", "distance"),
                p=tuned_knn_params.get("p", 2),
            )
        else:
            reg = KNeighborsRegressor(n_neighbors=args.knn_k, weights="distance", p=2)

    elif model_name == "rf":
        if tuned_rf_params is not None:
            reg = RandomForestRegressor(
                n_estimators=tuned_rf_params.get("n_estimators", 600),
                max_depth=tuned_rf_params.get("max_depth", 20),
                min_samples_leaf=tuned_rf_params.get("min_samples_leaf", 5),
                min_samples_split=tuned_rf_params.get("min_samples_split", 10),
                max_features=tuned_rf_params.get("max_features", "sqrt"),
                n_jobs=-1, random_state=42
            )
        else:
            reg = RandomForestRegressor(
                n_estimators=600, max_depth=20, min_samples_leaf=5, min_samples_split=10,
                n_jobs=-1, random_state=42
            )

    elif model_name == "lgbm":
        if not HAVE_LGBM:
            return None
        if tuned_lgbm_params is not None:
            params = tuned_lgbm_params.copy()
            params.setdefault("random_state", 42)
            params.setdefault("n_jobs", -1)
            params.setdefault("verbosity", -1)
            reg = LGBMRegressor(**params)
        else:
            common = dict(
                learning_rate=0.05,
                n_estimators=1500,
                num_leaves=127,
                max_depth=-1,
                min_data_in_leaf=10,
                min_gain_to_split=0.0,
                max_bin=255,
                feature_fraction=1.0,
                bagging_fraction=1.0,
                bagging_freq=0,
                colsample_bytree=1.0,
                random_state=42,
                n_jobs=-1,
                verbosity=-1
            )
            if args.gbm_objective == "poisson":
                reg = LGBMRegressor(objective="poisson", **common)
            else:
                reg = LGBMRegressor(objective="tweedie",
                                    tweedie_variance_power=args.tweedie_variance_power,
                                    **common)
    else:
        raise ValueError("Unknown model")

    steps = [("prep", prep)]
    if selector is not None:
        steps.append(("fs", clone(selector)))
    steps.append(("reg", reg))
    pipe = Pipeline(steps)

    X_prep_tmp = prep.fit_transform(X_train)
    n_features = X_prep_tmp.shape[1]
    if "fs" in dict(steps):
        fs_step = pipe.named_steps.get("fs", None)
        if isinstance(fs_step, SelectKBest):
            k = fs_step.k
            if isinstance(k, int) and k > n_features:
                print(f"[warn] SelectKBest k={k} > n_features={n_features}; switching to k='all'", flush=True)
                new_fs = SelectKBest(score_func=fs_step.score_func, k="all")
                pipe.steps = [(n, s if n != "fs" else new_fs) for (n, s) in pipe.steps]

    if model_name == "lgbm":
        y_train_model = y_train
        invert_at_end = False
    else:
        y_train_model = maybe_log1p(y_train) if args.use_log_target else y_train
        invert_at_end = args.use_log_target

    pipe.fit(X_train, y_train_model)
    y_pred_model = pipe.predict(X_test)
    y_pred = inv_log1p(y_pred_model) if invert_at_end else y_pred_model

    r2 = r2_score(y_test, y_pred)
    mae = mean_absolute_error(y_test, y_pred)
    rmse = mean_squared_error(y_test, y_pred, squared=False)
    s_mape = smape(y_test.values, y_pred)

    X_prep = pipe.named_steps["prep"].transform(X_train)
    feat_dim_before = X_prep.shape[1]
    if "fs" in pipe.named_steps:
        X_sel = pipe.named_steps["fs"].transform(X_prep)
        feat_dim_after = X_sel.shape[1]
    else:
        feat_dim_after = feat_dim_before

    mean_ratio, median_ratio, ratio_n_used, ratio_n_skipped = \
        mean_median_pred_over_actual(y_test.values, y_pred, min_actual=args.ratio_min_actual)

    return {
        "r2": r2,
        "mae": mae,
        "rmse": rmse,
        "smape": s_mape,
        "feat_dim_before": int(feat_dim_before),
        "feat_dim_after": int(feat_dim_after),
        "ratio_mean": mean_ratio,
        "ratio_median": median_ratio,
        "ratio_used": ratio_n_used,
        "ratio_skipped": ratio_n_skipped,
        "y_pred": y_pred,
        "y_test_values": y_test.values,
        "fitted_pipe": pipe
    }

# ---------- argparse helpers ----------
def parse_kbest_k(x):
    x = x.strip().lower()
    if x == "all":
        return "all"
    return int(x)

# ---------- pretty print ----------
def pretty_print_results(results, include_lgbm, include_ens):
    for r in results:
        print(f"\n==================== Target: {r['target']} ====================")
        print(f"Rows: train={r['n_train']}, test={r['n_test']}, features: {r['feat_dim']} -> {r['feat_sel']}")
        print(f"{'Model':<12} {'R2':>7} {'MAE':>12} {'RMSE':>12} {'SMAPE%':>9} {'RatioMean':>10} {'RatioMed':>9} {'Used':>6} {'Skip':>6}")

        print(f"{'KNN':<12} {r['KNN_r2']:>7.3f} {r['KNN_mae']:>12,.1f} {r['KNN_rmse']:>12,.1f} "
              f"{r['KNN_smape%']:>9.1f} {r['KNN_r_mean']:>10.3f} {r['KNN_r_med']:>9.3f} "
              f"{r['KNN_used']:>6} {r['KNN_skip']:>6}")

        print(f"{'RF':<12} {r['RF_r2']:>7.3f} {r['RF_mae']:>12,.1f} {r['RF_rmse']:>12,.1f} "
              f"{r['RF_smape%']:>9.1f} {r['RF_r_mean']:>10.3f} {r['RF_r_med']:>9.3f} "
              f"{r['RF_used']:>6} {r['RF_skip']:>6}")

        if include_lgbm:
            print(f"{'LGBM':<12} {r['LGBM_r2']:>7.3f} {r['LGBM_mae']:>12,.1f} {r['LGBM_rmse']:>12,.1f} "
                  f"{r['LGBM_smape%']:>9.1f} {r['LGBM_r_mean']:>10.3f} {r['LGBM_r_med']:>9.3f} "
                  f"{r['LGBM_used']:>6} {r['LGBM_skip']:>6}")

        if include_ens:
            print(f"{'ENS(RF+LGBM)':<12} {r['ENS_r2']:>7.3f} {r['ENS_mae']:>12,.1f} {r['ENS_rmse']:>12,.1f} "
                  f"{r['ENS_smape%']:>9.1f} {r['ENS_r_mean']:>10.3f} {r['ENS_r_med']:>9.3f} "
                  f"{r['ENS_used']:>6} {r['ENS_skip']:>6}")


# ---------- main ----------
def main():
    ap = argparse.ArgumentParser(
        description="Auto features + safe FE + KNN/RF/LGBM (+Optuna tuning) with calibration, clipping, FS, and clear output."
    )
    ap.add_argument("--csv", required=True, help="Path to dataset CSV")

    # For KNN/RF only (GBM uses raw counts)
    ap.add_argument("--use-log-target", action="store_true",
                    help="Train KNN/RF on log1p(target) and report on original scale")

    ap.add_argument("--show-pairs", type=int, default=0,
                    help="Show first N rows of actual vs predicted for each target")

    # KNN
    ap.add_argument("--knn-k", type=int, default=25, help="K for KNN when not tuning (default 25)")
    ap.add_argument("--tune-knn", action="store_true", help="Tune KNN via Optuna or Grid fallback")
    ap.add_argument("--tune-knn-trials", type=int, default=60, help="Optuna trials for KNN")
    ap.add_argument("--knn-k-grid", type=str, default="3,5,10,15,20,30,40,50",
                    help="Comma list of K values if Grid fallback is used")

    # RF [NEW]
    ap.add_argument("--tune-rf", action="store_true", help="Tune RandomForest (Optuna if available, else grid).")
    ap.add_argument("--tune-rf-trials", type=int, default=40, help="Optuna trials for RF.")

    # Feature selection (manual)
    ap.add_argument("--fs", choices=["none", "kbest", "model"], default="kbest",
                    help="Feature selection: none, kbest (MI/F), or model-based (RF)")
    ap.add_argument("--kbest-k", type=parse_kbest_k, default="256", help="Top-K features to keep (int) or 'all'")
    ap.add_argument("--kbest-score", choices=["mi", "f"], default="mi", help="SelectKBest scoring function")
    ap.add_argument("--model-fs-threshold", default="median",
                    help="SelectFromModel threshold (float or 'median'/'mean')")

    # CV feature selection sweep configs
    ap.add_argument("--score-func", choices=["mi", "f"], default="mi",
                    help="Filter scoring function for the k-sweep (SelectKBest).")
    ap.add_argument("--selection-metric", choices=["ensemble", "avg"], default="ensemble",
                    help="Choose best k by Ensemble R² or AVG R² across models.")
    ap.add_argument("--cv-folds", type=int, default=5, help="Number of CV folds (>=2).")
    ap.add_argument("--time-series-cv", action="store_true", help="Use TimeSeriesSplit instead of shuffled KFold.")

    # Calibration & clipping
    ap.add_argument("--calibrate", action="store_true",
                    help="Calibrate by dividing predictions by median(pred/actual) on rows with actual >= ratio-min-actual")
    ap.add_argument("--ratio-min-actual", type=float, default=100.0,
                    help="Only compute ratios/calibration where actual >= this value")
    ap.add_argument("--clip-pct", type=float, default=99.5,
                    help="Clip predictions to [0, percentile_of_train_target]. Use -1 to disable.")

    # GBM
    ap.add_argument("--gbm", choices=["none", "lgbm"], default="lgbm",
                    help="Which GBM to run (default lgbm). Choose 'none' to skip.")
    ap.add_argument("--gbm-objective", choices=["poisson", "tweedie"], default="poisson",
                    help="LightGBM objective for count data")
    ap.add_argument("--tweedie-variance-power", type=float, default=1.3,
                    help="Tweedie variance power (1<p<2). Only used for tweedie.")

    # LGBM tuning
    ap.add_argument("--tune-lgbm", action="store_true",
                    help="Use Optuna to tune LGBM on the training set with 3-fold CV.")
    ap.add_argument("--tune-trials", type=int, default=40, help="Optuna trials for LGBM.")

    # [NEW] Output CSV
    ap.add_argument("--save-output", type=str, default="output.csv",
                    help="CSV to write per-row predictions (video_id, target, actual, preds). Default: output.csv")

    args = ap.parse_args()
    if args.clip_pct is not None and float(args.clip_pct) < 0:
        args.clip_pct = None

    # Read once with low_memory=False to avoid mixed-type chunk heuristics
    df = pd.read_csv(args.csv, low_memory=False)

    # Drop columns that are entirely missing (avoids imputer warnings and wasted features)
    all_nan_cols = [c for c in df.columns if df[c].isna().all()]
    if all_nan_cols:
        print(f"[info] Dropping {len(all_nan_cols)} all-NaN columns: {all_nan_cols[:8]}{'...' if len(all_nan_cols)>8 else ''}")
        df = df.drop(columns=all_nan_cols)

    print(f"[info] Loaded CSV: shape={df.shape}", flush=True)
    print(f"[info] Columns (sample): {list(df.columns)[:14]}{' ...' if len(df.columns) > 14 else ''}", flush=True)

    df = add_safe_features(df)

    found_targets = [t for t in TARGETS if t in df.columns]
    print(f"[info] Found targets: {found_targets}", flush=True)
    if not found_targets:
        print("[warn] No expected target columns found. Expected any of:", TARGETS, flush=True)

    preprocessor = build_preprocessor_dynamic(df, scale_numeric=True)

    results = []
    all_output_rows = []  # [NEW] accumulate per-target holdout predictions

    for target in found_targets:
        print(f"[info] Training for target='{target}'", flush=True)

        X_all = df.drop(columns=[c for c in TARGETS if c in df.columns], errors="ignore")
        y_all = df[target]
        mask = ~y_all.isna()
        X = X_all.loc[mask].copy()
        y = y_all.loc[mask].astype(float).copy()

        print(f"[info] Rows with target present: {len(y)}", flush=True)
        if len(y) < max(10, args.cv_folds):
            print(f"[warn] Not enough rows for '{target}'. Skipping.", flush=True)
            continue

        best_k, best_features, metrics_by_k = _select_topk_and_eval_cv(
            X, y,
            preprocessor=preprocessor,
            score_func_name=args.score_func,
            use_log_target=args.use_log_target,
            selection_metric=args.selection_metric,
            gbm_objective=args.gbm_objective,
            tweedie_variance_power=args.tweedie_variance_power,
            knn_neighbors=args.knn_k,
            cv_folds=args.cv_folds,
            time_series_cv=args.time_series_cv,
        )
        print_k_sweep(metrics_by_k)
        print(f"\n[choice] Best k = {best_k} (criterion = {'Ensemble R²' if args.selection_metric=='ensemble' else 'Average R² across models'})")
        print(f"Selected features ({len(best_features)}):")
        for nm in best_features[:min(60, len(best_features))]:
            print("  -", nm)
        if len(best_features) > 60:
            print(f"  ... (+{len(best_features)-60} more)")

        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42 if not args.time_series_cv else None, shuffle=not args.time_series_cv
        )

        prep_final = clone(preprocessor).fit(X_train)
        Xp_train = prep_final.transform(X_train)
        if best_k < Xp_train.shape[1]:
            score_func = mutual_info_regression if args.score_func == "mi" else f_regression
            selector_final = SelectKBest(score_func=score_func, k=best_k)
            selector_final.fit(Xp_train, y_train.values.astype(float))
        else:
            selector_final = None

        tuned_lgbm_params = None
        tuned_knn_params = None
        tuned_rf_params = None

        if args.tune_lgbm and HAVE_LGBM and HAVE_OPTUNA and args.gbm == "lgbm":
            tuned_lgbm_params = tune_lgbm_with_optuna(X_train, y_train, args, prep_final, selector_final)
            if tuned_lgbm_params is not None:
                print("[tune] Using tuned LGBM params for final train/test.", flush=True)

        if args.tune_knn:
            tuned_knn_params = tune_knn_with_optuna(X_train, y_train, args, prep_final, selector_final)
            if tuned_knn_params is not None:
                print("[tune] Using tuned KNN params for final train/test.", flush=True)

        if args.tune_rf:
            tuned_rf_params = tune_rf_with_optuna(X_train, y_train, args, prep_final, selector_final)
            if tuned_rf_params is not None:
                print("[tune] Using tuned RF params for final train/test.", flush=True)

        knn_res = fit_and_eval("knn", prep_final, selector_final, X_train, X_test, y_train, y_test, args,
                               tuned_lgbm_params=None, tuned_knn_params=tuned_knn_params, tuned_rf_params=None)
        rf_res  = fit_and_eval("rf",  prep_final, selector_final, X_train, X_test, y_train, y_test, args,
                               tuned_lgbm_params=None, tuned_knn_params=None, tuned_rf_params=tuned_rf_params)
        lgbm_res = None
        if args.gbm == "lgbm":
            lgbm_res = fit_and_eval("lgbm", prep_final, selector_final, X_train, X_test, y_train, y_test, args,
                                    tuned_lgbm_params=tuned_lgbm_params, tuned_knn_params=None, tuned_rf_params=None)

        ens_res = None
        ens_pred = None
        if lgbm_res is not None:
            ens_pred = (rf_res["y_pred"] + lgbm_res["y_pred"]) / 2.0
            r2 = r2_score(y_test, ens_pred)
            mae = mean_absolute_error(y_test, ens_pred)
            rmse = mean_squared_error(y_test, ens_pred, squared=False)
            s_mape = smape(y_test.values, ens_pred)
            mean_ratio, median_ratio, ratio_n_used, ratio_n_skipped = \
                mean_median_pred_over_actual(y_test.values, ens_pred, min_actual=args.ratio_min_actual)
            ens_res = dict(
                r2=r2, mae=mae, rmse=rmse, smape=s_mape,
                ratio_mean=mean_ratio, ratio_median=median_ratio,
                ratio_used=ratio_n_used, ratio_skipped=ratio_n_skipped,
            )

        # [NEW] collect per-row test predictions for output.csv
        idx = y_test.index
        out = pd.DataFrame({
            "video_id": df.loc[idx, "video_id"] if "video_id" in df.columns else idx.astype(str),
            "target": target,
            "actual": y_test.values,
            "pred_knn": knn_res["y_pred"],
            "pred_rf": rf_res["y_pred"],
        }, index=idx)
        if lgbm_res is not None:
            out["pred_lgbm"] = lgbm_res["y_pred"]
        if ens_pred is not None:
            out["pred_ens"] = ens_pred
        all_output_rows.append(out.reset_index(drop=True))

        # Optional show first N rows (debug table)
        if args.show_pairs and args.show_pairs > 0:
            n = min(args.show_pairs, len(y_test))
            tbl = out.iloc[:n].copy()
            # add ratios for quick bias peek (only where actual >= ratio_min_actual)
            nz = tbl["actual"] >= args.ratio_min_actual
            for col in ["pred_knn", "pred_rf"] + ([c for c in ["pred_lgbm", "pred_ens"] if c in tbl.columns]):
                tbl[col.replace("pred_", "ratio_")] = np.where(nz, tbl[col] / tbl["actual"], np.nan)
            print(f"\n[debug] First {n} rows for '{target}':", flush=True)
            print(tbl.to_string(index=False), flush=True)

        rec = {
            "target": target,
            "n_train": len(X_train),
            "n_test": len(X_test),
            "feat_dim": int(knn_res["feat_dim_before"]),
            "feat_sel": int(knn_res["feat_dim_after"]),
            # KNN
            "KNN_r2": knn_res["r2"], "KNN_mae": knn_res["mae"], "KNN_rmse": knn_res["rmse"],
            "KNN_smape%": knn_res["smape"], "KNN_r_mean": knn_res["ratio_mean"], "KNN_r_med": knn_res["ratio_median"],
            "KNN_used": knn_res["ratio_used"], "KNN_skip": knn_res["ratio_skipped"],
            # RF
            "RF_r2": rf_res["r2"], "RF_mae": rf_res["mae"], "RF_rmse": rf_res["rmse"],
            "RF_smape%": rf_res["smape"], "RF_r_mean": rf_res["ratio_mean"], "RF_r_med": rf_res["ratio_median"],
            "RF_used": rf_res["ratio_used"], "RF_skip": rf_res["ratio_skipped"],
        }
        include_lgbm = False
        include_ens = False
        if lgbm_res is not None:
            include_lgbm = True
            rec.update({
                "LGBM_r2": lgbm_res["r2"], "LGBM_mae": lgbm_res["mae"], "LGBM_rmse": lgbm_res["rmse"],
                "LGBM_smape%": lgbm_res["smape"], "LGBM_r_mean": lgbm_res["ratio_mean"], "LGBM_r_med": lgbm_res["ratio_median"],
                "LGBM_used": lgbm_res["ratio_used"], "LGBM_skip": lgbm_res["ratio_skipped"],
            })
        if ens_res is not None:
            include_ens = True
            rec.update({
                "ENS_r2": ens_res["r2"], "ENS_mae": ens_res["mae"], "ENS_rmse": ens_res["rmse"],
                "ENS_smape%": ens_res["smape"], "ENS_r_mean": ens_res["ratio_mean"], "ENS_r_med": ens_res["ratio_median"],
                "ENS_used": ens_res["ratio_used"], "ENS_skip": ens_res["ratio_skipped"],
            })
        rec["_include_lgbm"] = include_lgbm
        rec["_include_ens"] = include_ens

        results.append(rec)

    # pretty print
    include_lgbm_any = any(r.get("_include_lgbm", False) for r in results)
    include_ens_any = any(r.get("_include_ens", False) for r in results)
    pretty_print_results(results, include_lgbm_any, include_ens_any)

    # [NEW] write output CSV once at the end
    if all_output_rows:
        out_df = pd.concat(all_output_rows, ignore_index=True)
        out_df.to_csv(args.save_output, index=False)
        print(f"\n[save] Wrote per-row predictions → {args.save_output}  (rows={len(out_df)})", flush=True)
    else:
        print("\n[save] No rows to write (no targets trained).", flush=True)

if __name__ == "__main__":
    main()
