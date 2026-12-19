#!/usr/bin/env python3
import argparse
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt

from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_squared_error, r2_score
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import ElasticNet
from lightgbm import LGBMRegressor
from sklearn.neighbors import KNeighborsRegressor

# ================================
# Arguments
# ================================
parser = argparse.ArgumentParser()
parser.add_argument("--csv", required=True, help="Path to extracted features CSV")
parser.add_argument("--out", default="preds_comment.csv", help="Output CSV file")
args = parser.parse_args()

# ================================
# Load and prepare data
# ================================
print("[INFO] Loading dataset:", args.csv)
df = pd.read_csv(args.csv)

# remove non-feature columns
drop_cols = ["play_count", "like_count", "share_count", "comment_count"]
non_features = [c for c in drop_cols if c in df.columns]

# ensure target exists
if "comment_count" not in df.columns:
    raise ValueError("comment_count column not found in the dataset!")

# separate target and features
y = df["comment_count"].values
X = df.drop(columns=non_features + ["video_id"], errors="ignore")

# remove non-numeric columns
X = X.select_dtypes(include=[np.number])

# fill missing values
X = X.fillna(0)

# ================================
# Split train/test
# ================================
X_train, X_test, y_train, y_test, vids_train, vids_test = train_test_split(
    X, y, df["video_id"], test_size=0.2, random_state=42
)

# ================================
# Try several models
# ================================
models = {
    "RandomForest": RandomForestRegressor(n_estimators=200, random_state=42, n_jobs=-1),
    "ElasticNet": ElasticNet(alpha=0.5, l1_ratio=0.7, random_state=42),
    "KNN": KNeighborsRegressor(n_neighbors=10),
    "LightGBM": LGBMRegressor(n_estimators=300, random_state=42),
}

results = []
for name, model in models.items():
    print(f"\n[TRAIN] {name}...")
    model.fit(X_train, y_train)
    y_pred = model.predict(X_test)

    rmse = mean_squared_error(y_test, y_pred, squared=False)
    r2 = r2_score(y_test, y_pred)
    ratio = np.mean((y_pred + 1) / (y_test + 1))

    print(f"[{name}] RMSE={rmse:.4f}  R²={r2:.4f}  mean(pred/actual)={ratio:.4f}")
    results.append((name, rmse, r2, ratio, y_pred))

# pick best model by RMSE
best_model_name, _, _, _, best_preds = sorted(results, key=lambda x: x[1])[0]
print(f"\n✅ Best model: {best_model_name}")

# ================================
# Save results to CSV
# ================================
out_df = pd.DataFrame({
    "video_id": vids_test.values,
    "actual_comment_count": y_test,
    "predicted_comment_count": best_preds
})
out_df.to_csv(args.out, index=False)
print(f"[INFO] Saved predictions → {args.out} ({len(out_df)} rows)")

# ================================
# Plot actual vs predicted
# ================================
plt.figure(figsize=(6,6))
plt.scatter(out_df["actual_comment_count"], out_df["predicted_comment_count"],
            alpha=0.5, edgecolors="k")
plt.plot([out_df["actual_comment_count"].min(), out_df["actual_comment_count"].max()],
         [out_df["actual_comment_count"].min(), out_df["actual_comment_count"].max()],
         color="red", linestyle="--", label="Perfect prediction")

plt.xlabel("Actual Comment Count")
plt.ylabel("Predicted Comment Count")
plt.title(f"Actual vs Predicted Comment Count ({best_model_name})")
plt.legend()
plt.grid(True)
plt.tight_layout()
plt.show()
