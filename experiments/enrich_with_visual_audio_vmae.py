#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Enrich processed_dataset.csv with:
  1) Visual features (OpenCV + YOLO)
  2) Audio features (librosa)
  3) VideoMAE embeddings

Assumptions:
  - Input CSV: processed_dataset.csv
  - Column: video_id
  - Videos in: ./videos/{video_id}.mp4
  - Output CSV: processed_dataset_enriched.csv

Install deps (example):
  pip install opencv-python-headless ultralytics moviepy librosa transformers torch numpy pandas

This script is resume-safe-ish: if it finds all vmae_0..vmae_255
already filled for a row, it will skip that video.
"""

import os, math, tempfile, sys, warnings
from pathlib import Path
from typing import List, Dict, Any, Optional

import numpy as np
import pandas as pd

import cv2
from ultralytics import YOLO
from moviepy.editor import VideoFileClip
import librosa

import torch
from transformers import VideoMAEImageProcessor, VideoMAEModel

BASE_DIR = Path(__file__).resolve().parents[1]  # repository root
VIDEOS_DIR = BASE_DIR / "videos"

IN_CSV  = BASE_DIR / "data" / "processed_dataset.csv"
OUT_CSV = BASE_DIR / "data" / "processed_dataset_enriched.csv"

# -------------------- CONFIG --------------------
NUM_FRAMES_VMAE   = 16
FRAME_SIZE_VMAE   = (224, 224)
VMAE_MODEL_ID     = "MCG-NJU/videomae-base-finetuned-kinetics"
VMAE_EMB_DIM      = 256   # we will project 768 -> 256 by PCA-like random proj
AUDIO_SR          = 16000

# -------------------- HELPERS --------------------

def build_video_path(video_id: str) -> Path:
    # Change this if your files are named differently
    return VIDEOS_DIR / f"{video_id}.mp4"


def safe_log(x: np.ndarray, eps: float = 1e-9) -> np.ndarray:
    return np.log(x + eps)


def load_video_frames_for_vmae(path: Path,
                               num_frames: int = NUM_FRAMES_VMAE,
                               size=(224, 224)) -> Optional[np.ndarray]:
    if not path.is_file():
        return None
    cap = cv2.VideoCapture(str(path))
    if not cap.isOpened():
        return None

    total = int(cap.get(cv2.CAP_PROP_FRAME_COUNT)) or num_frames
    idxs = np.linspace(0, max(total - 1, 0), num_frames).astype(int)

    frames = []
    for target_idx in idxs:
        cap.set(cv2.CAP_PROP_POS_FRAMES, int(target_idx))
        ok, frame = cap.read()
        if not ok:
            continue
        frame = cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)
        frame = cv2.resize(frame, size)
        frames.append(frame)

    cap.release()
    if not frames:
        return None
    return np.stack(frames, axis=0)  # (T, H, W, C)


def compute_basic_visual_features(path: Path) -> Dict[str, float]:
    """
    Compute some cheap visual stats:
      - avg_brightness
      - avg_contrast
      - motion_intensity
    """
    feats = {
        "vis_avg_brightness": np.nan,
        "vis_avg_contrast": np.nan,
        "vis_motion_intensity": np.nan,
    }
    if not path.is_file():
        return feats

    cap = cv2.VideoCapture(str(path))
    if not cap.isOpened():
        return feats

    brightness = []
    contrasts = []
    prev_gray = None
    motion_vals = []

    frame_count = 0
    max_frames = 64  # limit for speed

    while frame_count < max_frames:
        ok, frame = cap.read()
        if not ok:
            break
        frame_count += 1

        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        brightness.append(gray.mean())
        contrasts.append(gray.std())

        if prev_gray is not None:
            diff = cv2.absdiff(gray, prev_gray)
            motion_vals.append(diff.mean())
        prev_gray = gray

    cap.release()

    if brightness:
        feats["vis_avg_brightness"] = float(np.mean(brightness))
    if contrasts:
        feats["vis_avg_contrast"] = float(np.mean(contrasts))
    if motion_vals:
        feats["vis_motion_intensity"] = float(np.mean(motion_vals))

    return feats


def compute_yolo_features(path: Path, model: YOLO) -> Dict[str, float]:
    feats = {
        "yolo_person_count": np.nan,
        "yolo_object_count": np.nan,
    }
    if not path.is_file():
        return feats

    # Use only a few frames for speed
    cap = cv2.VideoCapture(str(path))
    if not cap.isOpened():
        return feats

    total = int(cap.get(cv2.CAP_PROP_FRAME_COUNT)) or 1
    idxs = np.linspace(0, max(total - 1, 0), 8).astype(int)

    person_total = 0
    obj_total = 0
    processed = 0

    for i, idx in enumerate(idxs):
        cap.set(cv2.CAP_PROP_POS_FRAMES, int(idx))
        ok, frame = cap.read()
        if not ok:
            continue
        processed += 1
        # YOLO expects RGB or BGR; ultralytics handles it
        results = model(frame, verbose=False)
        if not results:
            continue
        det = results[0]
        if det.boxes is None:
            continue
        cls_ids = det.boxes.cls.cpu().numpy().astype(int)
        obj_total += len(cls_ids)
        # in COCO, class 0 is "person"
        person_total += (cls_ids == 0).sum()

    cap.release()

    if processed > 0:
        feats["yolo_person_count"] = float(person_total / processed)
        feats["yolo_object_count"] = float(obj_total / processed)

    return feats


def compute_audio_features(path: Path, sr: int = AUDIO_SR) -> Dict[str, float]:
    feats = {
        "aud_rms": np.nan,
        "aud_zcr": np.nan,
        "aud_spectral_centroid": np.nan,
        "aud_tempo": np.nan,
    }
    if not path.is_file():
        return feats

    try:
        y, _ = librosa.load(str(path), sr=sr, mono=True)
    except Exception:
        return feats
    if y.size == 0:
        return feats

    # RMS
    rms = librosa.feature.rms(y=y).mean()
    # Zero-crossing rate
    zcr = librosa.feature.zero_crossing_rate(y).mean()
    # Spectral centroid
    sc = librosa.feature.spectral_centroid(y=y, sr=sr).mean()
    # Tempo
    try:
        tempo, _ = librosa.beat.beat_track(y=y, sr=sr)
    except Exception:
        tempo = np.nan

    feats["aud_rms"] = float(rms)
    feats["aud_zcr"] = float(zcr)
    feats["aud_spectral_centroid"] = float(sc)
    feats["aud_tempo"] = float(tempo)

    return feats


def random_projection_matrix(in_dim: int, out_dim: int, seed: int = 42) -> np.ndarray:
    rng = np.random.default_rng(seed)
    M = rng.normal(size=(in_dim, out_dim)) / math.sqrt(out_dim)
    return M.astype("float32")


# -------------------- MAIN --------------------

def main():
    if not IN_CSV.is_file():
        print(f"Input CSV not found: {IN_CSV}", file=sys.stderr)
        sys.exit(1)

    df = pd.read_csv(IN_CSV)
    if "video_id" not in df.columns:
        print("CSV must have a 'video_id' column.", file=sys.stderr)
        sys.exit(1)

    # Define target columns if present to keep them last
    target_cols = [c for c in ["play_count", "like_count", "comment_count", "share_count"] if c in df.columns]

    # Pre-create VMAE column names (projected to 256 dims)
    vmae_cols = [f"vmae_{i}" for i in range(VMAE_EMB_DIM)]

    # If they don't exist yet, add them as NaN
    for col in [
        "vis_avg_brightness",
        "vis_avg_contrast",
        "vis_motion_intensity",
        "yolo_person_count",
        "yolo_object_count",
        "aud_rms",
        "aud_zcr",
        "aud_spectral_centroid",
        "aud_tempo",
    ] + vmae_cols:
        if col not in df.columns:
            df[col] = np.nan

    # Load models ONCE
    print("Loading YOLO model...")
    yolo_model = YOLO("yolov8n.pt")

    print("Loading VideoMAE model...")
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    processor = VideoMAEImageProcessor.from_pretrained(VMAE_MODEL_ID)
    vmae_model = VideoMAEModel.from_pretrained(VMAE_MODEL_ID).to(device)
    vmae_model.eval()

    proj_matrix = random_projection_matrix(
        in_dim=vmae_model.config.hidden_size,  # typically 768
        out_dim=VMAE_EMB_DIM,
    )

    def extract_vmae_vec(path: Path) -> Optional[np.ndarray]:
        frames = load_video_frames_for_vmae(path)
        if frames is None:
            return None

        try:
            # (T, H, W, C) -> list of frames for processor
            inputs = processor(list(frames), return_tensors="pt")
            with torch.no_grad():
                for k in inputs:
                    inputs[k] = inputs[k].to(device)
                outputs = vmae_model(**inputs)
                # CLS token embedding
                emb = outputs.last_hidden_state[:, 0]  # (1, hidden_size)
            emb = emb.cpu().numpy().reshape(-1)  # (hidden_size,)

            # Project to 256 dims
            emb256 = emb @ proj_matrix  # (256,)
            return emb256.astype("float32")

        except RuntimeError as e:
            # Some videos cause shape mismatch / corrupted frames → skip them
            print(f"⚠️ VideoMAE failed for {path.name}: {e}. Skipping this video.")
            return None


    # Process row by row
    total = len(df)
    for idx, row in df.iterrows():
        vid = str(row["video_id"])
        video_path = build_video_path(vid)

        # Skip if already fully enriched (all vmae_* filled)
        if not df.loc[idx, vmae_cols].isna().any():
            # assume all features exist too
            if not any(pd.isna(df.loc[idx, ["vis_avg_brightness",
                                             "vis_avg_contrast",
                                             "vis_motion_intensity",
                                             "yolo_person_count",
                                             "yolo_object_count",
                                             "aud_rms",
                                             "aud_zcr",
                                             "aud_spectral_centroid",
                                             "aud_tempo"]])):
                if idx % 100 == 0:
                    print(f"[{idx}/{total}] already done, skipping video_id={vid}")
                continue

        print(f"[{idx+1}/{total}] Processing video_id={vid}")

        # Visual features
        vis_feats = compute_basic_visual_features(video_path)
        for k, v in vis_feats.items():
            df.at[idx, k] = v

        # YOLO features
        yolo_feats = compute_yolo_features(video_path, yolo_model)
        for k, v in yolo_feats.items():
            df.at[idx, k] = v

        # Audio features
        aud_feats = compute_audio_features(video_path)
        for k, v in aud_feats.items():
            df.at[idx, k] = v

        # VideoMAE embedding
        emb256 = extract_vmae_vec(video_path)
        if emb256 is not None:
            for j, col in enumerate(vmae_cols):
                df.at[idx, col] = float(emb256[j])

        # Save checkpoint every 50 videos
        if (idx + 1) % 50 == 0:
            tmp_path = OUT_CSV.with_suffix(".tmp.csv")
            df.to_csv(tmp_path, index=False)
            tmp_path.replace(OUT_CSV)
            print(f"Checkpoint saved at {OUT_CSV}")

    # Final save
    # Reorder columns: targets last
    cols = [c for c in df.columns if c not in target_cols] + target_cols
    df = df[cols]
    df.to_csv(OUT_CSV, index=False)
    print(f"\n✅ Done. Enriched CSV saved to: {OUT_CSV}")


if __name__ == "__main__":
    main()
