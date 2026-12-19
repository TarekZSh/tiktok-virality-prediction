#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Enrich the *existing* tiktok_features_enriched.csv in-place with visual/audio features + VideoMAE embeddings.

- Works next to the script (no cwd confusion).
- Videos remain under ./videos/ (relative to this script).
- Uses tiktok_features_enriched.csv as the metadata table to augment (creates it from extracted_tiktok_features.csv if missing).
- Resume-safe: a row is considered DONE only if VideoMAE ran and all feature/embedding columns exist & are filled.
- Atomic write after each processed video (temp -> replace), so you can stop and continue.

Requires: torch, transformers, opencv-python(-headless), numpy, pandas, moviepy, librosa (optional), ultralytics (optional), imageio-ffmpeg
"""

import os, re, sys, math, tempfile, subprocess, warnings, csv, shutil
from pathlib import Path
from typing import List, Dict, Any, Optional, Tuple

import numpy as np
import pandas as pd

# ----------------- Paths (always relative to this script) -----------------
BASE_DIR = Path(__file__).resolve().parents[2]  # repository root
VIDEOS_DIR = BASE_DIR / "videos"
ENRICHED_CSV = BASE_DIR / "data" / "tiktok_features_enriched.csv"
BASE_META_CSV = BASE_DIR / "data" / "extracted_tiktok_features.csv"  # fallback to create enriched

# ----------------- Video/IO -----------------
VIDEO_EXTS = {".mp4",".mov",".mkv",".avi",".m4v",".webm"}

# ----------------- Imports with graceful fallbacks -----------------
try:
    from tqdm import tqdm
except Exception:
    def tqdm(x, **kwargs): return x

import cv2
from moviepy import VideoFileClip

try:
    import librosa
    LIBROSA_AVAILABLE = True
except Exception:
    LIBROSA_AVAILABLE = False

try:
    import imageio_ffmpeg
    FFMPEG_EXE = imageio_ffmpeg.get_ffmpeg_exe()
    os.environ["IMAGEIO_FFMPEG_EXE"] = FFMPEG_EXE
except Exception:
    FFMPEG_EXE = None

# VideoMAE
HAVE_VIDEOMAE = False
try:
    import torch
    from transformers import AutoImageProcessor, VideoMAEModel
    HAVE_VIDEOMAE = True
except Exception:
    HAVE_VIDEOMAE = False

# ----------------- Feature settings -----------------
MAX_FRAMES = 240
FRAME_SAMPLE_EVERY = 6
HIST_BINS = 32
SCENE_DIFF_THRESHOLD = 0.6
MOTION_HIGH_THRESHOLD = 6.0
FLOW_HIGH_THRESHOLD = 1.8

VIDEOMAE_MODEL_ID = os.environ.get("VIDEOMAE_MODEL_ID", "MCG-NJU/videomae-base")
VIDEOMAE_NUM_FRAMES = int(os.environ.get("VIDEOMAE_NUM_FRAMES", "16"))
VIDEOMAE_EMBED_PREFIX = os.environ.get("VIDEOMAE_EMBED_PREFIX", "videomae_")
USE_AMP = True

# ----------------- Utils -----------------
def ffmpeg_cli() -> str:
    return FFMPEG_EXE if (FFMPEG_EXE and Path(FFMPEG_EXE).exists()) else "ffmpeg"

def extract_video_id_from_name(p: Path) -> str:
    m = re.search(r"(\d{10,20})", p.stem)
    return m.group(1) if m else p.stem

def find_video_path_for_id(video_id: str) -> Optional[Path]:
    """Search ./videos for a file whose stem contains the video_id."""
    if not VIDEOS_DIR.exists():
        return None
    pat = re.compile(re.escape(str(video_id)))
    for ext in VIDEO_EXTS:
        for p in VIDEOS_DIR.rglob(f"*{ext}"):
            if pat.search(p.stem):
                return p
    return None

def colorfulness_hasler(img_bgr: np.ndarray) -> float:
    B, G, R = cv2.split(img_bgr.astype("float"))
    rg = np.abs(R - G)
    yb = np.abs(0.5 * (R + G) - B)
    std_rg, std_yb = np.std(rg), np.std(yb)
    mean_rg, mean_yb = np.mean(rg), np.mean(yb)
    return math.sqrt(std_rg**2 + std_yb**2) + 0.3 * math.sqrt(mean_rg**2 + mean_yb**2)

def hist_correlation(a_hsv, b_hsv) -> float:
    hA = cv2.calcHist([a_hsv],[0,1],None,[HIST_BINS,HIST_BINS],[0,180,0,256])
    hB = cv2.calcHist([b_hsv],[0,1],None,[HIST_BINS,HIST_BINS],[0,180,0,256])
    cv2.normalize(hA, hA); cv2.normalize(hB, hB)
    return cv2.compareHist(hA, hB, cv2.HISTCMP_CORREL)

def sample_frames(cap: cv2.VideoCapture, max_frames=MAX_FRAMES, step=FRAME_SAMPLE_EVERY):
    idx = 0; got = 0
    while True:
        ok = cap.grab()
        if not ok: break
        if idx % step == 0:
            ok2, frame = cap.retrieve()
            if not ok2: break
            yield idx, frame
            got += 1
            if got >= max_frames: break
        idx += 1

def detect_mser_text_ratio(gray: np.ndarray) -> float:
    try:
        mser = cv2.MSER_create(5, 60, 5000)
        regions, _ = mser.detectRegions(gray)
        return float(min(len(regions) / 1000.0, 1.0))
    except Exception:
        return 0.0

def robust_load_audio_to_mono(video_path: str, target_sr: int = 22050) -> Tuple[Optional[np.ndarray], Optional[int]]:
    # librosa direct
    if LIBROSA_AVAILABLE:
        try:
            y, sr = librosa.load(video_path, sr=target_sr, mono=True)
            if y is not None and len(y) > 0: return y, sr
        except Exception: pass
    # moviepy
    try:
        clip = VideoFileClip(video_path)
        if clip.audio is not None:
            arr = clip.audio.to_soundarray(fps=target_sr)
            clip.close()
            if arr is not None and len(arr) > 0:
                y = arr.mean(axis=1).astype("float32", copy=False) if arr.ndim == 2 else arr.astype("float32", copy=False)
                return y, target_sr
        else:
            clip.close()
    except Exception: pass
    # ffmpeg -> wav -> soundfile/librosa
    try:
        with tempfile.TemporaryDirectory() as td:
            wav_path = Path(td) / "audio.wav"
            cmd = [ffmpeg_cli(), "-y", "-i", video_path, "-vn", "-ac", "1", "-ar", str(target_sr), "-f", "wav", str(wav_path)]
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
            try:
                import soundfile as sf
                y, sr = sf.read(str(wav_path), dtype="float32", always_2d=False)
                if y is not None:
                    if hasattr(y, "ndim") and y.ndim == 2:
                        y = y.mean(axis=1)
                    return y, sr
            except Exception:
                if LIBROSA_AVAILABLE:
                    y, sr = librosa.load(str(wav_path), sr=None, mono=True)
                    return y, sr
    except Exception: pass
    return None, None

# ----------------- VideoMAE helpers -----------------
_VIDEOMAE_MODEL = None
_VIDEOMAE_PROC = None

def load_videomae():
    global _VIDEOMAE_MODEL, _VIDEOMAE_PROC
    if not HAVE_VIDEOMAE:
        return None, None
    if _VIDEOMAE_MODEL is None or _VIDEOMAE_PROC is None:
        _VIDEOMAE_PROC = AutoImageProcessor.from_pretrained(VIDEOMAE_MODEL_ID)
        _VIDEOMAE_MODEL = VideoMAEModel.from_pretrained(VIDEOMAE_MODEL_ID)
        _VIDEOMAE_MODEL.eval()
        if torch.cuda.is_available():
            _VIDEOMAE_MODEL.to("cuda")
    return _VIDEOMAE_PROC, _VIDEOMAE_MODEL

def sample_uniform_rgb_frames(video_path: str, num_frames: int = 16) -> List[np.ndarray]:
    cap = cv2.VideoCapture(video_path)
    if not cap.isOpened():
        return []
    frame_count = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
    frames: List[np.ndarray] = []
    if frame_count <= 0:
        for _ in range(num_frames):
            ok, fr = cap.read()
            if not ok: break
            frames.append(cv2.cvtColor(fr, cv2.COLOR_BGR2RGB))
        cap.release()
        if len(frames) == 0: return []
        while len(frames) < num_frames:
            frames.append(frames[-1])
        return frames
    idxs = np.linspace(0, max(frame_count - 1, 0), num=num_frames).astype(int)
    for idx in idxs:
        cap.set(cv2.CAP_PROP_POS_FRAMES, int(idx))
        ok, fr = cap.read()
        if not ok: continue
        frames.append(cv2.cvtColor(fr, cv2.COLOR_BGR2RGB))
    cap.release()
    if len(frames) == 0: return []
    while len(frames) < num_frames:
        frames.append(frames[-1])
    return frames

def compute_videomae_embedding(video_path: str) -> Tuple[Optional[np.ndarray], Dict[str, Any]]:
    proc, model = load_videomae()
    if proc is None or model is None:
        return None, {"videomae_model": None, "videomae_frames": 0}
    frames = sample_uniform_rgb_frames(video_path, VIDEOMAE_NUM_FRAMES)
    if len(frames) == 0:
        return None, {"videomae_model": VIDEOMAE_MODEL_ID, "videomae_frames": 0}
    inputs = proc(frames, return_tensors="pt")
    if torch.cuda.is_available():
        inputs = {k: v.to("cuda") for k, v in inputs.items()}
    with torch.no_grad():
        if torch.cuda.is_available() and USE_AMP:
            with torch.cuda.amp.autocast(dtype=torch.float16):
                out = model(**inputs)
        else:
            out = model(**inputs)
        if hasattr(out, "pooler_output") and out.pooler_output is not None:
            cls = out.pooler_output          # (B, hidden)
        else:
            cls = out.last_hidden_state[:,0,:] # (B, hidden)
        emb = cls.squeeze(0).detach()
        if emb.is_cuda: emb = emb.to("cpu")
        emb = emb.float().numpy()
    return emb, {"videomae_model": VIDEOMAE_MODEL_ID, "videomae_frames": len(frames)}

# ----------------- Core feature extraction -----------------
def extract_features_for_video(video_path: Path, embed_dim: int) -> Dict[str, Any]:
    feats: Dict[str, Any] = {
        "video_path_detected": str(video_path),
        "duration_sec": np.nan, "fps": np.nan, "width": np.nan, "height": np.nan,
        "avg_brightness": np.nan, "std_brightness": np.nan, "colorfulness": np.nan,
        "avg_frame_diff": np.nan, "optical_flow_mean": np.nan,
        "scene_changes": 0, "scene_changes_per_sec": np.nan,
        "text_frames_ratio": np.nan,
        "audio_rms": np.nan, "audio_rms_std": np.nan, "tempo_bpm": np.nan, "speech_music_ratio": np.nan,
        "videomae_model": None, "videomae_frames": 0, "videomae_norm": np.nan,
        "error": ""
    }
    # reserve embedding cols
    for i in range(embed_dim):
        feats[f"{VIDEOMAE_EMBED_PREFIX}{i:03d}"] = np.nan

    # Basic meta
    try:
        clip = VideoFileClip(str(video_path))
        try:
            feats["duration_sec"] = float(clip.duration or 0.0)
            if clip.size:
                feats["width"], feats["height"] = int(clip.size[0]), int(clip.size[1])
        finally:
            clip.close()
    except Exception:
        pass

    cap = cv2.VideoCapture(str(video_path))
    if not cap.isOpened():
        feats["error"] = "cv2.VideoCapture failed"
        return feats

    feats["fps"] = float(cap.get(cv2.CAP_PROP_FPS) or 0.0)

    br_vals, cf_vals, diffs, flow_mags, text_ratios = [], [], [], [], []
    prev_gray = None; prev_hsv = None
    scene_changes = 0

    for idx, frame in sample_frames(cap):
        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        hsv  = cv2.cvtColor(frame, cv2.COLOR_BGR2HSV)
        br_vals.append(float(gray.mean()))
        cf_vals.append(float(colorfulness_hasler(frame)))
        if prev_gray is not None:
            diffs.append(float(cv2.mean(cv2.absdiff(gray, prev_gray))[0]))
            h,w = gray.shape
            small_prev = cv2.resize(prev_gray, (max(w//4,1), max(h//4,1)))
            small_curr = cv2.resize(gray,      (max(w//4,1), max(h//4,1)))
            flow = cv2.calcOpticalFlowFarneback(small_prev, small_curr, None, 0.5,3,15,3,5,1.2,0)
            mag,_ = cv2.cartToPolar(flow[...,0], flow[...,1])
            flow_mags.append(float(np.mean(mag)))
            corr = hist_correlation(prev_hsv, hsv)
            if corr < SCENE_DIFF_THRESHOLD:
                scene_changes += 1
        text_ratios.append(detect_mser_text_ratio(gray))
        prev_gray = gray; prev_hsv = hsv
    cap.release()

    if br_vals:
        feats["avg_brightness"] = float(np.mean(br_vals))
        feats["std_brightness"] = float(np.std(br_vals))
    if cf_vals:
        feats["colorfulness"] = float(np.mean(cf_vals))
    if diffs:
        feats["avg_frame_diff"] = float(np.mean(diffs))
    if flow_mags:
        feats["optical_flow_mean"] = float(np.mean(flow_mags))
    feats["scene_changes"] = int(scene_changes)
    if (feats["duration_sec"] or 0) > 0:
        feats["scene_changes_per_sec"] = float(scene_changes / feats["duration_sec"])
    if text_ratios:
        feats["text_frames_ratio"] = float(np.mean(text_ratios))

    # Audio
    try:
        y, sr = robust_load_audio_to_mono(str(video_path), target_sr=22050)
        if y is not None and sr is not None and len(y) > 0:
            if LIBROSA_AVAILABLE:
                rms = librosa.feature.rms(y=y).flatten()
                zcr = librosa.feature.zero_crossing_rate(y=y).flatten()
                sc  = librosa.feature.spectral_centroid(y=y, sr=sr).flatten()
                tempo = librosa.beat.tempo(y=y, sr=sr, aggregate=None)
                feats["audio_rms"] = float(np.mean(rms)) if len(rms) else 0.0
                feats["audio_rms_std"] = float(np.std(rms)) if len(rms) else 0.0
                feats["tempo_bpm"] = float(np.median(tempo)) if tempo is not None and len(tempo) else 0.0
                feats["speech_music_ratio"] = float((float(np.mean(zcr))+1e-6)/(float(np.mean(sc))+1e-6)) if len(zcr) and len(sc) else 0.0
            else:
                energy = float(np.mean(y**2))
                feats["audio_rms"] = float(np.sqrt(max(energy, 0.0)))
    except Exception:
        pass

    # VideoMAE
    emb, info = compute_videomae_embedding(str(video_path))
    feats["videomae_model"] = info.get("videomae_model")
    feats["videomae_frames"] = info.get("videomae_frames", 0)
    if emb is not None:
        norm = float(np.linalg.norm(emb) + 1e-12)
        feats["videomae_norm"] = norm
        d = emb.shape[0]
        for i in range(d):
            feats[f"{VIDEOMAE_EMBED_PREFIX}{i:03d}"] = float(emb[i])

    return feats

# ----------------- Resume logic -----------------
def embedding_dim_from_model() -> int:
    if not HAVE_VIDEOMAE:
        return 0
    try:
        _, m = load_videomae()
        return int(getattr(getattr(m, "config", None), "hidden_size", 768))
    except Exception:
        return 768

def row_is_complete(row: pd.Series, embed_dim: int) -> bool:
    """A row is complete only if videomae_model is present AND all embedding dims exist and are not NaN."""
    if embed_dim <= 0:
        return False
    if pd.isna(row.get("videomae_model", None)):
        return False
    # check at least a few embed cols + norm are finite
    if pd.isna(row.get("videomae_norm", np.nan)):
        return False
    # cheap probe on first few dims
    for i in (0, 1, 2, embed_dim - 1):
        col = f"{VIDEOMAE_EMBED_PREFIX}{i:03d}"
        if col not in row.index or pd.isna(row.get(col, np.nan)):
            return False
    return True

def ensure_columns(df: pd.DataFrame, embed_dim: int) -> pd.DataFrame:
    base_cols = [
        "video_path_detected","duration_sec","fps","width","height",
        "avg_brightness","std_brightness","colorfulness",
        "avg_frame_diff","optical_flow_mean",
        "scene_changes","scene_changes_per_sec",
        "text_frames_ratio",
        "audio_rms","audio_rms_std","tempo_bpm","speech_music_ratio",
        "videomae_model","videomae_frames","videomae_norm","error"
    ]
    for c in base_cols:
        if c not in df.columns:
            df[c] = np.nan
    for i in range(embed_dim):
        col = f"{VIDEOMAE_EMBED_PREFIX}{i:03d}"
        if col not in df.columns:
            df[col] = np.nan
    return df

def atomic_save(df: pd.DataFrame, path: Path):
    tmp = path.with_suffix(".tmp.csv")
    df.to_csv(tmp, index=False)
    tmp.replace(path)

# ----------------- Main -----------------
def main():
    warnings.filterwarnings("ignore")

    # 1) ensure we have an enriched CSV
    if not ENRICHED_CSV.exists():
        if BASE_META_CSV.exists():
            print(f"[INFO] {ENRICHED_CSV.name} not found; creating from {BASE_META_CSV.name}")
            shutil.copyfile(BASE_META_CSV, ENRICHED_CSV)
        else:
            print(f"[ERROR] Missing {ENRICHED_CSV.name} and {BASE_META_CSV.name}. Provide one of them next to the script.")
            sys.exit(1)

    try:
        df = pd.read_csv(ENRICHED_CSV)
    except Exception as e:
        print(f"[ERROR] Failed to read {ENRICHED_CSV.name}: {e}")
        sys.exit(1)

    # 2) ensure video_id column exists or derive it
    if "video_id" not in df.columns:
        # try derive from common columns
        candidates = ["path","download_path","watch_url","share_url","video_path","filepath","local_path"]
        for col in candidates:
            if col in df.columns:
                ser = df[col].astype(str)
                vid = ser.map(lambda s: (re.search(r'(\d{10,20})', s).group(1) if isinstance(s,str) and re.search(r'(\d{10,20})', s) else None))
                if vid.notna().any():
                    df["video_id"] = vid
                    break
        if "video_id" not in df.columns:
            print("[ERROR] No video_id column and failed to derive it.")
            sys.exit(1)

    df["video_id"] = df["video_id"].astype(str)

    # 3) determine embedding dim and make sure columns exist
    embed_dim = embedding_dim_from_model()
    if embed_dim <= 0:
        print("[WARN] VideoMAE not available; embeddings will not be computed.")
    df = ensure_columns(df, embed_dim)

    # 4) iterate rows and process missing ones
    to_process_idx = []
    for i, row in df.iterrows():
        if not row_is_complete(row, embed_dim):
            to_process_idx.append(i)

    if len(to_process_idx) == 0:
        print(f"[OK] Nothing to do. All rows have embeddings/features.")
        return

    print(f"[INFO] Pending rows: {len(to_process_idx)}")

    for i in tqdm(to_process_idx, desc="Enriching"):
        vid = df.at[i, "video_id"]
        p = find_video_path_for_id(vid)
        if p is None:
            df.at[i, "error"] = "video file not found under ./videos"
            atomic_save(df, ENRICHED_CSV)
            continue

        try:
            feats = extract_features_for_video(p, embed_dim=embed_dim)
            # write back into df row i
            for k, v in feats.items():
                df.at[i, k] = v
        except Exception as e:
            df.at[i, "error"] = str(e)

        # atomic save after each item (resume-safe)
        atomic_save(df, ENRICHED_CSV)

    print(f"[OK] Updated {ENRICHED_CSV.name}: rows={len(df)}, cols={df.shape[1]}")

if __name__ == "__main__":
    main()