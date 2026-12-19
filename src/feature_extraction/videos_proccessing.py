#!/usr/bin/env python3
"""
Rich TikTok Feature Extractor (v3: global top1 threshold per category)
---------------------------------------------------------------------
- Builds on v2 (category-wise softmax with templates).
- NEW: Applies a global threshold to ALL {category}_top1_label fields.
  If {category}_top1_prob_mean < --top1-threshold:
      - If --top1-empty-if-below: set label to ""
      - Else: set label to --top1-below-text (default: "no such field")

Usage example:
python extract_tiktok_rich_features_v3_thresholds.py \
  --csv tiktok_trending_dataset.csv \
  --video-root . \
  --out content_features.parquet \
  --fps 0.5 --max-frames 32 --device cpu \
  --no-ocr \
  --prompts tiktok_super_prompt_bank.yaml \
  --limit 50 \
  --score-mode softmax \
  --top1-threshold 0.75 \
  --top1-empty-if-below
"""
import os
os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")
os.environ.setdefault("TORCHVISION_DISABLE_IMAGE", "true")

import re
import gc
import cv2
import json
import yaml
import argparse
import tempfile
import subprocess
import numpy as np
import pandas as pd
from typing import List, Dict, Any, Optional, Tuple
from PIL import Image
from tqdm import tqdm

# Audio
import librosa
import soundfile as sf

# OCR
try:
    import pytesseract
    TESS_AVAILABLE = True
except Exception:
    TESS_AVAILABLE = False

# ML
import torch
import torch.nn.functional as F
from transformers import CLIPProcessor, CLIPModel

# -------------------- Helpers --------------------

def has_ffmpeg() -> bool:
    try:
        subprocess.run(["ffmpeg", "-version"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        return True
    except Exception:
        return False

def sentence_cleanup(s: str) -> str:
    if not isinstance(s, str):
        return ""
    s = re.sub(r"\s+", " ", s).strip()
    s = "".join(ch for ch in s if ch.isprintable())
    return s

def count_emojis(s: str) -> int:
    return sum(1 for ch in s if ord(ch) > 127)

def sample_frames(video_path: str, fps: float = 1.0, max_frames: int = 64) -> List[np.ndarray]:
    frames = []
    cap = cv2.VideoCapture(video_path)
    if not cap.isOpened():
        return frames
    video_fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
    step = max(1, int(round(video_fps / max(1e-6, fps))))
    idx = 0
    while True:
        grabbed = cap.grab()
        if not grabbed:
            break
        if idx % step == 0:
            ok, frame_bgr = cap.retrieve()
            if not ok or frame_bgr is None:
                break
            frame_rgb = cv2.cvtColor(frame_bgr, cv2.COLOR_BGR2RGB)
            frames.append(frame_rgb)
            if len(frames) >= max_frames:
                break
        idx += 1
    cap.release()
    return frames

def estimate_cuts(frames: List[np.ndarray], thresh: float = 25.0) -> int:
    if len(frames) < 2:
        return 0
    diffs = []
    prev = frames[0].astype(np.float32)
    for i in range(1, len(frames)):
        cur = frames[i].astype(np.float32)
        diffs.append(np.mean(np.abs(cur - prev)))
        prev = cur
    return int(np.sum(np.array(diffs) > thresh))

@torch.no_grad()
def clip_frame_embeddings(frames: List[np.ndarray], clip_model, clip_processor, device: str = "cpu", batch: int = 8) -> Optional[np.ndarray]:
    if not frames:
        return None
    embs = []
    for i in range(0, len(frames), batch):
        imgs = [Image.fromarray(fr) for fr in frames[i:i+batch]]
        inputs = clip_processor(images=imgs, return_tensors="pt", padding=True)
        inputs = {k: v.to(device) for k, v in inputs.items()}
        e = clip_model.get_image_features(**inputs)
        e = F.normalize(e, dim=-1)
        embs.append(e.cpu().numpy())
    return np.concatenate(embs, axis=0)  # (N_frames, D)

def extract_wav_ffmpeg(video_path: str, wav_path: str, sr: int = 16000) -> bool:
    if not has_ffmpeg():
        return False
    cmd = ["ffmpeg", "-y", "-i", video_path, "-vn", "-ac", "1", "-ar", str(sr), "-f", "wav", wav_path]
    try:
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        return os.path.isfile(wav_path) and os.path.getsize(wav_path) > 0
    except Exception:
        return False

def audio_features_from_wav(wav_path: str, sr: int = 16000) -> Dict[str, float]:
    feats = {}
    try:
        y, sr = librosa.load(wav_path, sr=sr, mono=True)
        if y.size == 0: return feats
        feats["audio_duration_sec"] = float(len(y) / sr)
        rms = librosa.feature.rms(y=y); feats["rms_mean"] = float(np.mean(rms)); feats["rms_std"] = float(np.std(rms))
        zcr = librosa.feature.zero_crossing_rate(y); feats["zcr_mean"] = float(np.mean(zcr)); feats["zcr_std"] = float(np.std(zcr))
        sc = librosa.feature.spectral_centroid(y=y, sr=sr); feats["spec_centroid_mean"] = float(np.mean(sc)); feats["spec_centroid_std"] = float(np.std(sc))
        sbw = librosa.feature.spectral_bandwidth(y=y, sr=sr); feats["spec_bw_mean"] = float(np.mean(sbw)); feats["spec_bw_std"] = float(np.std(sbw))
        ro = librosa.feature.spectral_rolloff(y=y, sr=sr); feats["rolloff_mean"] = float(np.mean(ro)); feats["rolloff_std"] = float(np.std(ro))
        contrast = librosa.feature.spectral_contrast(y=y, sr=sr); feats["contrast_mean"] = float(np.mean(contrast)); feats["contrast_std"] = float(np.std(contrast))
        mfcc = librosa.feature.mfcc(y=y, sr=sr, n_mfcc=13)
        for i in range(mfcc.shape[0]):
            feats[f"mfcc{i+1}_mean"] = float(np.mean(mfcc[i]))
            feats[f"mfcc{i+1}_std"]  = float(np.std(mfcc[i]))
        tempo, _ = librosa.beat.beat_track(y=y, sr=sr)
        try: feats["tempo_bpm"] = float(np.asarray(tempo).item())
        except Exception: feats["tempo_bpm"] = float(tempo) if np.ndim(tempo) == 0 else float(np.mean(tempo))
    except Exception:
        pass
    return feats

def ocr_on_frames(frames: List[np.ndarray], max_frames_ocr: int = 10) -> str:
    if not TESS_AVAILABLE or not frames: return ""
    stride = max(1, len(frames) // max_frames_ocr)
    texts = []
    for i in range(0, len(frames), stride):
        if len(texts) >= max_frames_ocr: break
        try:
            txt = pytesseract.image_to_string(Image.fromarray(frames[i]))
            txt = sentence_cleanup(txt)
            if txt: texts.append(txt)
        except Exception: continue
    return " ".join(texts).strip()

def clip_text_embedding(text: str, clip_model, clip_processor, device: str = "cpu") -> Optional[np.ndarray]:
    text = sentence_cleanup(text)
    if not text: return None
    with torch.no_grad():
        inputs = clip_processor(text=[text], return_tensors="pt", padding=True, truncation=True, max_length=77)
        inputs = {k: v.to(device) for k, v in inputs.items()}
        t = clip_model.get_text_features(**inputs)
        t = F.normalize(t, dim=-1)
    return t.cpu().numpy()[0]

# -------------------- Prompt Embedding with Templates --------------------

TEMPLATES_GENERAL = [
    "{label}",
    "a photo of {label}",
    "an image of {label}",
    "a video frame of {label}",
    "a TikTok video of {label}",
]

def flatten_bank(bank: Dict[str, List[str]]) -> Dict[str, List[str]]:
    out = {}
    for k, v in bank.items():
        out[k] = [str(x) for x in v]
    return out

@torch.no_grad()
def build_text_matrices_by_category(bank: Dict[str, List[str]], clip_model, clip_processor, device: str) -> Dict[str, Dict[str, Any]]:
    result = {}
    for cat, labels in bank.items():
        names = [f"{cat}:{lab}" for lab in labels]
        label_embs = []
        for lab in labels:
            texts = [tpl.format(label=lab) for tpl in TEMPLATES_GENERAL]
            inputs = clip_processor(text=texts, return_tensors="pt", padding=True, truncation=True, max_length=77)
            inputs = {k: v.to(device) for k, v in inputs.items()}
            t = clip_model.get_text_features(**inputs)  # (T, D)
            t = F.normalize(t, dim=-1)
            t_mean = t.mean(dim=0, keepdim=True)        # (1, D)
            t_mean = F.normalize(t_mean, dim=-1)
            label_embs.append(t_mean)
        emb = torch.cat(label_embs, dim=0)              # (P, D)
        result[cat] = {"names": names, "emb": emb}
    return result

def sanitize(name: str) -> str:
    return name.replace(":", "_").replace(" ", "_")

def score_category(frame_embs: torch.Tensor,
                   text_emb: torch.Tensor,
                   names: List[str],
                   logit_scale: float,
                   score_mode: str = "softmax") -> Dict[str, float]:
    sims = frame_embs @ text_emb.T  # (N, P)
    if score_mode == "softmax":
        logits = sims * logit_scale
        probs = torch.softmax(logits, dim=-1)  # (N, P)
        mean_vals = probs.mean(dim=0).cpu().numpy()
        max_vals  = probs.max(dim=0).values.cpu().numpy()
        # top1 summary
        top1_idx_mean = int(np.argmax(mean_vals))
        top1_idx_max  = int(np.argmax(max_vals))
        cat = sanitize(names[top1_idx_mean].split(":",1)[0])
        out = {
            f"{cat}_top1_label": names[top1_idx_mean].split(":",1)[1],
            f"{cat}_top1_prob_mean": float(mean_vals[top1_idx_mean]),
            f"{cat}_top1_prob_max": float(max_vals[top1_idx_max]),
        }
        for i, n in enumerate(names):
            base = sanitize(n)
            out[f"{base}_prob_mean"] = float(mean_vals[i])
            out[f"{base}_prob_max"]  = float(max_vals[i])
        return out
    else:
        mean_vals = sims.mean(dim=0).cpu().numpy()
        max_vals  = sims.max(dim=0).values.cpu().numpy()
        out = {}
        for i, n in enumerate(names):
            base = sanitize(n)
            out[f"{base}_score_mean"] = float(mean_vals[i])
            out[f"{base}_score_max"]  = float(max_vals[i])
        return out

# -------------------- Main per-video processing --------------------

def build_features_for_video(row: pd.Series,
                             clip_model,
                             clip_processor,
                             cat_text_mats: Dict[str, Dict[str, Any]],
                             logit_scale: float,
                             args) -> Dict[str, Any]:
    out: Dict[str, Any] = {"video_id": row.get("video_id")}

    # Resolve video path
    rel = row.get("download_path") or ""
    video_path = rel if os.path.isabs(rel) else os.path.join(args.video_root, rel)
    out["video_path_exists"] = os.path.isfile(video_path)

    # Metadata fields
    caption = sentence_cleanup(row.get("caption", ""))
    hashtags = sentence_cleanup(row.get("hashtags", ""))
    out["caption_len"] = len(caption)
    out["caption_words"] = len(caption.split()) if caption else 0
    out["caption_emojis"] = count_emojis(caption)
    out["hashtag_count"] = 0 if not hashtags else len([h for h in hashtags.split() if h.startswith("#")])
    out["uses_popular_sound"] = int(bool(row.get("uses_popular_sound", False)))
    for k in ["video_duration_sec", "creator_followers", "creator_total_likes", "avg_likes_per_video",
              "like_count", "play_count", "comment_count", "share_count"]:
        if k in row:
            try: out[k] = float(row[k])
            except Exception: pass

    if not out["video_path_exists"]:
        return out

    # Frames
    frames = []
    try:
        frames = sample_frames(video_path, fps=args.fps, max_frames=args.max_frames)
    except Exception:
        frames = []
    out["n_frames_sampled"] = len(frames)
    out["rough_cut_count"] = estimate_cuts(frames) if frames else 0

    # Visual embeddings (per-frame)
    vis_frame_embs = None
    try:
        arr = clip_frame_embeddings(frames, clip_model, clip_processor, device=args.device, batch=8)
        if arr is not None and arr.size:
            vis_frame_embs = torch.from_numpy(arr).float()
            vis_frame_embs = F.normalize(vis_frame_embs, dim=-1)
    except Exception:
        vis_frame_embs = None

    # Save mean image embedding for downstream ML
    if vis_frame_embs is not None:
        img_mean = vis_frame_embs.mean(dim=0).cpu().numpy()
        for i, v in enumerate(img_mean.tolist()):
            out[f"clip_img_{i:03d}"] = v

    # Audio features
    if has_ffmpeg():
        audio_tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".wav"); audio_tmp.close()
        try:
            if extract_wav_ffmpeg(video_path, audio_tmp.name, sr=args.audio_sr):
                out.update(audio_features_from_wav(audio_tmp.name, sr=args.audio_sr))
        finally:
            try: os.remove(audio_tmp.name)
            except Exception: pass

    # OCR optional
    ocr_text = ""
    if not args.no_ocr:
        try: ocr_text = ocr_on_frames(frames, max_frames_ocr=args.ocr_frames)
        except Exception: ocr_text = ""
    out["ocr_text_len"] = len(ocr_text)
    out["ocr_text_words"] = len(ocr_text.split()) if ocr_text else 0

    # CLIP text embedding from caption+hashtags+OCR
    text_for_embed = " ".join([s for s in [caption, hashtags, ocr_text] if s]).strip()
    try:
        t_emb = clip_text_embedding(text_for_embed, clip_model, clip_processor, device=args.device)
        if t_emb is not None:
            for i, v in enumerate(t_emb.tolist()):
                out[f"clip_txt_{i:03d}"] = v
    except Exception:
        pass

    # Category scoring + global top1 thresholding
    if vis_frame_embs is not None:
        for cat, pack in cat_text_mats.items():
            try:
                ret = score_category(vis_frame_embs, pack["emb"], pack["names"], logit_scale, score_mode=args.score_mode)
                # Thresholding only meaningful in softmax mode (probabilities)
                if args.score_mode == "softmax":
                    s_cat = sanitize(cat)
                    label_key = f"{s_cat}_top1_label"
                    prob_key  = f"{s_cat}_top1_prob_mean"
                    if (label_key in ret) and (prob_key in ret):
                        if ret[prob_key] < args.top1_threshold:
                            ret[label_key] = "" if args.top1_empty_if_below else (args.top1_below_text.replace("{category}", cat))
                out.update(ret)
            except Exception:
                continue

    # cleanup
    del frames
    gc.collect()
    return out

# -------------------- I/O --------------------

def save_table(feat_df: pd.DataFrame, out_path: str):
    if not out_path:
        out_path = "content_features.parquet"
    if os.path.dirname(out_path):
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
    # Try parquet, fall back to CSV
    try:
        if out_path.lower().endswith(".csv"):
            feat_df.to_csv(out_path, index=False)
            print(f"Saved features (CSV) to: {out_path}")
        else:
            try:
                feat_df.to_parquet(out_path, index=False)
                print(f"Saved features (Parquet) to: {out_path}")
            except Exception:
                csv_fallback = os.path.splitext(out_path)[0] + ".csv"
                print(f"[warn] Parquet engine missing. Saving CSV to: {csv_fallback}")
                feat_df.to_csv(csv_fallback, index=False)
                out_path = csv_fallback
    except Exception as e:
        print(f"[error] saving features failed: {e}")
        raise

    # Small CSV without CLIP vectors
    small_cols = [c for c in feat_df.columns if not (c.startswith("clip_img_") or c.startswith("clip_txt_"))]
    small_path = os.path.splitext(out_path)[0] + "_small.csv"
    feat_df[small_cols].to_csv(small_path, index=False)
    print(f"Saved compact CSV (no CLIP vectors) to: {small_path}")

# -------------------- Main --------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, type=str, help="Path to metadata CSV")
    ap.add_argument("--video-root", default=".", type=str, help="Root folder that contains downloaded videos")
    ap.add_argument("--out", default="content_features.parquet", type=str, help="Output path (.parquet or .csv)")
    ap.add_argument("--device", default="cpu", choices=["cpu", "cuda"], type=str, help="Torch device")
    ap.add_argument("--fps", default=1.0, type=float, help="Frame sampling rate (frames per second)")
    ap.add_argument("--max-frames", default=64, type=int, help="Max frames sampled per video")
    ap.add_argument("--audio-sr", default=16000, type=int, help="Audio sample rate for WAV extraction")
    ap.add_argument("--no-ocr", action="store_true", help="Disable OCR to speed up")
    ap.add_argument("--ocr-frames", default=10, type=int, help="Max frames to OCR")
    ap.add_argument("--prompts", default="", type=str, help="YAML/JSON prompt bank path")
    ap.add_argument("--limit", default=0, type=int, help="Process only the first N rows (0 = all)")
    ap.add_argument("--score-mode", default="softmax", choices=["softmax", "cosine"], help="Scoring mode for prompts")
    # Global top1 threshold flags
    ap.add_argument("--top1-threshold", default=0.75, type=float, help="Threshold applied to ALL {category}_top1_prob_mean")
    ap.add_argument("--top1-empty-if-below", action="store_true", help="If below threshold, set top1_label to empty string")
    ap.add_argument("--top1-below-text", default="no such field", type=str, help="Text to use if below threshold and not empty; '{category}' placeholder allowed")
    args = ap.parse_args()

    # Load CLIP
    device = torch.device(args.device if (args.device == "cuda" and torch.cuda.is_available()) else "cpu")
    clip_model = CLIPModel.from_pretrained("openai/clip-vit-base-patch32").to(device)
    clip_model.eval()
    clip_processor = CLIPProcessor.from_pretrained("openai/clip-vit-base-patch32")

    # logit scale from CLIP
    try:
        logit_scale = clip_model.logit_scale.exp().item()
    except Exception:
        logit_scale = 100.0

    # Load prompt bank
    if not args.prompts:
        raise SystemExit("Please provide --prompts <path to YAML/JSON prompt bank>.")
    try:
        with open(args.prompts, "r", encoding="utf-8") as f:
            bank = json.load(f) if args.prompts.endswith(".json") else yaml.safe_load(f)
    except Exception as e:
        raise SystemExit(f"Failed to load prompt bank: {e}")
    bank = {k: [str(x) for x in v] for k, v in bank.items()}

    # Build text matrices category-wise with templates
    cat_text_mats = build_text_matrices_by_category(bank, clip_model, clip_processor, device=str(device))

    # Load data
    df = pd.read_csv(args.csv)
    if args.limit and args.limit > 0:
        df = df.iloc[:args.limit].copy()
    if "video_id" not in df.columns or "download_path" not in df.columns:
        raise ValueError("CSV must contain at least 'video_id' and 'download_path' columns")

    rows = []
    for _, row in tqdm(df.iterrows(), total=len(df), desc="Extracting features"):
        try:
            feats = build_features_for_video(row, clip_model, clip_processor, cat_text_mats, logit_scale, args)
            rows.append(feats)
        except KeyboardInterrupt:
            print("Interrupted. Saving partial results...")
            break
        except Exception as e:
            rows.append({"video_id": row.get("video_id"), "error": str(e)})

    feat_df = pd.DataFrame(rows)
    save_table(feat_df, args.out)

if __name__ == "__main__":
    main()
