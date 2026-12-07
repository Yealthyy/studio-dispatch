"""Automated quantitative QC & L1.5 objective pre-screen for AIGC clips (film-qc).

Zero third-party Python dependencies; delegates media probing, decoding,
signalstats/blackdetect/freezedetect, contact-sheet tiling, and loudness to
local ffprobe and ffmpeg binaries.
"""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

DEFAULT_FFMPEG_CANDIDATES: tuple[str, ...] = ()
DEFAULT_FFPROBE_CANDIDATES: tuple[str, ...] = ()


def find_binary(name: str, explicit: str | None, candidates: tuple[str, ...]) -> str:
    if explicit:
        path = Path(explicit)
        if not path.is_file():
            raise FileNotFoundError(f"{name} not found at {explicit}")
        return str(path)
    from_path = shutil.which(name)
    if from_path:
        return from_path
    for candidate in candidates:
        if Path(candidate).is_file():
            return candidate
    raise FileNotFoundError(f"Could not locate {name} in PATH or known locations")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_fraction(raw: str | None) -> float | None:
    if not raw or raw == "0/0":
        return None
    if "/" in raw:
        num, den = raw.split("/", 1)
        d = float(den)
        return float(num) / d if d else None
    return float(raw)


def run_ffprobe(ffprobe: str, media_path: Path) -> dict:
    cmd = [
        ffprobe,
        "-v", "error",
        "-show_format",
        "-show_streams",
        "-count_frames",
        "-print_format", "json",
        str(media_path),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60)
    if res.returncode != 0:
        raise RuntimeError(f"ffprobe failed: {res.stderr.strip()}")
    return json.loads(res.stdout)


def check_decode(ffmpeg: str, media_path: Path) -> tuple[bool, list[str]]:
    cmd = [ffmpeg, "-v", "error", "-i", str(media_path), "-f", "null", "-"]
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
    errors = [line.strip() for line in res.stderr.splitlines() if line.strip()]
    return res.returncode == 0 and not errors, errors[:20]


def _parse_blackdetect(stderr: str, duration_sec: float | None) -> dict:
    segments = []
    for m in re.finditer(
        r"black_start:([0-9.]+)\s+black_end:([0-9.]+)\s+black_duration:([0-9.]+)",
        stderr,
    ):
        segments.append({
            "start": round(float(m.group(1)), 3),
            "end": round(float(m.group(2)), 3),
            "duration": round(float(m.group(3)), 3),
        })
    total_black = round(sum(s["duration"] for s in segments), 3)
    ratio = round(min(1.0, total_black / duration_sec), 4) if duration_sec and duration_sec > 0 else 0.0
    return {
        "black_duration_sec": total_black,
        "black_ratio": ratio,
        "black_segments": segments[:20],
    }


def _parse_freezedetect(stderr: str, duration_sec: float | None) -> dict:
    starts: list[float] = []
    segments: list[dict] = []
    for line in stderr.splitlines():
        m_start = re.search(r"lavfi\.freezedetect\.freeze_start:\s*([0-9.]+)", line)
        if m_start:
            starts.append(float(m_start.group(1)))
            continue
        m_dur = re.search(r"lavfi\.freezedetect\.freeze_duration:\s*([0-9.]+)", line)
        if m_dur:
            dur = float(m_dur.group(1))
            start = starts.pop(0) if starts else max(0.0, (duration_sec or dur) - dur)
            segments.append({
                "start": round(start, 3),
                "end": round(start + dur, 3),
                "duration": round(dur, 3),
            })
    # Close an open freeze segment if EOF happened without freeze_duration print
    if starts and duration_sec and duration_sec > starts[-1]:
        start = starts[-1]
        dur = duration_sec - start
        if dur >= 0.5:
            segments.append({
                "start": round(start, 3),
                "end": round(duration_sec, 3),
                "duration": round(dur, 3),
            })
    total_freeze = round(sum(s["duration"] for s in segments), 3)
    ratio = round(min(1.0, total_freeze / duration_sec), 4) if duration_sec and duration_sec > 0 else 0.0
    return {
        "freeze_duration_sec": total_freeze,
        "freeze_ratio": ratio,
        "freeze_segments": segments[:20],
    }


def check_signal_and_motion(
    ffmpeg: str,
    media_path: Path,
    duration_sec: float | None = None,
    include_prescreen: bool = True,
) -> tuple[dict, dict | None, dict | None]:
    """Measure per-frame luma (YAVG) jumps, and optionally black/freeze ratios in one pass."""
    vf = "signalstats,metadata=print:file=-"
    if include_prescreen:
        vf = f"{vf},blackdetect=d=0.05:pix_th=0.04,freezedetect=n=0.002:d=0.5"
    cmd = [
        ffmpeg,
        "-v", "info",
        "-i", str(media_path),
        "-vf", vf,
        "-f", "null", "-",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
    yavgs = [float(m.group(1)) for m in re.finditer(r"lavfi\.signalstats\.YAVG=([0-9.]+)", res.stdout)]
    if len(yavgs) < 2:
        luma = {"frames_sampled": len(yavgs), "max_frame_luma_jump": 0.0, "luma_range": 0.0}
    else:
        jumps = [abs(yavgs[i] - yavgs[i - 1]) for i in range(1, len(yavgs))]
        luma = {
            "frames_sampled": len(yavgs),
            "yavg_min": round(min(yavgs), 2),
            "yavg_max": round(max(yavgs), 2),
            "luma_range": round(max(yavgs) - min(yavgs), 2),
            "max_frame_luma_jump": round(max(jumps), 2),
        }
    if not include_prescreen:
        return luma, None, None
    return luma, _parse_blackdetect(res.stderr, duration_sec), _parse_freezedetect(res.stderr, duration_sec)


def check_signalstats(ffmpeg: str, media_path: Path) -> dict:
    """Measure per-frame luma (YAVG) jumps across the clip."""
    luma, _, _ = check_signal_and_motion(ffmpeg, media_path, include_prescreen=False)
    return luma


def compute_sample_indices(total_frames: int) -> list[int]:
    """Return deduplicated 0/25/50/75/100% frame indices for contact-sheet sampling."""
    if total_frames <= 0:
        return []
    if total_frames == 1:
        return [0]
    raw = [round(p * (total_frames - 1)) for p in (0.0, 0.25, 0.5, 0.75, 1.0)]
    seen = set()
    ordered = []
    for idx in raw:
        if idx not in seen:
            seen.add(idx)
            ordered.append(idx)
    return ordered


def generate_contact_sheet(
    ffmpeg: str,
    media_path: Path,
    out_path: Path,
    total_frames: int | None,
    duration_sec: float | None,
    max_tile_px: int = 512,
    max_bytes: int = 200_000,
) -> dict:
    """Render a compact 5-frame (0/25/50/75/100%) horizontal contact sheet <= 512px/tile and <= 200KB."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    indices = compute_sample_indices(total_frames) if total_frames and total_frames > 0 else []

    if indices:
        expr = "+".join(f"eq(n\\,{idx})" for idx in indices)
        cols = len(indices)
        select_prefix = f"select='{expr}'"
    else:
        # Fallback if container lacks read frame count
        cols = 5
        fps_expr = f"5/{duration_sec:.3f}" if duration_sec and duration_sec > 0 else "1"
        select_prefix = f"fps={fps_expr}"

    attempts = [
        (max_tile_px, 4),
        (min(max_tile_px, 384), 7),
        (min(max_tile_px, 256), 10),
    ]
    last_err = ""
    for tile_cap, qv in attempts:
        # Cap longest dimension of each tile at tile_cap while preserving aspect ratio (even dims)
        scale_filter = (
            f"scale=w='if(gte(iw,ih),{tile_cap},-2)':"
            f"h='if(gte(iw,ih),-2,{tile_cap})'"
        )
        vf = f"{select_prefix},{scale_filter},tile={cols}x1"
        cmd = [
            ffmpeg,
            "-y",
            "-v", "error",
            "-i", str(media_path),
            "-vf", vf,
            "-fps_mode", "vfr",
            "-frames:v", "1",
            "-update", "1",
            "-q:v", str(qv),
            str(out_path),
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60)
        if res.returncode != 0 or not out_path.is_file() or out_path.stat().st_size == 0:
            last_err = res.stderr.strip() or f"ffmpeg exit {res.returncode}"
            continue
        size = out_path.stat().st_size
        if size <= max_bytes or (tile_cap, qv) == attempts[-1]:
            return {
                "ok": True,
                "path": str(out_path),
                "bytes": size,
                "cols": cols,
                "indices": indices,
                "tile_max_px": tile_cap,
            }

    raise RuntimeError(f"contact sheet generation failed: {last_err}")


def check_loudness(ffmpeg: str, media_path: Path) -> dict | None:
    cmd = [
        ffmpeg,
        "-nostats",
        "-i", str(media_path),
        "-af", "ebur128=framelog=verbose",
        "-f", "null", "-",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
    text = res.stderr
    i_match = re.search(r"Integrated loudness:\s*\n\s*I:\s*(-?[0-9.]+|nan|-inf)\s*LUFS", text)
    tp_match = re.search(r"True peak:\s*\n\s*Peak:\s*(-?[0-9.]+|nan|-inf)\s*dBFS", text)
    lra_match = re.search(r"Loudness range:\s*\n\s*LRA:\s*(-?[0-9.]+|nan|-inf)\s*LU", text)
    if not i_match:
        return None

    def _num(val: str) -> float | None:
        if val in ("nan", "-inf", "inf"):
            return None
        return float(val)

    return {
        "integrated_lufs": _num(i_match.group(1)),
        "true_peak_dbfs": _num(tp_match.group(1)) if tp_match else None,
        "lra_lu": _num(lra_match.group(1)) if lra_match else None,
    }


_TECHNICAL_PREFIXES = (
    "NO_VIDEO_STREAM",
    "DECODE_ERROR",
    "FRAME_MISMATCH",
    "FPS_MISMATCH",
    "DURATION_MISMATCH",
    "BLACK_FRAME",
    "STATIC_FAKE_MOTION",
    "MISSING_AUDIO_STREAM",
    "SILENT_AUDIO",
)


def classify_prescreen(
    issues: list[str],
    warnings: list[str],
    black_info: dict | None,
    freeze_info: dict | None,
    contract_check: dict | None,
    contact_sheet: dict | None,
) -> dict:
    """Split QC findings into technical retryable codes vs L2 review warnings."""
    technical_codes = [c for c in issues if c.startswith(_TECHNICAL_PREFIXES)]
    review_warnings = list(warnings)
    if technical_codes:
        verdict = "REJECT_TECHNICAL"
    elif review_warnings:
        verdict = "WARN_L2_REVIEW"
    else:
        verdict = "NEEDS_L2_REVIEW"

    retryable_prefixes = (
        "NO_VIDEO_STREAM",
        "DECODE_ERROR",
        "FRAME_MISMATCH",
        "FPS_MISMATCH",
        "DURATION_MISMATCH",
        "BLACK_FRAME",
        "STATIC_FAKE_MOTION",
    )
    technical_retryable = any(c.startswith(retryable_prefixes) for c in technical_codes)
    return {
        "enabled": True,
        "verdict": verdict,
        "skip_l2_aesthetic": verdict == "REJECT_TECHNICAL",
        "technical_retryable": technical_retryable,
        "technical_codes": technical_codes,
        "review_warnings": review_warnings,
        "black": black_info,
        "freeze": freeze_info,
        "contract_check": contract_check,
        "contact_sheet": contact_sheet,
    }


def inspect_media(
    media_path: Path,
    ffmpeg: str,
    ffprobe: str,
    target_lufs: float = -14.0,
    lufs_tolerance: float = 1.5,
    max_luma_jump: float = 28.0,
    require_audio: bool = False,
    prescreen: bool = True,
    contact_sheet_out: Path | None = None,
    max_tile_px: int = 512,
    max_contact_sheet_bytes: int = 200_000,
    max_black_ratio: float = 0.30,
    max_freeze_ratio: float = 0.85,
    min_luma_range: float = 0.8,
    expected_frames: int | None = None,
    expected_fps: float | None = None,
    expected_duration_sec: float | None = None,
) -> dict:
    if not media_path.is_file():
        raise FileNotFoundError(f"Media file not found: {media_path}")

    probe = run_ffprobe(ffprobe, media_path)
    streams = probe.get("streams", [])
    v_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
    a_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)
    fmt = probe.get("format", {})

    fps = parse_fraction(v_stream.get("avg_frame_rate")) if v_stream else None
    duration = float(fmt["duration"]) if fmt.get("duration") else None
    nb_read_frames = int(v_stream["nb_read_frames"]) if v_stream and v_stream.get("nb_read_frames") else None

    decode_ok, decode_errors = check_decode(ffmpeg, media_path)
    if v_stream:
        luma_stats, black_info, freeze_info = check_signal_and_motion(
            ffmpeg,
            media_path,
            duration_sec=duration,
            include_prescreen=prescreen,
        )
    else:
        luma_stats, black_info, freeze_info = None, None, None
    loudness = check_loudness(ffmpeg, media_path) if a_stream else None

    issues = []
    warnings = []

    if not v_stream:
        issues.append("NO_VIDEO_STREAM")
    if not decode_ok:
        issues.append("DECODE_ERROR")
    if luma_stats and luma_stats["max_frame_luma_jump"] > max_luma_jump:
        warnings.append(f"LUMA_JUMP:{luma_stats['max_frame_luma_jump']}>{max_luma_jump}")

    contract_check = None
    if prescreen and v_stream:
        if black_info and black_info["black_ratio"] >= max_black_ratio:
            issues.append(f"BLACK_FRAME:ratio={black_info['black_ratio']}>={max_black_ratio}")
        if freeze_info and luma_stats and luma_stats.get("frames_sampled", 0) >= 8:
            static_by_freeze = freeze_info["freeze_ratio"] >= max_freeze_ratio
            static_by_luma = (
                luma_stats.get("luma_range", 0.0) < min_luma_range
                and freeze_info["freeze_ratio"] >= 0.5
            )
            if static_by_freeze or static_by_luma:
                issues.append(
                    f"STATIC_FAKE_MOTION:freeze={freeze_info['freeze_ratio']},luma_range={luma_stats.get('luma_range')}"
                )
        contract_check = {
            "expected_frames": expected_frames,
            "actual_frames": nb_read_frames,
            "expected_fps": expected_fps,
            "actual_fps": round(fps, 3) if fps is not None else None,
            "expected_duration_sec": expected_duration_sec,
            "actual_duration_sec": round(duration, 3) if duration is not None else None,
        }
        if expected_frames is not None and nb_read_frames != expected_frames:
            issues.append(f"FRAME_MISMATCH:{nb_read_frames}!={expected_frames}")
        if expected_fps is not None and (fps is None or abs(fps - expected_fps) > 0.15):
            issues.append(f"FPS_MISMATCH:{round(fps, 3) if fps is not None else None}!={expected_fps}")
        if expected_duration_sec is not None and (
            duration is None or abs(duration - expected_duration_sec) > 0.25
        ):
            issues.append(f"DURATION_MISMATCH:{round(duration, 3) if duration is not None else None}!={expected_duration_sec}")

    if not a_stream:
        if require_audio:
            issues.append("MISSING_AUDIO_STREAM")
        else:
            warnings.append("NO_AUDIO_STREAM")
    elif loudness is not None:
        lufs = loudness.get("integrated_lufs")
        tp = loudness.get("true_peak_dbfs")
        if lufs is None or lufs <= -70.0:
            (issues if require_audio else warnings).append(f"SILENT_AUDIO:{lufs}")
        elif abs(lufs - target_lufs) > lufs_tolerance:
            warnings.append(f"LUFS_OUT_OF_RANGE:{lufs} (target {target_lufs}±{lufs_tolerance})")
        if tp is not None and tp > -1.0:
            warnings.append(f"TRUE_PEAK_HOT:{tp}dBFS")

    contact_sheet = None
    if contact_sheet_out is not None and v_stream and decode_ok:
        try:
            contact_sheet = generate_contact_sheet(
                ffmpeg=ffmpeg,
                media_path=media_path,
                out_path=contact_sheet_out,
                total_frames=nb_read_frames,
                duration_sec=duration,
                max_tile_px=max_tile_px,
                max_bytes=max_contact_sheet_bytes,
            )
        except Exception as exc:
            warnings.append(f"CONTACT_SHEET_FAILED:{exc}")
            contact_sheet = {"ok": False, "error": str(exc)}

    status = "FAIL" if issues else ("WARN" if warnings else "PASS")
    l1_5 = (
        classify_prescreen(issues, warnings, black_info, freeze_info, contract_check, contact_sheet)
        if prescreen
        else {"enabled": False}
    )

    return {
        "file": str(media_path),
        "bytes": media_path.stat().st_size,
        "sha256": sha256_file(media_path),
        "status": status,
        "issues": issues,
        "warnings": warnings,
        "video": {
            "codec": v_stream.get("codec_name"),
            "width": v_stream.get("width"),
            "height": v_stream.get("height"),
            "pix_fmt": v_stream.get("pix_fmt"),
            "fps": round(fps, 3) if fps is not None else None,
            "nb_read_frames": nb_read_frames,
            "duration_sec": round(duration, 3) if duration is not None else None,
        } if v_stream else None,
        "audio": {
            "codec": a_stream.get("codec_name"),
            "sample_rate": int(a_stream["sample_rate"]) if a_stream.get("sample_rate") else None,
            "channels": a_stream.get("channels"),
            "loudness": loudness,
        } if a_stream else None,
        "luma": luma_stats,
        "decode_errors": decode_errors,
        "l1_5": l1_5,
    }


def main():
    parser = argparse.ArgumentParser(description="Automated AIGC film quantitative QC & L1.5 pre-screen")
    parser.add_argument("media", type=Path, help="Video file to inspect")
    parser.add_argument("--ffmpeg", help="Path to ffmpeg executable")
    parser.add_argument("--ffprobe", help="Path to ffprobe executable")
    parser.add_argument("--target-lufs", type=float, default=-14.0)
    parser.add_argument("--lufs-tol", type=float, default=1.5)
    parser.add_argument("--max-luma-jump", type=float, default=28.0)
    parser.add_argument("--require-audio", action="store_true")
    parser.add_argument("--no-prescreen", action="store_true", help="Disable L1.5 black/freeze/root-cause checks")
    parser.add_argument("--contact-sheet", type=Path, help="Optional 5-frame contact sheet JPEG output path")
    parser.add_argument("--max-tile-px", type=int, default=512)
    parser.add_argument("--max-contact-sheet-bytes", type=int, default=200_000)
    parser.add_argument("--max-black-ratio", type=float, default=0.30)
    parser.add_argument("--max-freeze-ratio", type=float, default=0.85)
    parser.add_argument("--min-luma-range", type=float, default=0.8)
    parser.add_argument("--expected-frames", type=int)
    parser.add_argument("--expected-fps", type=float)
    parser.add_argument("--expected-duration", type=float)
    parser.add_argument("--out", type=Path, help="Optional JSON report output path")
    args = parser.parse_args()

    ffmpeg = find_binary("ffmpeg", args.ffmpeg, DEFAULT_FFMPEG_CANDIDATES)
    ffprobe = find_binary("ffprobe", args.ffprobe, DEFAULT_FFPROBE_CANDIDATES)
    report = inspect_media(
        args.media,
        ffmpeg=ffmpeg,
        ffprobe=ffprobe,
        target_lufs=args.target_lufs,
        lufs_tolerance=args.lufs_tol,
        max_luma_jump=args.max_luma_jump,
        require_audio=args.require_audio,
        prescreen=not args.no_prescreen,
        contact_sheet_out=args.contact_sheet,
        max_tile_px=args.max_tile_px,
        max_contact_sheet_bytes=args.max_contact_sheet_bytes,
        max_black_ratio=args.max_black_ratio,
        max_freeze_ratio=args.max_freeze_ratio,
        min_luma_range=args.min_luma_range,
        expected_frames=args.expected_frames,
        expected_fps=args.expected_fps,
        expected_duration_sec=args.expected_duration,
    )
    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    sys.exit(1 if report["status"] == "FAIL" else 0)


if __name__ == "__main__":
    main()
