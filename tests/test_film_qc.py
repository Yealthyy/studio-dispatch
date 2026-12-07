import json
import shutil
import subprocess
import sys
import unittest
from pathlib import Path

from qc import film_qc

ROOT = Path(__file__).resolve().parent.parent
TEST_TMP = ROOT / ".test-tmp" / "film_qc"


class FilmQCPrescreenTests(unittest.TestCase):
    def setUp(self):
        self.ffmpeg = film_qc.find_binary("ffmpeg", None, film_qc.DEFAULT_FFMPEG_CANDIDATES)
        self.ffprobe = film_qc.find_binary("ffprobe", None, film_qc.DEFAULT_FFPROBE_CANDIDATES)
        if TEST_TMP.exists():
            shutil.rmtree(TEST_TMP)
        TEST_TMP.mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        if TEST_TMP.exists():
            shutil.rmtree(TEST_TMP, ignore_errors=True)

    def _run_ffmpeg(self, args: list[str]) -> None:
        res = subprocess.run(
            [self.ffmpeg, "-y", "-v", "error", *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        )
        if res.returncode != 0:
            self.fail(f"ffmpeg failed: {res.stderr}")

    def test_01_dynamic_clip_passes_and_builds_contact_sheet(self):
        clip = TEST_TMP / "dynamic.mp4"
        sheet = TEST_TMP / "dynamic_sheet.jpg"
        self._run_ffmpeg([
            "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=24:duration=2",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=2",
            "-c:v", "libx264", "-pix_fmt", "yuv420p",
            "-c:a", "aac",
            str(clip),
        ])

        report = film_qc.inspect_media(
            clip,
            ffmpeg=self.ffmpeg,
            ffprobe=self.ffprobe,
            contact_sheet_out=sheet,
            target_lufs=-20.0,
            lufs_tolerance=3.0,
            expected_frames=48,
            expected_fps=24.0,
            expected_duration_sec=2.0,
            require_audio=True,
        )
        self.assertEqual(report["issues"], [])
        self.assertEqual(report["l1_5"]["verdict"], "NEEDS_L2_REVIEW")
        self.assertFalse(report["l1_5"]["skip_l2_aesthetic"])
        cs = report["l1_5"]["contact_sheet"]
        self.assertIsNotNone(cs)
        self.assertTrue(cs["ok"])
        self.assertEqual(cs["cols"], 5)
        self.assertEqual(cs["indices"], [0, 12, 24, 35, 47])
        self.assertTrue(sheet.is_file())
        self.assertGreater(cs["bytes"], 0)
        self.assertLessEqual(cs["bytes"], 200_000)

        # Verify actual contact sheet dimensions via ffprobe (<= 512px per tile)
        probe = film_qc.run_ffprobe(self.ffprobe, sheet)
        v = probe["streams"][0]
        self.assertLessEqual(v["width"], 5 * 512)
        self.assertLessEqual(v["height"], 512)

    def test_02_black_clip_rejected_before_l2(self):
        clip = TEST_TMP / "black.mp4"
        self._run_ffmpeg([
            "-f", "lavfi", "-i", "color=c=black:size=320x180:rate=24:duration=2",
            "-c:v", "libx264", "-pix_fmt", "yuv420p",
            str(clip),
        ])

        report = film_qc.inspect_media(clip, ffmpeg=self.ffmpeg, ffprobe=self.ffprobe)
        self.assertEqual(report["status"], "FAIL")
        self.assertEqual(report["l1_5"]["verdict"], "REJECT_TECHNICAL")
        self.assertTrue(report["l1_5"]["skip_l2_aesthetic"])
        self.assertTrue(report["l1_5"]["technical_retryable"])
        self.assertTrue(any(c.startswith("BLACK_FRAME") for c in report["l1_5"]["technical_codes"]))
        self.assertGreaterEqual(report["l1_5"]["black"]["black_ratio"], 0.9)

    def test_03_static_frozen_clip_rejected_as_fake_motion(self):
        clip = TEST_TMP / "static.mp4"
        self._run_ffmpeg([
            "-f", "lavfi", "-i", "color=c=0x226688:size=320x180:rate=24:duration=2",
            "-c:v", "libx264", "-pix_fmt", "yuv420p",
            str(clip),
        ])

        report = film_qc.inspect_media(clip, ffmpeg=self.ffmpeg, ffprobe=self.ffprobe)
        self.assertEqual(report["status"], "FAIL")
        self.assertEqual(report["l1_5"]["verdict"], "REJECT_TECHNICAL")
        self.assertTrue(report["l1_5"]["skip_l2_aesthetic"])
        self.assertTrue(any(c.startswith("STATIC_FAKE_MOTION") for c in report["l1_5"]["technical_codes"]))

    def test_04_contract_mismatch_and_cli_exit_code(self):
        clip = TEST_TMP / "short.mp4"
        sheet = TEST_TMP / "short_sheet.jpg"
        out_json = TEST_TMP / "qc.json"
        self._run_ffmpeg([
            "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=24:duration=1",
            "-c:v", "libx264", "-pix_fmt", "yuv420p",
            str(clip),
        ])

        res = subprocess.run(
            [
                sys.executable, "-B", str(ROOT / "qc" / "film_qc.py"),
                str(clip),
                "--expected-frames", "99",
                "--contact-sheet", str(sheet),
                "--out", str(out_json),
            ],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        )
        self.assertEqual(res.returncode, 1)
        data = json.loads(out_json.read_text(encoding="utf-8"))
        self.assertTrue(any(c.startswith("FRAME_MISMATCH") for c in data["l1_5"]["technical_codes"]))
        self.assertTrue(sheet.is_file())


if __name__ == "__main__":
    unittest.main()
