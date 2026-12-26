import io
import os
import shutil
import subprocess

from PIL import Image, ImageDraw

DEFAULT_DIR = os.path.join("assets", "thumbs")
DEFAULT_COLORS = {
    "video": (200, 50, 50),
    "document": (40, 120, 200),
    "audio": (120, 60, 180),
    "animation": (40, 160, 90),
}


def ensure_default_thumbs():
    os.makedirs(DEFAULT_DIR, exist_ok=True)
    for kind, color in DEFAULT_COLORS.items():
        path = os.path.join(DEFAULT_DIR, f"{kind}.jpg")
        if not os.path.exists(path):
            im = Image.new("RGB", (320, 320), color)
            ImageDraw.Draw(im).text((120, 150), kind.upper(), fill=(255, 255, 255))
            im.save(path, "JPEG", quality=85)


def make_thumb_jpeg(src, dst, max_bytes=200 * 1024):
    with Image.open(src) as im:
        base = im.convert("RGB")
    for side in (320, 256, 200, 160):
        candidate = base.copy()
        candidate.thumbnail((side, side))
        for quality in (88, 75, 60, 45):
            buf = io.BytesIO()
            candidate.save(buf, "JPEG", quality=quality, optimize=True)
            if buf.tell() <= max_bytes:
                with open(dst, "wb") as f:
                    f.write(buf.getvalue())
                return dst
    raise ValueError("thumbnail could not be compressed")


def video_frame(src, out):
    if not shutil.which("ffmpeg"):
        return None
    subprocess.run(
        ["ffmpeg", "-y", "-ss", "1", "-i", src, "-frames:v", "1", "-vf", "scale=320:-2", out],
        capture_output=True,
        timeout=60,
    )
    return out if os.path.exists(out) else None
