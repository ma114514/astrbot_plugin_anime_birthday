"""Build a reproducible flat AstrBot ZIP with only installation files."""

import sys
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

import yaml

ROOT = Path(__file__).resolve().parent
FILES = (
    "main.py",
    "birthday_service.py",
    "moegirl_api.py",
    "storage.py",
    "_conf_schema.json",
    "metadata.yaml",
    "requirements.txt",
    "README.md",
    "LICENSE",
)


def build(output: Path) -> Path:
    meta = yaml.safe_load((ROOT / "metadata.yaml").read_text(encoding="utf-8"))
    output.mkdir(parents=True, exist_ok=True)
    target = output / f"{meta['name']}_{meta['version']}.zip"
    with ZipFile(target, "w") as archive:
        for name in FILES:
            info = ZipInfo(name)
            info.external_attr = 0o644 << 16
            archive.writestr(info, (ROOT / name).read_bytes(), compress_type=ZIP_DEFLATED)
    with ZipFile(target) as archive:
        if (
            archive.testzip()
            or tuple(archive.namelist()) != FILES
            or any(archive.read(name) != (ROOT / name).read_bytes() for name in FILES)
        ):
            raise RuntimeError("ZIP 内容不匹配")
    return target


if __name__ == "__main__":
    print(build(Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT.parent))
