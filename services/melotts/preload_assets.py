from __future__ import annotations

import os
import pathlib
import urllib.request


ASSET_URLS = {
    "config.json": "https://myshell-public-repo-host.s3.amazonaws.com/openvoice/basespeakers/KR/config.json",
    "checkpoint.pth": "https://myshell-public-repo-host.s3.amazonaws.com/openvoice/basespeakers/KR/checkpoint.pth",
}


def main() -> None:
    asset_dir = pathlib.Path(os.getenv("MELOTTS_ASSET_DIR", "/opt/melotts-assets/kr"))
    asset_dir.mkdir(parents=True, exist_ok=True)

    for filename, url in ASSET_URLS.items():
        destination = asset_dir / filename
        with urllib.request.urlopen(url) as response:
            destination.write_bytes(response.read())

        if destination.stat().st_size == 0:
            raise RuntimeError(f"downloaded empty asset: {destination}")

        print(f"preloaded {destination}")


if __name__ == "__main__":
    main()
