"""Add ?v=<hash of the file> to the address of every own stylesheet and script in the built site.

Pages are always fresh, but the CDN and browsers keep these files for hours. With
the hash, a page never meets the old stylesheet. Files in assets/vendor already
have their version in the path.
"""

from __future__ import annotations

import hashlib
import re
import sys
from functools import cache
from pathlib import Path

ADDRESS = re.compile(r'\b(href|src)="/((?!assets/vendor/)[^"?#]+\.(?:css|js))"')


def version_assets(site: Path) -> int:
    @cache
    def version(path: str) -> str:
        return hashlib.sha256((site / path).read_bytes()).hexdigest()[:12]

    changed = 0
    for page in site.rglob("*.html"):
        html = page.read_text(encoding="utf-8")
        versioned = ADDRESS.sub(lambda match: f'{match[1]}="/{match[2]}?v={version(match[2])}"', html)
        if versioned != html:
            page.write_text(versioned, encoding="utf-8")
            changed += 1
    return changed


if __name__ == "__main__":
    pages = version_assets(Path(sys.argv[1]))
    if pages == 0:
        raise SystemExit("No page names a stylesheet or a script.")
    print(f"Versioned the stylesheets and scripts of {pages} pages.")
