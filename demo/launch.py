"""Double-click launcher: reuse a running dashboard or start one, then open it."""
from __future__ import annotations

import sys
import urllib.request
import webbrowser
from pathlib import Path

URL = "http://127.0.0.1:57680"

# Allow running this file directly rather than as `python -m demo`.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:
    with urllib.request.urlopen(f"{URL}/api/health", timeout=0.7) as response:
        if response.status == 200:
            webbrowser.open(URL)
            raise SystemExit(0)
except OSError:
    pass

from demo.server import serve  # noqa: E402

serve(open_browser=True)
