"""Minimal ClickHouse HTTP client used by the ClickHouse benchmarks (CH_URL, CH_USER, CH_PASSWORD)."""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import urllib.request
from pathlib import Path

class ClickHouse:
    def __init__(self, url: str, user: str, password: str):
        self.url = url.rstrip("/")
        self.auth = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    def query(self, sql: str, fmt: bool = True, settings: str = "") -> dict | str:
        body = (sql + (" FORMAT JSONCompact" if fmt else "")).encode()
        req = urllib.request.Request(f"{self.url}/?{settings}", data=body, method="POST",
                                     headers={"Authorization": self.auth})
        with urllib.request.urlopen(req, timeout=3600) as r:
            text = r.read().decode()
        return json.loads(text) if fmt else text
