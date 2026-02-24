"""
report.py — HTML and JSON test report generator for chaos test results.

Usage (from conftest or CLI):
    reporter = ChaosReporter()
    reporter.record("test_leader_failover", passed=True, duration=4.2,
                    timeline=[...], notes="Leader re-elected in 2.1s")
    reporter.write_html("chaos-report.html")
    reporter.write_json("chaos-report.json")

Pytest plugin usage:
    Pass --chaos-report=report.html to pytest to auto-generate.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import List, Optional


@dataclass
class TestResult:
    name: str
    passed: bool
    duration: float
    timeline: List[str] = field(default_factory=list)
    notes: str = ""
    cluster_snapshots: List[dict] = field(default_factory=list)
    error: Optional[str] = None


class ChaosReporter:
    def __init__(self) -> None:
        self._results: List[TestResult] = []
        self._start_time = time.time()

    def record(
        self,
        name: str,
        passed: bool,
        duration: float,
        timeline: Optional[List[str]] = None,
        notes: str = "",
        cluster_snapshots: Optional[List[dict]] = None,
        error: Optional[str] = None,
    ) -> None:
        self._results.append(TestResult(
            name=name,
            passed=passed,
            duration=duration,
            timeline=timeline or [],
            notes=notes,
            cluster_snapshots=cluster_snapshots or [],
            error=error,
        ))

    # ------------------------------------------------------------------ JSON
    def write_json(self, path: str) -> None:
        data = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "total_duration_s": round(time.time() - self._start_time, 2),
            "summary": {
                "total": len(self._results),
                "passed": sum(1 for r in self._results if r.passed),
                "failed": sum(1 for r in self._results if not r.passed),
            },
            "tests": [asdict(r) for r in self._results],
        }
        Path(path).write_text(json.dumps(data, indent=2))
        print(f"[report] JSON written to {path}")

    # ------------------------------------------------------------------ HTML
    def write_html(self, path: str) -> None:
        Path(path).write_text(self._render_html())
        print(f"[report] HTML written to {path}")

    def _render_html(self) -> str:
        passed = sum(1 for r in self._results if r.passed)
        failed = len(self._results) - passed
        rows = "".join(self._row_html(r) for r in self._results)
        return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>DKV Chaos Report</title>
<style>
  body {{ font-family: 'Segoe UI', sans-serif; max-width: 1100px; margin: 2rem auto; color: #1a1a2e; }}
  h1   {{ color: #16213e; }}
  .summary {{ display: flex; gap: 1rem; margin: 1rem 0; }}
  .badge {{ padding: .4rem .8rem; border-radius: 6px; font-weight: bold; color: #fff; }}
  .green  {{ background: #27ae60; }}
  .red    {{ background: #e74c3c; }}
  .blue   {{ background: #2980b9; }}
  table {{ width: 100%; border-collapse: collapse; margin-top: 1rem; }}
  th, td {{ border: 1px solid #dde; padding: .5rem .75rem; text-align: left; vertical-align: top; }}
  th {{ background: #eef2ff; }}
  tr.pass {{ background: #f0fff4; }}
  tr.fail {{ background: #fff5f5; }}
  .tl-item {{ font-size: .85rem; color: #555; }}
  pre {{ font-size: .8rem; background: #f4f4f4; padding: .5rem; overflow: auto; }}
</style>
</head>
<body>
<h1>DKV Chaos Test Report</h1>
<p>Generated: {time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}</p>
<div class="summary">
  <span class="badge blue">{len(self._results)} total</span>
  <span class="badge green">{passed} passed</span>
  <span class="badge red">{failed} failed</span>
</div>
<table>
<thead><tr>
  <th>Test</th><th>Result</th><th>Duration</th><th>Timeline</th><th>Notes / Error</th>
</tr></thead>
<tbody>{rows}</tbody>
</table>
</body>
</html>"""

    def _row_html(self, r: TestResult) -> str:
        status = "PASS" if r.passed else "FAIL"
        css = "pass" if r.passed else "fail"
        color = "green" if r.passed else "red"
        tl = "".join(f'<div class="tl-item">• {e}</div>' for e in r.timeline)
        note = r.notes or ""
        if r.error:
            note += f'<pre>{r.error}</pre>'
        return f"""<tr class="{css}">
  <td>{r.name}</td>
  <td><span class="badge {color}">{status}</span></td>
  <td>{r.duration:.2f}s</td>
  <td>{tl}</td>
  <td>{note}</td>
</tr>"""


# -----------------------------------------------------------------------
# pytest plugin integration
# -----------------------------------------------------------------------

_reporter: Optional[ChaosReporter] = None


def pytest_configure(config):
    global _reporter
    _reporter = ChaosReporter()


def pytest_runtest_logreport(report):
    if report.when != "call":
        return
    global _reporter
    passed = report.passed
    duration = report.duration
    error = None
    if report.failed:
        error = str(report.longrepr)
    _reporter.record(
        name=report.nodeid,
        passed=passed,
        duration=duration,
        error=error,
    )


def pytest_sessionfinish(session, exitstatus):
    global _reporter
    out_html = session.config.getoption("--chaos-report", default="chaos-report.html")
    _reporter.write_html(out_html)
    _reporter.write_json(out_html.replace(".html", ".json"))


def pytest_addoption(parser):
    parser.addoption(
        "--chaos-report",
        default="chaos-report.html",
        help="Path for the chaos HTML report (default: chaos-report.html)",
    )
