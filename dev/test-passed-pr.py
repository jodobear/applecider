"""Run the common receipt controls and verify Applecider's local policy."""

from pathlib import Path
import re
import runpy
import unittest

from shared.passed_pr import decide
from shared.test_scope import Guidance
from shared.test_passed_pr import BASE, JOBS, MERGE, PassedPr, receipt
from test_export_shared import ExportShared

DEV = Path(__file__).resolve().parent
POLICY = runpy.run_path(str(DEV / "passed-pr"))


class Applecider(unittest.TestCase):
    def test_full_inventory(self):
        # Observed on PR 161. A missing WASM job used to qualify for reuse.
        checks = ["checks / Local relays", "checks / Native checks", "checks / WASM probe",
                  "checks / Dependency audit", "checks / Android ARM64 link"]
        workflow = (DEV.parent / ".github/workflows/checks.yml").read_text()
        names = re.findall(r"^    name: (.+)$", workflow, re.MULTILINE)
        self.assertCountEqual([*checks, "checks / Guidance"], ["checks / " + name for name in names])
        data = receipt("checks.yml", checks)

        def passed():
            return decide(data.__getitem__, "o/r", MERGE, BASE, POLICY["WORKFLOW"], POLICY["CHECKS"])[0]

        self.assertTrue(passed())
        data[JOBS]["jobs"].pop(3)
        data[JOBS]["total_count"] -= 1
        self.assertFalse(passed())


if __name__ == "__main__":
    unittest.main()
