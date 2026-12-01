"""Company Transferability (custom_label_3900670) via update_company.

lambda_function.py reads S3 at import time, so the helpers and the tool dispatcher are pulled out
with `ast` and run against a fake Pipeline API (nothing leaves the process).
Run: python3 -m unittest discover tests
"""
import ast
import logging
import pathlib
import unittest
from datetime import date

_SRC = pathlib.Path(__file__).resolve().parent.parent / "lambda_function.py"
_tree = ast.parse(_SRC.read_text())
_FUNCS = {"resolve_transferability", "transferability_labels", "drop_empty_summary", "_execute_tool_inner"}
_ASSIGNS = {"TRANSFERABILITY_FIELD", "TRANSFERABILITY_OPTIONS", "TRANSFERABILITY_DESC", "EMPTY_SUMMARY_NOTE",
            "COMPANY_ADDRESS_FIELDS", "HIIVE_ASK_FIELD", "HIIVE_BID_FIELD", "HIIVE_ASK_DATE_FIELD",
            "HIIVE_BID_DATE_FIELD", "INDUSTRY_MAP", "SUMMARY_RULES"}
_body = [n for n in _tree.body
         if (isinstance(n, ast.FunctionDef) and n.name in _FUNCS)
         or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) in _ASSIGNS for t in n.targets))]
_ns = {"logger": logging.getLogger("test"), "date": date,
       "guard_phone_fields": lambda fields, country, keys=(): [],
       "entity_form_trigger": lambda: None}
exec(compile(ast.Module(body=_body, type_ignores=[]), str(_SRC), "exec"), _ns)
resolve = _ns["resolve_transferability"]
labels = _ns["transferability_labels"]
FIELD = _ns["TRANSFERABILITY_FIELD"]

DA, OAT, DB, OP, OCT = 6888891, 6888892, 6888893, 6997487, 6997488


class FakePipeline:
    """Records every call; GET returns a company whose Transferability is `existing`."""
    def __init__(self, existing):
        self.existing = existing
        self.calls = []

    def api(self, method, endpoint, payload=None):
        self.calls.append((method, endpoint, payload))
        if method == "GET":
            return {"status": 200, "data": {"id": 1, "custom_fields": {FIELD: self.existing}}}
        return {"status": 200, "data": {}}

    def put(self, company_id, payload, check_keys):
        return self.api("PUT", f"/companies/{company_id}.json", payload), []

    @property
    def writes(self):
        return [c for c in self.calls if c[0] != "GET"]


def run_update(fields, existing=None):
    fake = FakePipeline(existing if existing is not None else [])
    _ns["call_pipeline_api"] = fake.api
    _ns["put_company_checked"] = fake.put
    out = _ns["_execute_tool_inner"]("update_company", {"company_id": 1, "fields": fields})
    return out, fake


class ResolveTransferability(unittest.TestCase):
    def test_label_mapping(self):
        self.assertEqual(resolve({"transferability": ["Only Preferred", "Only Current Cap Table"]}),
                         ([OP, OCT], None))
        self.assertEqual(resolve({"transferability": "Direct Blocked"}), ([DB], None))

    def test_case_insensitive_and_trimmed(self):
        self.assertEqual(resolve({"transferability": ["  direct BLOCKED ", "only approved transactors"]}),
                         ([DB, OAT], None))

    def test_unknown_label_refused_lists_valid(self):
        ids, err = resolve({"transferability": ["Direct Blocked", "Locked"]})
        self.assertIsNone(ids)
        for label in ("Direct Allowed", "Only Approved Transactors", "Direct Blocked", "Only Preferred",
                      "Only Current Cap Table"):
            self.assertIn(label, err)
        self.assertIn("nothing was written", err)

    def test_direct_allowed_with_other_refused(self):
        ids, err = resolve({"transferability": ["Direct Allowed", "Only Preferred"]})
        self.assertIsNone(ids)
        self.assertIn("Direct Allowed", err)
        self.assertEqual(resolve({"transferability": ["Direct Allowed"]}), ([DA], None))

    def test_raw_ids(self):
        self.assertEqual(resolve({FIELD: [DB]}), ([DB], None))
        self.assertEqual(resolve({FIELD: f"{OP},{OCT}"}), ([OP, OCT], None))

    def test_raw_bad_id_refused(self):
        ids, err = resolve({FIELD: [DB, 4002734]})
        self.assertIsNone(ids)
        self.assertIn("4002734", err)

    def test_absent_is_noop(self):
        self.assertEqual(resolve({"hiive_bid": 5}), (None, None))

    def test_labels_from_stored_value(self):
        self.assertEqual(labels([DA]), ["Direct Allowed"])
        self.assertEqual(labels(f"{OP},{OCT}"), ["Only Preferred", "Only Current Cap Table"])
        self.assertEqual(labels(None), [])


class UpdateCompanyTransferability(unittest.TestCase):
    def test_replace_not_merge_and_reports_previous(self):
        out, fake = run_update({"transferability": ["Direct Blocked"]}, existing=[DA])
        self.assertTrue(out["success"])
        self.assertEqual(len(fake.writes), 1)
        sent = fake.writes[0][2]["company"]["custom_fields"][FIELD]
        self.assertEqual(sent, [DB])  # Direct Allowed NOT carried over
        self.assertEqual(out["previous_transferability"], ["Direct Allowed"])
        self.assertEqual(out["new_transferability"], ["Direct Blocked"])
        self.assertIn("previous_transferability", out["message"])
        self.assertIn("hourly refresh", out["message"])

    def test_unknown_label_writes_nothing(self):
        out, fake = run_update({"transferability": ["Blocked-ish"], "hiive_bid": 12.5})
        self.assertFalse(out["success"])
        self.assertEqual(fake.calls, [])
        self.assertIn("Only Current Cap Table", out["error"])

    def test_direct_allowed_combo_writes_nothing(self):
        out, fake = run_update({"transferability": ["Direct Allowed", "Direct Blocked"]})
        self.assertFalse(out["success"])
        self.assertEqual(fake.calls, [])

    def test_raw_bad_id_writes_nothing(self):
        out, fake = run_update({FIELD: [6888899]})
        self.assertFalse(out["success"])
        self.assertEqual(fake.calls, [])

    def test_raw_valid_id_replaces(self):
        out, fake = run_update({FIELD: [OAT]}, existing=[OP, OCT])
        self.assertTrue(out["success"])
        self.assertEqual(fake.writes[0][2]["company"]["custom_fields"][FIELD], [OAT])
        self.assertEqual(out["previous_transferability"], ["Only Preferred", "Only Current Cap Table"])
        self.assertNotIn("hourly refresh", out["message"])

    def test_not_in_merge_set(self):
        src = _SRC.read_text()
        line = next(l for l in src.splitlines() if "COMPANY_MULTI_SELECT = {" in l)
        self.assertNotIn("3900670", line)

    def test_untouched_when_absent(self):
        out, fake = run_update({"hiive_bid": 12.5})
        self.assertTrue(out["success"])
        self.assertNotIn("previous_transferability", out)
        self.assertNotIn(FIELD, fake.writes[0][2]["company"]["custom_fields"])


if __name__ == "__main__":
    unittest.main()
