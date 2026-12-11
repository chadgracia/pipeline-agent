"""Deal Est. Valuation (billions), Seller Role and Deadline via the deal tools.

lambda_function.py reads S3 at import time, so the helpers and the tool dispatcher are pulled out
with `ast` and run against a fake Pipeline API (nothing leaves the process).
Run: python3 -m unittest discover tests
"""
import ast
import logging
import pathlib
import re
import unittest
from datetime import date, datetime, timezone

_SRC = pathlib.Path(__file__).resolve().parent.parent / "lambda_function.py"
_tree = ast.parse(_SRC.read_text())
_FUNCS = {"_norm_role_label", "_seller_role_id", "_valuation_billions", "_deadline_date",
          "_format_deal", "_execute_tool_inner"}
_ASSIGNS = {"EST_VALUATION_FIELD", "SELLER_ROLE_FIELD", "DEADLINE_FIELD", "SELLER_ROLE_MAP"}
_body = [n for n in _tree.body
         if (isinstance(n, ast.FunctionDef) and n.name in _FUNCS)
         or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) in _ASSIGNS for t in n.targets))]
_ns = {"logger": logging.getLogger("test"), "re": re, "date": date, "datetime": datetime, "timezone": timezone,
       "_DEAL_FIELDS": {k: {"values": {}} for k in ("deal_type", "structure", "class", "nexus", "series", "layers")}}
exec(compile(ast.Module(body=_body, type_ignores=[]), str(_SRC), "exec"), _ns)

val = _ns["_valuation_billions"]
role = _ns["_seller_role_id"]
dl = _ns["_deadline_date"]


class FakePipeline:
    def __init__(self):
        self.calls = []

    def api(self, method, endpoint, payload=None):
        self.calls.append((method, endpoint, payload))
        return {"status": 200, "data": {"custom_fields": {}}}


def run_update(fields):
    fake = FakePipeline()
    _ns["call_pipeline_api"] = fake.api
    out = _ns["_execute_tool_inner"]("update_deal", {"deal_id": 55877301, "fields": fields})
    return out, fake


class Helpers(unittest.TestCase):
    def test_valuation_billions(self):
        self.assertEqual(val(230), 230)
        self.assertEqual(val("230"), 230)
        self.assertEqual(val("$230B"), 230)
        self.assertEqual(val("900M"), 0.9)
        self.assertEqual(val("1.5 billion"), 1.5)
        self.assertEqual(val(230000000000), 230)
        self.assertEqual(val("230,000,000,000"), 230)
        self.assertEqual(val(0.9), 0.9)
        self.assertIsNone(val(""))
        self.assertIsNone(val(0))
        self.assertIsNone(val("unknown"))

    def test_seller_role(self):
        self.assertEqual(role("GP - syndicating new allocation"), 7020357)
        self.assertEqual(role("GP — syndicating new allocation"), 7020357)
        self.assertEqual(role("gp–syndicating NEW allocation"), 7020357)
        self.assertEqual(role("LP - platform holder"), 7000235)
        self.assertEqual(role(7205050), 7205050)
        self.assertIsNone(role("buyer"))
        self.assertIsNone(role(12345))

    def test_deadline(self):
        self.assertEqual(dl("2026-12-18"), "2026-12-18")
        self.assertEqual(dl("2026/12/18"), "2026-12-18")
        self.assertIsNone(dl("next Friday"))
        self.assertIsNone(dl(""))


class UpdateDeal(unittest.TestCase):
    def test_writes_all_three(self):
        out, fake = run_update({"est_valuation": 230, "seller_role": "GP — syndicating new allocation",
                                "deadline": "2026/12/18"})
        self.assertTrue(out.get("success"), out)
        put = [c for c in fake.calls if c[0] == "PUT"][0]
        cf = put[2]["deal"]["custom_fields"]
        self.assertEqual(cf["custom_label_4009563"], 230)
        self.assertEqual(cf["custom_label_3938748"], 7020357)
        self.assertEqual(cf["custom_label_4006402"], "2026-12-18")
        self.assertNotIn("est_valuation", put[2]["deal"])

    def test_full_dollars_normalized(self):
        out, fake = run_update({"est_valuation": 230000000000})
        cf = [c for c in fake.calls if c[0] == "PUT"][0][2]["deal"]["custom_fields"]
        self.assertEqual(cf["custom_label_4009563"], 230)

    def test_bad_values_refused_without_write(self):
        for fields in ({"seller_role": "buyer"}, {"deadline": "soon"}, {"est_valuation": "unknown"}):
            out, fake = run_update(fields)
            self.assertIn("error", out)
            self.assertFalse([c for c in fake.calls if c[0] == "PUT"])


class FormatDeal(unittest.TestCase):
    def test_exposes_fields(self):
        d = _ns["_format_deal"]({"id": 1, "custom_fields": {"custom_label_4009563": 230,
                                                          "custom_label_3938748": 7020357,
                                                          "custom_label_4006402": "2026-12-18"}})
        self.assertEqual(d["est_valuation_b"], 230)
        self.assertEqual(d["seller_role"], "GP - syndicating new allocation")
        self.assertEqual(d["deadline"], "2026-12-18")


if __name__ == "__main__":
    unittest.main()
