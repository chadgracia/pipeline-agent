"""Deal Proof of Shares dropdown via update_deal and _format_deal.

Same approach as test_deal_valuation_role_deadline: pieces are pulled out with `ast`, the API is fake.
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
_FUNCS = {"_norm_role_label", "_seller_role_id", "_valuation_billions", "_deadline_date", "_is_direct_structure",
          "_proof_of_shares_id", "_format_deal", "_single_option_id", "_execute_tool_inner"}
_ASSIGNS = {"EST_VALUATION_FIELD", "SELLER_ROLE_FIELD", "DEADLINE_FIELD", "SELLER_ROLE_MAP", "STRUCTURE_FIELD",
            "STRUCTURE_DIRECT_ID", "STRUCTURE_FUND_ID", "SELLER_ROLE_DIRECT_NOTICE",
            "PROOF_OF_SHARES_FIELD", "PROOF_OF_SHARES_MAP", "SELLER_LEGAL_FIELD", "BUYER_LEGAL_FIELD", "AGENT_AGREEMENT_LABELS"}
_body = [n for n in _tree.body
         if (isinstance(n, ast.FunctionDef) and n.name in _FUNCS)
         or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) in _ASSIGNS for t in n.targets))]
_ns = {"logger": logging.getLogger("test"), "re": re, "date": date, "datetime": datetime, "timezone": timezone,
       "_DEAL_FIELDS": {k: {"values": {}} for k in ("deal_type", "structure", "class", "nexus", "series", "layers")}}
exec(compile(ast.Module(body=_body, type_ignores=[]), str(_SRC), "exec"), _ns)

FIELD = "custom_label_4016595"
IDS = {"Not requested": 7233432, "Requested": 7233433, "Received": 7233434, "Approved by Glen": 7233435}


def update(fields):
    puts = []

    def api(method, endpoint, payload=None):
        if method == "PUT":
            puts.append(payload["deal"])
        return {"status": 200, "data": {"custom_fields": {}}}
    _ns["call_pipeline_api"] = api
    return _ns["_execute_tool_inner"]("update_deal", {"deal_id": 1, "fields": fields}), puts


class ProofOfShares(unittest.TestCase):
    def test_every_label_writes_its_id_and_nothing_else(self):
        for label, oid in IDS.items():
            for key, value in (("proof_of_shares", label), ("proof_of_shares", label.upper()),
                               ("proof_of_shares", oid), (FIELD, label), (FIELD, str(oid))):
                out, puts = update({key: value})
                self.assertTrue(out.get("success"), out)
                self.assertEqual(puts, [{"custom_fields": {FIELD: oid}}])

    def test_clear(self):
        for value in (None, ""):
            _, puts = update({"proof_of_shares": value})
            self.assertEqual(puts, [{"custom_fields": {FIELD: None}}])

    def test_unknown_value_is_refused_without_write(self):
        for key in ("proof_of_shares", FIELD):
            for value in ("approved", "sent", 7000234):
                out, puts = update({key: value})
                self.assertIn("Approved by Glen", out["error"])
                self.assertEqual(puts, [])

    def test_deal_shows_status(self):
        fmt = _ns["_format_deal"]
        self.assertEqual(fmt({"id": 1, "custom_fields": {FIELD: IDS["Received"]}})["proof_of_shares"], "Received")
        self.assertIsNone(fmt({"id": 1, "custom_fields": {}})["proof_of_shares"])


if __name__ == "__main__":
    unittest.main()
