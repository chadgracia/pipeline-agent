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
_FUNCS = {"_norm_role_label", "_seller_role_id", "_valuation_billions", "_deadline_date", "_is_direct_structure",
          "_proof_of_shares_id", "_format_deal", "_single_option_id", "_execute_tool_inner"}
_ASSIGNS = {"EST_VALUATION_FIELD", "SELLER_ROLE_FIELD", "DEADLINE_FIELD", "SELLER_ROLE_MAP",
            "STRUCTURE_FIELD", "STRUCTURE_DIRECT_ID", "STRUCTURE_FUND_ID", "SELLER_ROLE_DIRECT_NOTICE",
            "LAST_CONFIRMED_FIELD", "PROOF_OF_SHARES_FIELD", "PROOF_OF_SHARES_MAP", "SELLER_LEGAL_FIELD", "BUYER_LEGAL_FIELD", "AGENT_AGREEMENT_LABELS"}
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


ROLE, STRUCT = "custom_label_3938748", "custom_label_3064360"
DIRECT, FUND, FORWARD = 6250090, 5077906, 5077903


class DirectDealsHaveNoSellerRole(unittest.TestCase):
    def setUp(self):
        fields = _ns["_DEAL_FIELDS"]
        saved = {k: fields[k]["values"] for k in ("structure", "deal_type")}
        fields["structure"]["values"] = {"Direct": DIRECT, "Fund": FUND, "Forward": FORWARD}
        fields["deal_type"]["values"] = {"sell": 5011675, "buy": 5077819}
        self.addCleanup(lambda: [fields[k].update(values=v) for k, v in saved.items()])

    def create(self, structure, offer_structure=None):
        writes = []

        def api(method, endpoint, payload=None):
            if method == "POST":
                writes.append(payload["deal"]["custom_fields"])
                return {"status": 200, "data": {"id": 1}}
            return {"status": 200, "data": {"name": "Kraken"}}
        _ns.update(call_pipeline_api=api, find_duplicate_deals=lambda *a: [], _CURRENT_EMAIL=None, build_deal_name=lambda *a: "Kraken: Sell",
                   _parse_web_offer=lambda *a: offer_structure, _offer_applies=lambda o, *a: bool(o),
                   _offer_structure=lambda o: (o, "offer form", None))
        out = _ns["_execute_tool_inner"]("create_deal", {
            "name": "Kraken: Sell", "company_id": 1, "primary_contact_id": 2, "deal_stage_id": 2109142,
            "deal_type": "sell", "structure": structure, "seller_role": "LP - GP consent obtained"})
        self.assertTrue(out.get("success"), out)
        return out, writes[0]

    def update(self, fields, live=None, status=200):
        calls = []

        def api(method, endpoint, payload=None):
            calls.append((method, payload))
            return {"status": status if method == "GET" else 200, "data": {"custom_fields": {STRUCT: live}}}
        _ns["call_pipeline_api"] = api
        out = _ns["_execute_tool_inner"]("update_deal", {"deal_id": 1, "fields": fields})
        self.assertTrue(out.get("success"), out)
        put = [c for c in calls if c[0] == "PUT"][0][1]["deal"].get("custom_fields", {})
        return out, put, [c[0] for c in calls]

    def test_create_direct_drops_role(self):
        for structure in (["Direct"], ["Direct", "Forward"]):
            out, cf = self.create(structure)
            self.assertNotIn(ROLE, cf)
            self.assertIn("seller_role_notice", out)

    def test_create_fund_keeps_role(self):
        out, cf = self.create(["Fund"])
        self.assertEqual(cf[ROLE], 7000233)
        self.assertNotIn("seller_role_notice", out)

    def test_web_offer_switching_to_direct_drops_role(self):
        out, cf = self.create(["Fund"], offer_structure=["Direct"])
        self.assertEqual(cf[STRUCT], [DIRECT])
        self.assertNotIn(ROLE, cf)

    def test_update_to_direct_clears_role(self):
        for fields in ({"structure": ["Direct"]}, {STRUCT: [DIRECT]}, {STRUCT: str(DIRECT)}):
            _, cf, methods = self.update(fields)
            self.assertIn(ROLE, cf)
            self.assertIsNone(cf[ROLE])
            self.assertEqual(methods, ["PUT"])

    def test_role_on_live_direct_deal_is_blanked(self):
        for fields in ({"seller_role": "LP - GP consent needed"}, {ROLE: 7000234}):
            out, cf, _ = self.update(fields, live=[DIRECT, FORWARD])
            self.assertIsNone(cf[ROLE])
            self.assertIn("seller_role_notice", out)

    def test_role_on_live_fund_deal_is_written(self):
        out, cf, _ = self.update({"seller_role": "LP - GP consent needed"}, live=[FUND])
        self.assertEqual(cf[ROLE], 7000234)
        self.assertNotIn("seller_role_notice", out)

    def test_failed_lookup_proceeds(self):
        _, cf, _ = self.update({"seller_role": "LP - GP consent needed"}, live=[DIRECT], status=500)
        self.assertEqual(cf[ROLE], 7000234)

    def test_unrelated_update_makes_no_lookup(self):
        _, cf, methods = self.update({"net": 40}, live=[DIRECT])
        self.assertNotIn(ROLE, cf)
        self.assertEqual(methods, ["PUT"])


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
