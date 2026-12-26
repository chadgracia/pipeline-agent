"""create_deal must not open a second deal for a position that already has one.

A signed agent agreement once created a second deal for a position that already had one. Two causes are covered here. The
duplicate check read the wrong key of the API response ("deals", the API sends "entries"), so it never
found anything; and it only compared the primary contact, while the contact was not the person who signed.
The fake API below therefore answers in the real shape. Run: python3 -m unittest discover tests
"""
import ast
import logging
import pathlib
import re
import unicodedata
import unittest
from datetime import date, datetime, timezone

_SRC = pathlib.Path(__file__).resolve().parent.parent / "lambda_function.py"
_tree = ast.parse(_SRC.read_text())
_FUNCS = {"live_company_deals", "find_duplicate_deals", "_format_deal", "_single_option_id", "_execute_tool_inner",
          "_extract_emails", "_is_internal_email", "_person_name_matches", "_split_person_name", "_name_tokens",
          "_first_names_consistent", "_first_name_relation", "_norm_role_label", "_seller_role_id",
          "_valuation_billions", "_deadline_date", "_is_direct_structure", "_parse_web_offer", "_offer_applies",
          "build_deal_name", "format_deal_amount", "_to_amount"}
_body = [n for n in _tree.body if isinstance(n, ast.FunctionDef) and n.name in _FUNCS]
_CONST = {"ACTIVE_DEAL_STAGES", "DEAL_TYPE_FIELD", "DEAL_SIDE_IDS", "SELLER_LEGAL_FIELD", "BUYER_LEGAL_FIELD",
          "AGENT_AGREEMENT_LABELS", "EST_VALUATION_FIELD", "SELLER_ROLE_FIELD", "SELLER_ROLE_MAP", "STRUCTURE_FIELD",
          "STRUCTURE_DIRECT_ID", "STRUCTURE_FUND_ID", "DEADLINE_FIELD", "LAST_CONFIRMED_FIELD", "PROOF_OF_SHARES_FIELD",
          "PROOF_OF_SHARES_MAP", "SELLER_ROLE_DIRECT_NOTICE", "_EMAIL_RE", "_INTERNAL_DOMAINS", "_NAME_SUFFIXES"}
_body = [n for n in _tree.body if isinstance(n, ast.Assign)
         and any(getattr(t, "id", None) in _CONST for t in n.targets)] + _body

COMPANY, WRITER, SIGNER, BUYER = 501, 11, 12, 13
SELL, BUY = 5011675, 5077819


def deal(did, contact, side=SELL, stage=2533998, seller=None, email=None, people=(), archived=False):
    return {"id": did, "name": f"ExampleCo {did}", "company_id": COMPANY, "deal_stage_id": stage, "is_archived": archived,
            "deal_stage": {"name": "Transfer Notice"}, "primary_contact_id": contact,
            "primary_contact": {"id": contact, "first_name": "Robin", "last_name": "Test", "email": email},
            "person_ids": [contact, *people],
            "custom_fields": {"custom_label_1958": [side], "custom_label_3803743": seller}}


class Base(unittest.TestCase):
    def setup_ns(self, deals, status=200, shape="entries", body="", pages=1):
        self.posts, self.gets = [], []

        def api(method, endpoint, payload=None):
            if method == "POST":
                self.posts.append(payload["deal"])
                return {"status": 200, "data": {"id": 99}}
            self.gets.append(endpoint)
            if endpoint.startswith("/deals.json"):
                page = int(endpoint.rsplit("page=", 1)[1])
                rows = deals if page == pages else []
                return {"status": status, "data": {shape: rows, "pagination": {"pages": pages}}}
            if endpoint.startswith("/people/"):
                return {"status": 200, "data": {"first_name": "Alex", "last_name": "Sample", "email": "signer@example.com"}}
            return {"status": 200, "data": {"name": "ExampleCo"}}
        ns = {"re": re, "unicodedata": unicodedata, "date": date, "datetime": datetime, "timezone": timezone,
              "logger": logging.getLogger("t"), "_DEAL_FIELDS": {k: {"values": {}} for k in (
                  "deal_type", "structure", "class", "nexus", "series", "layers")}}
        ns["_DEAL_FIELDS"]["deal_type"]["values"] = {"sell": SELL, "buy": BUY}
        exec(compile(ast.Module(body=_body, type_ignores=[]), str(_SRC), "exec"), ns)
        ns.update(call_pipeline_api=api, _nickname_map=lambda: {}, _CURRENT_EMAIL={"subject": "Agent Agreement", "body": body})
        self.ns = ns

    def create(self, contact=SIGNER, side="sell", **extra):
        return self.ns["_execute_tool_inner"]("create_deal", {
            "name": "ExampleCo: Sell", "company_id": COMPANY, "primary_contact_id": contact,
            "deal_stage_id": 2109142, "deal_type": side, **extra})


class Blocks(Base):
    def assertBlocked(self, out, match):
        self.assertEqual(out.get("error"), "DUPLICATE_DEAL", out)
        self.assertIn(match, out["matches"][0]["match"])
        self.assertEqual(out["existing_deal_id"], 1)
        self.assertEqual(self.posts, [])

    def test_the_incident_seller_legal_name(self):
        self.setup_ns([deal(1, WRITER, seller="Alex Sample", people=[BUYER])])
        self.assertBlocked(self.create(), "Seller Legal Name")

    def test_same_primary_contact(self):
        self.setup_ns([deal(1, SIGNER)])
        self.assertBlocked(self.create(), "same primary contact")

    def test_contact_already_linked(self):
        self.setup_ns([deal(1, WRITER, people=[SIGNER])])
        self.assertBlocked(self.create(), "already linked")

    def test_primary_contact_is_in_the_email(self):
        self.setup_ns([deal(1, WRITER, email="Writer@Example.com")], body="To: signer@example.com, writer@example.com")
        self.assertBlocked(self.create(), "in this email")

    def test_match_on_a_later_page(self):
        self.setup_ns([deal(1, SIGNER)], pages=2)
        self.assertBlocked(self.create(), "same primary contact")


class Allows(Base):
    def assertCreated(self, out):
        self.assertTrue(out.get("success"), out)
        self.assertEqual(len(self.posts), 1)

    def test_unrelated_holder_of_the_same_company(self):
        self.setup_ns([deal(1, WRITER, seller="Someone Else", email="writer@example.com")], body="signer@example.com")
        self.assertCreated(self.create())

    def test_other_side_or_closed_deals(self):
        self.setup_ns([deal(1, SIGNER, side=BUY), deal(2, SIGNER, stage=2348038), deal(3, SIGNER, stage=111802),
                       deal(4, SIGNER, archived=True)])
        self.assertCreated(self.create())

    def test_separate_position_with_a_reason_is_disclosed(self):
        self.setup_ns([deal(1, WRITER, seller="Alex Sample")])
        self.assertEqual(self.create(separate_from_deal_ids=[1])["error"], "DUPLICATE_DEAL")
        self.assertEqual(self.create(separate_from_deal_ids=[2], separate_reason="another block")["error"], "DUPLICATE_DEAL")
        out = self.create(separate_from_deal_ids=[1], separate_reason="another block")
        self.assertCreated(out)
        self.assertIn("another block", out["separate_deal_notice"])


class FailsClosed(Base):
    def test_api_error_or_unknown_shape_creates_nothing(self):
        for kw in ({"status": 500}, {"shape": "deals"}):
            self.setup_ns([deal(1, SIGNER)], **kw)
            self.assertEqual(self.create()["error"], "DUPLICATE_CHECK_FAILED")
            self.assertEqual(self.posts, [])


class Format(Base):
    def test_deal_shows_who_is_behind_it(self):
        self.setup_ns([])
        d = deal(1, WRITER, seller="Alex Sample")
        d["custom_fields"]["custom_label_3714334"] = 6354283
        out = self.ns["_format_deal"](d)
        self.assertEqual((out["seller_legal_name"], out["primary_contact"], out["agent_agreement"]),
                         ("Alex Sample", "Robin Test", "In Process - Sellside"))


if __name__ == "__main__":
    unittest.main()
