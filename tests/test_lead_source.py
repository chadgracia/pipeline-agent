"""Lead Source: names resolve live to Pipeline's native lead_source_id.

lambda_function.py reads S3 at import time, so the helpers are pulled out with `ast`.
Run: python3 -m unittest discover tests
"""
import ast
import logging
import pathlib
import unittest

_SRC = pathlib.Path(__file__).resolve().parent.parent / "lambda_function.py"
_FUNCS = {"get_lead_sources", "apply_lead_source"}
_tree = ast.parse(_SRC.read_text())
_body = [n for n in _tree.body if isinstance(n, ast.FunctionDef) and n.name in _FUNCS]
_ns = {"logger": logging.getLogger("test"), "_lead_sources_cache": None,
       "call_pipeline_api": lambda *a, **k: {"status": 500, "data": "offline"}}
exec(compile(ast.Module(body=_body, type_ignores=[]), str(_SRC), "exec"), _ns)
get_lead_sources = _ns["get_lead_sources"]
apply_lead_source = _ns["apply_lead_source"]

SOURCES = {"claude seo": (3630329, "Claude SEO"), "linkedin": (3349364, "LinkedIn")}


class LeadSourceTest(unittest.TestCase):
    def test_name_resolves_case_insensitive(self):
        f = {"first_name": "Gavriel", "lead_source": "claude seo"}
        self.assertEqual(apply_lead_source(f, SOURCES), ("Claude SEO", None))
        self.assertEqual(f, {"first_name": "Gavriel", "lead_source_id": 3630329})

    def test_unknown_name_not_written_and_lists_valid(self):
        f = {"lead_source": "Website"}
        name, flag = apply_lead_source(f, SOURCES)
        self.assertIsNone(name)
        self.assertNotIn("lead_source_id", f)
        self.assertIn("Claude SEO", flag)
        self.assertIn("LinkedIn", flag)

    def test_legacy_source_id_becomes_lead_source_id(self):
        f = {"source_id": "3581824"}
        self.assertEqual(apply_lead_source(f, SOURCES), ("id 3581824", None))
        self.assertEqual(f, {"lead_source_id": 3581824})

    def test_nothing_given(self):
        f = {"first_name": "A"}
        self.assertEqual(apply_lead_source(f, SOURCES), (None, None))
        self.assertEqual(f, {"first_name": "A"})

    def test_unreadable_list(self):
        f = {"lead_source": "Claude SEO"}
        name, flag = apply_lead_source(f, {})
        self.assertIsNone(name)
        self.assertIn("could not be read", flag)

    def test_fetch_paginates(self):
        pages = {1: {"entries": [{"id": 1, "name": "LinkedIn"}], "pagination": {"pages": 2}},
                 2: {"entries": [{"id": 2, "name": "Claude SEO"}], "pagination": {"pages": 2}}}
        calls = []

        def fetch(method, endpoint):
            calls.append(endpoint)
            page = int(endpoint.rsplit("page=", 1)[1])
            return {"status": 200, "data": pages[page]}
        out = get_lead_sources(fetch=fetch)
        self.assertEqual(out, {"linkedin": (1, "LinkedIn"), "claude seo": (2, "Claude SEO")})
        self.assertTrue(all(c.startswith("/admin/lead_sources.json") for c in calls))


if __name__ == "__main__":
    unittest.main()
