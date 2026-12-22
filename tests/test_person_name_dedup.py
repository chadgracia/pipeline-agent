"""search_people name matching: one person under a nickname must not become a second lead
(Dec 22 2026: an IQF signed with a full first name duplicated a lead stored under its nickname)."""
import ast
import pathlib
import re
import unicodedata
import unittest

_ROOT = pathlib.Path(__file__).resolve().parent.parent
_SRC = _ROOT / "lambda_function.py"
_FUNCS = {"_load_nicknames", "_name_tokens", "_split_person_name", "_first_name_relation",
          "_first_names_consistent", "_person_name_matches"}
_CONSTS = {"_NAME_SUFFIXES"}
_tree = ast.parse(_SRC.read_text())
_nodes = [n for n in _tree.body
          if (isinstance(n, ast.FunctionDef) and n.name in _FUNCS)
          or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) in _CONSTS for t in n.targets))]


class PersonNameMatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ns = {"re": re, "unicodedata": unicodedata}
        exec(compile(ast.Module(body=_nodes, type_ignores=[]), str(_SRC), "exec"), cls.ns)
        cls.nick = cls.ns["_load_nicknames"](str(_ROOT / "names.csv"))

    def m(self, q, first, last):
        return self.ns["_person_name_matches"](q, first, last, self.nick)

    def test_nickname_matches(self):
        self.assertTrue(self.m("robert testerman", "Rob", "Testerman"))
        self.assertTrue(self.m("Rob Testerman", "Robert", "Testerman"))
        self.assertTrue(self.m("william exampleton", "Bill", "Exampleton"))

    def test_prefix_matches(self):
        self.assertTrue(self.m("zachary sampleford", "Zach", "Sampleford"))

    def test_substring_still_works(self):
        self.assertTrue(self.m("testerman", "Rob", "Testerman"))
        self.assertTrue(self.m("rob test", "Rob", "Testerman"))

    def test_different_people_dont_match(self):
        self.assertFalse(self.m("robert testerman", "Maria", "Testerman"))
        self.assertFalse(self.m("robert smith", "Rob", "Testerman"))
        self.assertFalse(self.m("ro testerman", "Rob", "Smith"))


if __name__ == "__main__":
    unittest.main()
