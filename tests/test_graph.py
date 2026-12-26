import json
import re
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "skills" / "adf-pipeline-mapper" / "scripts"
FACTORY = ROOT / "examples" / "factory"
sys.path.insert(0, str(SCRIPTS))

import adf_graph  # noqa: E402
import adf_map  # noqa: E402

SVG = "{http://www.w3.org/2000/svg}"


class Collect(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids, self.details, self.gos, self.ends, self.views, self.scripts = set(), set(), set(), set(), set(), []
        self._in_script = False

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if "id" in a:
            self.ids.add(a["id"])
        if "data-detail" in a:
            self.details.add(a["data-detail"])
        if "data-go" in a:
            self.gos.add(a["data-go"])
        if "data-view" in a:
            self.views.add(a["data-view"])
        if "data-ends" in a:
            self.ends.update(a["data-ends"].split())
        self._in_script = tag == "script"

    def handle_data(self, data):
        if self._in_script:
            self.scripts.append(data)


def overlap(a, b):
    return a[0] < b[0] + b[2] and b[0] < a[0] + a[2] and a[1] < b[1] + b[3] and b[1] < a[1] + a[3]


class LayoutTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = adf_map.build_map([FACTORY])

    def test_layered_orders_left_to_right(self):
        pos, w, h = adf_graph.layered(["a", "b", "c"], {k: (100, 40) for k in "abc"}, [("a", "b"), ("b", "c")])
        self.assertLess(pos["a"][0], pos["b"][0])
        self.assertLess(pos["b"][0], pos["c"][0])
        self.assertEqual(w, 300 + 2 * adf_graph.GAP_X)

    def test_layered_survives_cycles(self):
        pos, _, _ = adf_graph.layered(["a", "b"], {"a": (10, 10), "b": (10, 10)}, [("a", "b"), ("b", "a")])
        self.assertEqual(len(pos), 2)

    def test_no_overlaps_and_containers_hold_their_children(self):
        for name, pipe in self.m["pipelines"].items():
            def check(g, ox, oy):
                boxes = [(it["x"] + ox, it["y"] + oy, it["w"], it["h"]) for it in g["items"]]
                for i in range(len(boxes)):
                    for j in range(i + 1, len(boxes)):
                        self.assertFalse(overlap(boxes[i], boxes[j]), f"{name}: {g['items'][i]['path']} overlaps {g['items'][j]['path']}")
                for it, (x, y, w, h) in zip(g["items"], boxes):
                    for b in it.get("branches") or []:
                        inner = b["group"]
                        self.assertLessEqual(inner["w"] + 2 * adf_graph.PAD, w + 0.01, f"{name}: {it['path']} too narrow")
                        self.assertLessEqual(b["y"] + adf_graph.BRANCH_LABEL + inner["h"], h, f"{name}: {it['path']} too short")
                        if not inner.get("empty"):
                            check(inner, x + adf_graph.PAD, y + b["y"] + adf_graph.BRANCH_LABEL)
            check(adf_graph.layout_pipeline(pipe), 0, 0)

    def test_every_svg_is_well_formed_and_titled(self):
        for view in ["factory", "lineage", *self.m["pipelines"]]:
            root = ET.fromstring(adf_graph.render_svg(self.m, view))
            self.assertEqual(root.tag, SVG + "svg")
            self.assertIsNotNone(root.find(SVG + "title"))

    def test_static_svgs_have_no_interactive_hooks(self):
        svg = adf_graph.render_svg(self.m, "factory")
        self.assertNotIn("data-detail", svg)
        self.assertNotIn("tabindex", svg)


class HtmlTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = adf_map.build_map([FACTORY])
        cls.page = adf_graph.render_html(cls.m, title="t", links=[("Docs", "https://example.com/"), ("Bad", "javascript:alert(1)")])
        cls.c = Collect()
        cls.c.feed(cls.page)

    def test_every_click_target_has_a_panel_section(self):
        self.assertTrue(self.c.details)
        self.assertEqual(self.c.details - self.c.ids, set())
        self.assertEqual(self.c.gos - self.c.ids, set())
        self.assertEqual({"view-" + v for v in self.c.views} - self.c.ids, set())

    def test_every_edge_end_is_a_node(self):
        self.assertEqual(self.c.ends - self.c.ids, set())

    def test_one_view_per_pipeline(self):
        views = {i for i in self.c.ids if i.startswith("view-")}
        self.assertEqual(len(views), 2 + len(self.m["pipelines"]))

    def test_unsafe_header_links_are_dropped(self):
        self.assertIn('href="https://example.com/"', self.page)
        self.assertNotIn("javascript:", self.page)

    def test_self_contained(self):
        self.assertNotRegex(self.page, r"<script[^>]+src=")
        self.assertNotRegex(self.page, r"<link[^>]+href=")
        self.assertEqual(self.page.count("<script"), 1)

    def test_no_secret_values(self):
        self.assertNotIn("example-not-a-real", self.page)


class HostileInputTest(unittest.TestCase):
    def test_names_and_values_are_escaped(self):
        evil = '<img src=x onerror=alert(1)>"'
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "pipeline" / "x.json"
            p.parent.mkdir()
            p.write_text(json.dumps({"name": evil, "properties": {
                "description": "<script>alert(2)</script>",
                "activities": [{"name": evil, "type": "Wait", "dependsOn": [], "typeProperties": {"waitTimeInSeconds": evil}}],
                "parameters": {evil: {"type": "string"}}}}))
            m = adf_map.build_map([Path(d)])
        page = adf_graph.render_html(m, title=evil)
        self.assertNotIn("<img src=x", page)
        self.assertNotIn("<script>alert", page)
        for view in ["factory", "lineage", *m["pipelines"]]:
            ET.fromstring(adf_graph.render_svg(m, view))
        md = adf_map.render_markdown(m)
        self.assertNotIn("<img", md)

    def test_empty_input(self):
        with tempfile.TemporaryDirectory() as d:
            m = adf_map.build_map([Path(d)])
        self.assertEqual(m["summary"]["pipelines"], 0)
        ET.fromstring(adf_graph.render_svg(m, "factory"))
        ET.fromstring(adf_graph.render_svg(m, "lineage"))
        self.assertIn("<html", adf_graph.render_html(m))


if __name__ == "__main__":
    unittest.main()
