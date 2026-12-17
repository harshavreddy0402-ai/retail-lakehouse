"""Boundary cases for Return exposure."""
import unittest
import portal


class DecisionTests(unittest.TestCase):
    def test_empty_snapshot(self):
        self.assertEqual(list(portal.decision_rows([])), [])

    def test_boundary_and_render(self):
        rows = [dict(product_id="P", status=s, quantity=2, unit_price="1.10") for s in ("RETURNED", "CANCELLED","COMPLETED")]
        result = list(portal.decision_rows(rows))
        self.assertEqual(result[0]["return_rate"], "50.0%")
        self.assertEqual(str(result[0]["returned_value"]), "2.20")
        app = portal.project("Test", "", "#000", "fixture", {
            "orders": portal.page("Source", "", rows=rows)})
        portal.add_analysis(app)
        self.assertIn("Return exposure", portal.render(app, {"page":"analysis"}))


if __name__ == "__main__":
    unittest.main()
