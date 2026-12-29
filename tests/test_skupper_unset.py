import os, unittest
import app

class SkupperUnset(unittest.TestCase):
    def test_tile_is_hidden_when_not_configured(self):
        ids = [p["id"] for p in app.evaluate({"skupper": None, "kafka": None})["platform"]]
        self.assertNotIn("skupper", ids)
        self.assertIn("kafka", ids)
