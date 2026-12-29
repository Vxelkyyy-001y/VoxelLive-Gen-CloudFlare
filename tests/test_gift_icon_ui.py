import unittest
import zipfile
from pathlib import Path


class GiftIconDashboardIntegrationTests(unittest.TestCase):
    def test_gift_icon_controls_are_inside_bundled_add_gift_modal(self):
        archive = Path(__file__).resolve().parents[1] / "app/src/main/assets/voxel_payload/app.imy"
        with zipfile.ZipFile(archive) as payload:
            html = payload.read("web/index.html").decode("utf-8")
            app_js = payload.read("web/app.js").decode("utf-8")
            css = payload.read("web/style.css").decode("utf-8")
        self.assertIn('id="gift-icon-settings-title"', html)
        self.assertIn('id="gift-icon-file"', html)
        self.assertIn('id="gift-custom-text"', html)
        self.assertIn('id="gift-show-information"', html)
        self.assertIn("/api/gift-overlay/rules", app_js)
        self.assertIn("compressGiftIconFile", app_js)
        self.assertIn("Minecraft Ten", html)
        self.assertIn("max-height:calc(100vh - 40px)", css)


if __name__ == "__main__":
    unittest.main()
