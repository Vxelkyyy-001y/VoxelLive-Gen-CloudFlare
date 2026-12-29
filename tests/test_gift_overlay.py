import unittest
from types import SimpleNamespace

try:
    from app.src.main.python import gift_overlay
except ImportError:
    import gift_overlay


class GiftOverlayConfigTests(unittest.TestCase):
    def test_amount_and_sender_are_one_setting(self):
        cfg = gift_overlay.normalise_config({
            "rules": {"rose": {
                "gift_name": "Rose", "show_gift_information": True,
                "sender_field": "display_name", "custom_text": "PUNCH II!"
            }}
        })
        rule = cfg["rules"]["rose"]
        self.assertTrue(rule["show_gift_information"])
        self.assertEqual(rule["sender_field"], "display_name")
        self.assertEqual(rule["custom_text"], "PUNCH II!")
        self.assertNotIn("show_gift_amount", rule)
        self.assertNotIn("show_sender", rule)

    def test_normalise_rule_keeps_uploaded_image_animation_and_duration(self):
        image = "data:image/webp;base64," + ("A" * 120)
        rule = gift_overlay._normalise_rule({
            "gift_name": "Rose", "icon_data": image, "animation": "pulse",
            "duration_ms": 6000, "sender_field": "display_name",
        })
        self.assertEqual(rule["icon_data"], image)
        self.assertEqual(rule["animation"], "pulse")
        self.assertEqual(rule["duration_ms"], 6000)
        self.assertEqual(rule["sender_field"], "display_name")

    def test_normalise_rule_rejects_unsafe_image_and_clamps_options(self):
        rule = gift_overlay._normalise_rule({
            "icon_data": "data:text/html;base64,PHNjcmlwdD4=",
            "duration_ms": 999999, "animation": "javascript",
        })
        self.assertEqual(rule["icon_data"], "")
        self.assertEqual(rule["duration_ms"], 12000)
        self.assertEqual(rule["animation"], "glow_rotate_pulse")

    def test_save_and_remove_rule_are_persisted_per_account(self):
        import tempfile
        with tempfile.TemporaryDirectory() as folder:
            manager = gift_overlay.GiftOverlayManager()
            manager.bind(SimpleNamespace(ACTIVE_USER_ID="test-user"), folder)
            manager.save_rule({"gift_id": "7", "gift_name": "Rose", "enabled": True, "custom_text": "PUNCH II!"})
            self.assertIn("7", manager.get_rules())
            manager.remove_rule({"gift_id": "7", "gift_name": "Rose"})
            self.assertNotIn("7", manager.get_rules())

    def test_handle_gift_forwards_uploaded_icon_sender_animation_and_duration(self):
        import asyncio
        icon = "data:image/webp;base64," + ("A" * 120)
        config = gift_overlay.normalise_config({
            "enabled": True,
            "rules": {"7": {
                "gift_id": "7", "gift_name": "Rose", "enabled": True,
                "custom_text": "PUNCH II!", "icon_data": icon,
                "show_gift_information": True, "sender_field": "display_name",
                "animation": "pulse", "duration_ms": 6000,
            }},
        })
        event = SimpleNamespace(
            gift=SimpleNamespace(id=7, name="Rose", streakable=False),
            repeat_count=79,
            user=SimpleNamespace(unique_id="vxelkyyy", nickname="Vxelzz"),
        )
        manager = gift_overlay.GiftOverlayManager()
        manager.get_config = lambda include_secret=False: config
        delivered = []
        manager._push_event = delivered.append
        asyncio.run(manager.handle_gift(event))
        self.assertEqual(len(delivered), 1)
        payload = delivered[0]
        self.assertEqual(payload["icon_url"], icon)
        self.assertEqual(payload["sender"], "Vxelzz")
        self.assertEqual(payload["amount"], 79)
        self.assertEqual(payload["animation"], "pulse")
        self.assertEqual(payload["duration_ms"], 6000)

    def test_private_or_non_https_worker_url_is_rejected(self):
        with self.assertRaises(ValueError):
            gift_overlay.normalise_config({"worker_url": "http://localhost:8787"})

    def test_rule_matches_gift_id_before_name(self):
        rules = {
            "7": {"gift_id": "7", "gift_name": "Rose"},
            "name:rose": {"gift_name": "Rose", "custom_text": "by name"},
        }
        # Match the numeric TikTok Gift ID before falling back to the name.
        found = gift_overlay.GiftOverlayManager._rule_for({"rules": rules}, "7", "Rose")
        self.assertEqual(found["gift_id"], "7")

    def test_event_extraction_uses_repeat_count_and_sender_fields(self):
        event = SimpleNamespace(
            gift=SimpleNamespace(id=7, name="Rose", streakable=False),
            repeat_count=79,
            user=SimpleNamespace(unique_id="vxelkyyy", nickname="Vxelzz"),
        )
        manager = gift_overlay.GiftOverlayManager()
        gid, name, gift = manager._gift_identity(event)
        handle, display = manager._sender(event)
        self.assertEqual((gid, name), ("7", "Rose"))
        self.assertEqual(manager._amount(event), 79)
        self.assertEqual((handle, display), ("vxelkyyy", "Vxelzz"))


if __name__ == "__main__":
    unittest.main()
