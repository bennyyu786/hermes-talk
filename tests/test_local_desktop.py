"""Protocol-independent tests: no microphone, credentials, HTTP or RTC required."""
import os
import unittest
from unittest.mock import AsyncMock, patch

import talk_local_desktop as preview

OFFER = "v=0\r\n" + "s=Test offer\r\n" + "m=audio 12345 UDP/TLS/RTP/SAVPF 111\r\n" + "m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n"
CFG = ("wss://preview.example.test/v1/realtime", "synthetic-only-test-key", "local")


class DesktopPreviewTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        preview._tickets.clear()
        preview._peers.clear()
        preview._negotiating = 0

    def tearDown(self):
        preview._tickets.clear()
        preview._peers.clear()
        preview._negotiating = 0

    def test_feature_is_off_unless_explicitly_selected(self):
        with patch.dict(os.environ, {"TALK_PROVIDER": "local"}, clear=True):
            self.assertFalse(preview.enabled())
        with patch.dict(os.environ, {"TALK_PROVIDER": "openai", "TALK_LOCAL_DESKTOP_PREVIEW": "1"}, clear=True):
            self.assertFalse(preview.enabled())

    async def test_ticket_is_single_use_and_never_shares_upstream_credentials(self):
        with patch.object(preview, "settings", return_value=CFG), patch.object(
            preview, "_answer", new_callable=AsyncMock, return_value={"sdp": "test"}
        ) as connect:
            descriptor = preview.issue()
            self.assertEqual(descriptor["transport"], "local-realtime")
            self.assertNotIn(CFG[1], str(descriptor))
            self.assertNotIn(CFG[0], str(descriptor))
            key = descriptor["previewTicket"]
            self.assertEqual(await preview.answer(key, OFFER), {"sdp": "test"})
            with self.assertRaises(preview.PreviewError):
                await preview.answer(key, OFFER)
            connect.assert_awaited_once()

    async def test_ticket_cannot_cross_another_connection_scope(self):
        with patch.object(preview, "settings", return_value=CFG):
            key = preview.issue()["previewTicket"]
        with patch.object(preview, "settings", return_value=(CFG[0], "other-profile", CFG[2])):
            with self.assertRaises(preview.PreviewError):
                await preview.answer(key, OFFER)

    async def test_extra_tracks_do_not_start_the_upstream_socket(self):
        with patch.object(preview, "settings", return_value=CFG), patch.object(
            preview, "_answer", new_callable=AsyncMock
        ) as connect:
            key = preview.issue()["previewTicket"]
            with self.assertRaises(preview.PreviewError):
                await preview.answer(key, OFFER + "m=video 8 UDP/TLS/RTP/SAVPF 96\r\n")
            connect.assert_not_awaited()

    async def test_expired_ticket_never_opens_socket(self):
        with patch.object(preview, "settings", return_value=CFG), patch.object(
            preview, "_answer", new_callable=AsyncMock
        ) as connect:
            with patch.object(preview.time, "monotonic", return_value=0):
                ticket = preview.issue()["previewTicket"]
            with patch.object(preview.time, "monotonic", return_value=preview.TICKET_TTL+1):
                with self.assertRaises(preview.PreviewError):
                    await preview.answer(ticket, OFFER)
            connect.assert_not_awaited()
