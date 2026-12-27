"""
The MIT License (MIT)

Copyright (c) 2015-present Rapptz, Rustcord Contributors

Permission is hereby granted, free of charge, to any person obtaining a
copy of this software and associated documentation files (the "Software"),
to deal in the Software without restriction, including without limitation
the rights to use, copy, modify, merge, publish, distribute, sublicense,
and/or sell copies of the Software, and to permit persons to whom the
Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
DEALINGS IN THE SOFTWARE.
"""

from __future__ import annotations

import rustcord as discord
import pytest
import aiohttp


def test_components_v2_items():
    container = discord.ui.Container(accent_color=discord.Colour.blurple())
    assert container.accent_color == discord.Colour.blurple()

    section = discord.ui.Section(accessory=discord.ui.Button(label="Acc"))
    assert section is not None

    separator = discord.ui.Separator(spacing=discord.SeparatorSpacing.small, visible=True)
    assert separator.spacing == discord.SeparatorSpacing.small

    text_display = discord.ui.TextDisplay(content="Hello components v2")
    assert text_display.content == "Hello components v2"

    media_gallery = discord.ui.MediaGallery()
    assert media_gallery is not None

    thumbnail = discord.ui.Thumbnail(
        media=discord.MediaGalleryItem("https://example.com/image.png")
    )
    assert thumbnail is not None

    file = discord.ui.File("attachment://file.txt")
    assert file is not None

    file_upload = discord.ui.FileUpload(custom_id="upload_1")
    assert file_upload.custom_id == "upload_1"

    label = discord.ui.Label(text="Test Label", component=discord.ui.TextInput(label="Input"))
    assert label.text == "Test Label"

    checkbox = discord.ui.Checkbox(custom_id="check_1")
    assert checkbox.custom_id == "check_1"

    radio = discord.ui.RadioGroup(custom_id="radio_1")
    assert radio.custom_id == "radio_1"


@pytest.mark.asyncio
async def test_webhook_and_interactions():
    sample_url = "https://discord.com/api/webhooks/123456789012345678/abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
    session = aiohttp.ClientSession()
    try:
        wh = discord.Webhook.from_url(sample_url, session=session)
        assert wh.id == 123456789012345678
        assert wh.token == "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"

        sync_wh = discord.SyncWebhook.from_url(sample_url)
        assert sync_wh.id == 123456789012345678
        assert sync_wh.token == "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
    finally:
        await session.close()


def test_layout_view_serialization():
    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Click", custom_id="btn_1"))
    comps = view.to_components()
    assert isinstance(comps, list)
    assert len(comps) > 0


def test_interaction_dispatch():
    class MockState:
        def __init__(self):
            self.application_id = 123456789
            self._command_tree = None
            self.http = type(
                "DummyHttp",
                (),
                {"_HTTPClient__session": None, "session": None, "proxy": None, "proxy_auth": None},
            )()
            self._view_store = type(
                "Dummy",
                (),
                {
                    "dispatch_view": lambda *args, **kwargs: None,
                    "dispatch_modal": lambda *args, **kwargs: None,
                },
            )()

        def _get_client(self):
            return type("DummyClient", (), {"user": None})()

        def dispatch(self, *args, **kwargs):
            pass

    state = MockState()
    payload = {
        "id": "123456789012345678",
        "type": 3,
        "token": "abcdef",
        "version": 1,
        "application_id": "123456789",
        "data": {
            "custom_id": "btn_1",
            "component_type": 2,
        },
    }
    interaction = discord.Interaction(data=payload, state=state)
    assert interaction.id == 123456789012345678
    assert interaction.type == discord.InteractionType.component
