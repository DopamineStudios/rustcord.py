from __future__ import annotations

import io
import asyncio
import pytest
import rustcord
from rustcord.oggparse import OggPage, OggStream, OggError
from rustcord.opus import Encoder, OpusError, OpusNotLoaded
from rustcord.player import PCMAudio, AudioSource, PCMVolumeTransformer
from rustcord.voice_client import VoiceProtocol, VoiceClient


def test_oggparse_error() -> None:
    stream = io.BytesIO(b"invalid")
    with pytest.raises(OggError):
        OggStream(stream)._next_page()


def test_opus_encoder_stub() -> None:
    assert hasattr(Encoder, "FRAME_SIZE")
    assert hasattr(Encoder, "SAMPLING_RATE")


def test_pcm_audio() -> None:
    data = b"\x00" * 3840
    stream = io.BytesIO(data)
    pcm = PCMAudio(stream)
    assert pcm.is_opus() is False
    assert pcm.read() == data
    assert pcm.read() == b""


def test_audio_source_interface() -> None:
    source = AudioSource()
    with pytest.raises(NotImplementedError):
        source.read()
    assert source.is_opus() is False
    source.cleanup()


def test_voice_protocol() -> None:
    client = object()
    channel = object()
    vp = VoiceProtocol(client, channel)  # type: ignore
    assert vp.client is client
    assert vp.channel is channel
    with pytest.raises(NotImplementedError):
        asyncio.run(vp.on_voice_state_update({}))  # type: ignore
