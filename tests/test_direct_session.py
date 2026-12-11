"""FinesseTTSService with use_direct_session: a fake session mint plus a fake GPU socket."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from aiohttp import web
from pipecat.frames.frames import (
    ErrorFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMTextFrame,
    TTSAudioRawFrame,
    TTSUpdateSettingsFrame,
)
from pipecat.pipeline.worker import PipelineParams
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.transcriptions.language import Language
from test_tts import CHUNK, VOICE, FakeFinesse, one_turn
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.http11 import Response

from pipecat_finesse import FinesseTTSService

OTHER_VOICE = "6a996c5457317abcfd297004"


class FakeDirect:
    """The session mint (POST /realtime/sessions) and a GPU that accepts only minted tokens."""

    def __init__(self, cold_starts: int = 0, mint_status: int = 201, end_after_turn: bool = False):
        self.gpu = FakeFinesse()
        self.cold_starts = cold_starts  # handshakes refused with 503 while a container starts
        self.mint_status = mint_status
        self.end_after_turn = end_after_turn  # close the socket once a turn is done
        self.mints: list[dict] = []
        self.mint_headers: list = []
        self.tokens: dict[str, str] = {}  # unused token -> the voice it was minted for
        self.handshakes = 0
        self.wrong_voice = 0  # task_starts for a voice their session was not minted for
        self.gpu_url = ""

    async def mint(self, request: web.Request) -> web.Response:
        body = await request.json()
        self.mints.append(body)
        self.mint_headers.append(request.headers)
        if self.mint_status != 201:
            return web.json_response(
                {"error": True, "code": "insufficient_credits"}, status=self.mint_status
            )
        token = f"ft1.token{len(self.mints)}"
        self.tokens[token] = body["voice_ids"][0]
        connect_by = datetime.now(UTC) + timedelta(seconds=60)
        return web.json_response(
            {
                "status": 201,
                "error": False,
                "data": {
                    "session_id": f"s{len(self.mints)}",
                    "url": self.gpu_url,
                    "protocol": "finesse.v1",
                    "token": token,
                    "connect_by": connect_by.isoformat().replace("+00:00", "Z"),
                    "budget_chars": body["budget_chars"],
                    "region": "ap-south",
                    "voices": body["voice_ids"],
                },
            },
            status=201,
        )

    def process_request(self, connection, request):
        self.handshakes += 1
        if self.cold_starts:
            self.cold_starts -= 1
            return Response(503, "Service Unavailable", Headers(), b'{"code":"cold_start"}')
        offered = request.headers.get("Sec-WebSocket-Protocol", "")
        token = offered.split(",")[-1].strip()
        # Tokens are single use, and the API key never reaches the GPU.
        if token not in self.tokens or "X-API-Key" in request.headers:
            return Response(401, "Unauthorized", Headers(), b"")
        connection.session_voice = self.tokens.pop(token)
        return None

    async def gpu_handler(self, ws):
        first = len(self.gpu.messages)
        if self.end_after_turn:
            await self._end_after_turn(ws)
        else:
            await self.gpu.handler(ws)
        # A session can only speak the voice it was minted for.
        starts = [m for m in self.gpu.messages[first:] if m["type"] == "task_start"]
        self.wrong_voice += sum(m["voice_id"] != ws.session_voice for m in starts)

    async def _end_after_turn(self, ws):
        # Answer one turn, then end the session like a spent budget or a TTL would.
        async for raw in ws:
            msg = json.loads(raw)
            self.gpu.messages.append(msg)
            if msg.get("text"):
                chunk = {"type": "audio_chunk", "context_id": msg["context_id"]}
                await ws.send(json.dumps(chunk))
                await ws.send(CHUNK)
            if msg["type"] == "task_continue" and msg.get("finalize"):
                ctx = msg["context_id"]
                await ws.send(json.dumps({"type": "task_done", "context_id": ctx}))
                await ws.send(json.dumps({"type": "session_ended", "reason": "budget"}))
                await ws.close()
                return


async def run_direct(fake: FakeDirect, frames, upstream: bool = False):
    app = web.Application()
    app.router.add_post("/realtime/sessions", fake.mint)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    api_port = site._server.sockets[0].getsockname()[1]
    try:
        async with serve(
            fake.gpu_handler,
            "127.0.0.1",
            0,
            subprotocols=["finesse.v1"],
            process_request=fake.process_request,
        ) as gpu:
            fake.gpu_url = f"ws://127.0.0.1:{gpu.sockets[0].getsockname()[1]}"
            tts = FinesseTTSService(
                api_key="flv_test",
                url="ws://127.0.0.1:1",  # the relayed stream must not be used
                api_base=f"http://127.0.0.1:{api_port}/",
                use_direct_session=True,
                settings=FinesseTTSService.Settings(voice=VOICE, language=Language.HI),
            )
            down, up = await run_test(
                tts,
                frames_to_send=frames,
                pipeline_params=PipelineParams(audio_out_sample_rate=24000),
            )
            return (down, up) if upstream else down
    finally:
        await runner.cleanup()


def audio_of(frames):
    return [f for f in frames if isinstance(f, TTSAudioRawFrame)]


@pytest.mark.asyncio
async def test_direct_session_mints_for_the_voice_and_speaks_over_the_gpu():
    fake = FakeDirect()
    down = await run_direct(fake, one_turn())

    assert len(fake.mints) == 1
    assert fake.mints[0]["voice_ids"] == [VOICE]
    assert fake.mints[0]["budget_chars"] == 200_000
    assert fake.mint_headers[0]["X-API-Key"] == "flv_test"
    assert fake.mint_headers[0]["X-Finesse-Client"].startswith("pipecat/")
    assert fake.gpu.subprotocol == "finesse.v1"
    assert fake.gpu.of_type("task_start")[0]["voice_id"] == VOICE
    assert fake.gpu.of_type("task_continue")[-1]["finalize"] is True
    assert audio_of(down)


@pytest.mark.asyncio
async def test_a_cold_gpu_region_is_waited_out_on_the_same_session():
    fake = FakeDirect(cold_starts=2)
    down = await run_direct(fake, one_turn())

    # Two 503s, then the handshake succeeds with the token minted first: no extra session.
    assert fake.handshakes == 3
    assert len(fake.mints) == 1
    assert audio_of(down)


@pytest.mark.asyncio
async def test_changing_the_voice_mints_a_session_for_the_new_voice():
    fake = FakeDirect()
    second_turn = [
        LLMFullResponseStartFrame(),
        LLMTextFrame("Now in another voice. "),
        LLMTextFrame("Still speaking."),
        LLMFullResponseEndFrame(),
        SleepFrame(0.5),
    ]
    frames = [
        *one_turn(),
        TTSUpdateSettingsFrame(delta=FinesseTTSService.Settings(voice=OTHER_VOICE)),
        *second_turn,
    ]
    await run_direct(fake, frames)

    assert [m["voice_ids"] for m in fake.mints] == [[VOICE], [OTHER_VOICE]]
    assert [m["voice_id"] for m in fake.gpu.of_type("task_start")] == [VOICE, OTHER_VOICE]
    assert fake.wrong_voice == 0


@pytest.mark.asyncio
async def test_an_ended_session_is_replaced_by_a_fresh_one():
    fake = FakeDirect(end_after_turn=True)
    second_turn = [
        LLMFullResponseStartFrame(),
        LLMTextFrame("Another turn. "),
        LLMTextFrame("After the session ended."),
        LLMFullResponseEndFrame(),
        SleepFrame(0.5),
    ]
    _, up = await run_direct(fake, [*one_turn(), *second_turn], upstream=True)

    # Each session's token is single use, so the reconnect mints again.
    assert len(fake.mints) >= 2
    assert len(fake.gpu.of_type("task_start")) == 2
    assert not [f for f in up if isinstance(f, ErrorFrame)]


@pytest.mark.asyncio
async def test_a_refused_mint_is_reported_without_falling_back_to_the_relay():
    fake = FakeDirect(mint_status=402)
    _, up = await run_direct(fake, one_turn(), upstream=True)

    errors = [f.error for f in up if isinstance(f, ErrorFrame)]
    assert any("HTTP 402" in e and "insufficient_credits" in e for e in errors)
    assert fake.handshakes == 0
