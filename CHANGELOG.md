# Changelog

## Unreleased

- Direct sessions: `use_direct_session=True` mints a voice-scoped realtime session
  (`POST /realtime/sessions`) and connects straight to the synthesis GPU in the account's region,
  for lower first-audio latency. The single-use token travels as the second subprotocol, a cold
  GPU region's `503` is retried on the same session until `connect_by`, a voice change reconnects
  with a session for the new voice, and every reconnect mints a fresh session. A refused mint
  reports its HTTP status and error code. Off by default; `api_base` sets the REST base URL.

## 0.1.1

- README banner and badges, shown on the PyPI page too.
- Development and test instructions moved from the README to `CONTRIBUTING.md`.

## 0.1.0

- `FinesseTTSService`: Finesse realtime text-to-speech over the `finesse.v1` WebSocket.
  One context per LLM turn, server-side cancel on interruption, 8 kHz telephony audio straight
  from Finesse and resampling for other pipelines below 24 kHz, reconnect after idle timeouts,
  `X-Finesse-Client` attribution.
- Audio that arrives more than 3 s into a turn (a slow first audio, a long first sentence) is
  played instead of dropped: `stop_frame_timeout_s` defaults to 10 s.
- A turn the server cancels, or one cut off by a dropped connection, ends with an error instead of
  going silent.
- Egyptian Arabic (`ar-EG`) maps to `arz` and Gulf Arabic (`ar-AE`, `ar-KW`, `ar-QA`, `ar-BH`,
  `ar-OM`) to `afb`; Finesse codes such as `ars` and `yue` pass through.
- Text is sent as UTF-8 and split below the 1 MiB frame limit.
- Works with Pipecat 1.16, which removed the TTS base class's resampler: 16 kHz pipelines now
  use the service's own stream resampler (before, they failed on the first audio).
- Tested with Pipecat 1.12 and 1.16.
