# Local Desktop preview (not installed in the active profile)

The existing Desktop button still uses WebRTC on the local machine. The
Hermes plugin backend bridges that connection to the authenticated OpenLiveKit
Realtime WebSocket; OpenLiveKit does not need a WebRTC-compatible public API.

Opt-in, proposed profile settings:
- TALK_LOCAL_DESKTOP_PREVIEW=1
- TALK_PROVIDER=local and TALK_VOICE_MODE=native
- TALK_LOCAL_URL and TALK_LOCAL_API_KEY are profile secrets/configuration
- Install the project's [live] audio dependencies in the plugin runtime.

This preview accepts local Desktop sessions only. It does not attach to a
task, change Hermes text providers, expose the upstream key to the renderer,
or enable tool execution. Offer negotiation uses an authenticated, single-use
ticket. Stop closes both media paths. Device microphone, interrupted playout,
and actual Desktop UI behavior must be verified before replacing the active
profile plugin.
