--- busted-luamqttt — test tools for developing LuaMQTTT driven Lua applications.
--
-- Testing MQTT-driven code usually means standing up a real broker for
-- every test run, or hand-rolling a stub for luamqtt's wire protocol
-- yourself. This library removes both costs:
--
-- * `busted-luamqttt.fake_broker4`: an in-process fake MQTT v3.1.1 broker, so
--   multi-client pub/sub tests run instantly, with zero network.
--   `FakeBroker4:find_connection(client_id)` looks up a connected client's
--   connection object (e.g. to inspect its `subscriptions`), without
--   reaching into `broker.connections` directly.
-- * `busted-luamqttt.fake_broker5`: the same, for MQTT v5.0, including its
--   own `FakeBroker5:find_connection(client_id)`.
-- * `busted-luamqttt.real_broker`: a one-line local broker (docker/podman),
--   for the handful of tests that should still run against the real thing
--   (works with either protocol version, see `real_broker`'s own docs).
--   `RealBroker.start_if_available`/`RealBroker.unavailable_reason` let
--   specs skip gracefully when no container engine is available, instead
--   of hand-rolling that pcall/`pending(...)` dance themselves.
-- * `busted-luamqttt.Recorder`: wraps a connected client to record every
--   message it receives, so a spec can subscribe, wait for a specific
--   message, and assert on history/counts without hand-rolling collectors.
-- * `busted-luamqttt.connect`: creates an `mqtt.client`, connects it to a
--   fake or real broker, and waits for the `"connect"` event, so specs
--   don't hand-roll that dance for each broker tier they exercise.
-- * `busted-luamqttt.force_reconnect`: drops a client's connection and
--   clears its reconnect backoff, so a spec can test reconnect behaviour
--   without waiting out luamqtt's real-world reconnect delay.
--
-- See the [introduction](../topics/01-introduction.md.html) for more,
-- [fake vs. real broker](../topics/02-fake-vs-real-broker.md.html) for how
-- the fake brokers work and their limitations, and
-- [fake broker: v3.1.1 vs v5.0](../topics/03-fake-broker-v4-vs-v5.md.html)
-- for which one to use.
--
-- Depends on `busted-copas`: tests using either module must run under it
-- (configure `lua = "busted-copas"` in your `.busted` file), since both
-- modules yield into a real Copas loop.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local M = {}
M._VERSION = "0.6.0"
M._COPYRIGHT = "Copyright (c) 2026-2026 Thijs Schreijer"
M._DESCRIPTION = "test tools for developing LuaMQTTT driven Lua applications"

M.fake_broker4 = require "busted-luamqttt.fake_broker4"
M.fake_broker5 = require "busted-luamqttt.fake_broker5"
M.real_broker = require "busted-luamqttt.real_broker"
M.Recorder = require "busted-luamqttt.recorder"
M.connect = require "busted-luamqttt.connect"
M.force_reconnect = require "busted-luamqttt.force_reconnect"

return M
