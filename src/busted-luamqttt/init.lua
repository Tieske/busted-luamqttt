--- busted-luamqttt — test tools for developing LuaMQTTT driven Lua applications.
--
-- A general-purpose Busted test-helper library for software built on
-- `luamqttt` (the published name of `luamqtt`) — independent of any
-- particular application. Provides:
--
-- * `busted-luamqttt.fake_broker`: an in-process, network-free fake MQTT
--   broker, for fast unit tests with zero network.
-- * `busted-luamqttt.real_broker`: a locally podman/docker-managed real
--   MQTT broker, for the conformance tier (checking the fake broker's
--   behaviour against a real one) and other local-broker integration tests.
--
-- Depends on `busted-copas`: tests using either module must run under it
-- (configure `lua = "busted-copas"` in your `.busted` file), since both
-- modules yield into a real Copas loop.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local M = {}
M._VERSION = "0.0.1"
M._COPYRIGHT = "Copyright (c) 2026-2026 Thijs Schreijer"
M._DESCRIPTION = "test tools for developing LuaMQTTT driven Lua applications"

M.fake_broker = require "busted-luamqttt.fake_broker"
M.real_broker = require "busted-luamqttt.real_broker"

return M
