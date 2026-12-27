--- Connect an `mqtt.client` to a fake or real broker, and wait for it.
--
-- Creating a client, hooking it into the loop, and waiting for the
-- `"connect"` event is the same handful of lines regardless of which
-- broker it's talking to -- this wraps that, so specs that exercise both
-- a fake broker and a real one don't hand-roll two near-identical
-- "connect and wait" helpers that differ only in how the client reaches
-- the broker.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"



--- Create an `mqtt.client`, connect it, and wait for the `"connect"` event.
-- @tparam table|string broker_or_uri either a fake broker object
-- (`FakeBroker4`/`FakeBroker5`, connected to through its `:connector()`), or
-- a real broker's `uri` string (e.g. `RealBroker:start()`'s `.uri`)
-- @tparam string id the client id
-- @tparam[opt] table opts extra `mqtt.client` options (e.g. `version`,
-- `clean`) -- `id`, `uri`, and `connector` are set by this function, do not
-- pass them
-- @tparam[opt] number timeout seconds to wait for the connect event, see
-- `bc.wait`
-- @treturn table the connected `mqtt.client` instance
-- @usage
--   local client = connect(broker, "observer")              -- fake broker
--   local client = connect(info.uri, "observer")             -- real broker
--   local client = connect(broker, "observer", { version = 5 })
return function(broker_or_uri, id, opts, timeout)
  if opts and (opts.id ~= nil or opts.uri ~= nil or opts.connector ~= nil) then
    error("opts.id, opts.uri, and opts.connector are set by connect(), do not pass them", 2)
  end

  local client_opts = {}
  for k, v in pairs(opts or {}) do
    client_opts[k] = v
  end
  client_opts.id = id
  if client_opts.clean == nil then
    client_opts.clean = true
  end

  if type(broker_or_uri) == "string" then
    client_opts.uri = broker_or_uri
  elseif type(broker_or_uri) == "table" and type(broker_or_uri.connector) == "function" then
    client_opts.uri = "fake-broker" -- ignored; the fake broker doesn't use it
    client_opts.connector = broker_or_uri:connector()
  else
    error("expected broker_or_uri to be a uri string or a fake broker object, got "
      .. type(broker_or_uri), 2)
  end

  local client = mqtt.client(client_opts)

  local connected = false
  client:on("connect", function() connected = true end)
  mqtt_loop.add(client)
  bc.wait(function() return connected end, timeout)

  return client
end
