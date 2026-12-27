--- Force an already-connected `mqtt.client` to reconnect immediately.
--
-- luamqtt's own `reconnect` backoff (30s by default, see `opts.reconnect`
-- in `mqtt.client`'s docs) is far too slow to wait out in a test. Dropping
-- the connection and resetting `last_connect_time` makes the client retry
-- on its very next `step()` instead -- a trick that otherwise has to be
-- re-discovered by reading luamqtt's `client.lua` (`step()`/
-- `implicit_connect`) every time it's needed.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.



--- Close `client`'s connection and clear its reconnect backoff, so the next
-- `step()` (driven by `mqtt.loop`) reconnects right away instead of waiting
-- out `opts.reconnect`'s delay.
-- Requires `client` to have been created with a truthy `opts.reconnect` --
-- without it, luamqtt won't attempt to reconnect at all once already
-- connected once, no matter what `last_connect_time` is set to.
-- @tparam table client an `mqtt.client` instance, created with
-- `opts.reconnect` set
-- @tparam[opt] string reason passed through to `client:close_connection`
-- @usage
--   local client = connect(broker, "observer", { reconnect = true })
--   ...
--   force_reconnect(client)
--   bc.wait(function() return client.connection ~= nil end)
return function(client, reason)
  if type(client) ~= "table" or type(client.close_connection) ~= "function" then
    error("expected client to be an mqtt.client, got " .. type(client), 2)
  end
  if not (client.opts and client.opts.reconnect) then
    error("client was created without opts.reconnect, so it will not reconnect on its own", 2)
  end

  client:close_connection(reason or "forced reconnect")
  client.last_connect_time = 0
end
