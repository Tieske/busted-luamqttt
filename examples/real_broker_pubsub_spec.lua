-- example test file, against a real local broker
-- Run with: busted examples/real_broker_pubsub_spec.lua
--
-- Needs `docker` or `podman` on PATH; skips (via `pending`) instead of
-- failing when neither is found, or the broker container fails to start.

local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"
local RealBroker = require "busted-luamqttt.real_broker"


describe("a device publishing its state, against a real broker", function()

  -- Code at this level (inside `describe`, outside `before_each`/`it`) runs once
  -- when the file is loaded, not per test. Resources therefore belong in
  -- `before_each`, so every test starts from a clean broker.
  local broker, info, start_err


  before_each(function()
    start_err = nil
    -- `RealBroker.new()` itself errors out if neither docker nor podman is
    -- on PATH, so it needs the same pcall as `start()`.
    local ok, broker_or_err = pcall(RealBroker.new)
    if not ok then
      start_err = broker_or_err
      return
    end
    broker = broker_or_err

    local started, info_or_err = pcall(broker.start, broker)
    if not started then
      start_err = info_or_err
      broker = nil
      return
    end
    info = info_or_err
  end)


  after_each(function()
    if broker then
      broker:stop()
    end
  end)



  it("is delivered to a subscriber on a matching topic", bc.timeout(10, function()
    if not broker then
      pending("real broker unavailable: " .. tostring(start_err))
      return
    end

    local device = mqtt.client{
      id = "kitchen-sensor",
      uri = info.uri,
      clean = true,
    }
    local dashboard = mqtt.client{
      id = "dashboard",
      uri = info.uri,
      clean = true,
    }
    -- Register cleanup right after acquiring each client, so it still runs
    -- if a later assertion in this test fails.
    finally(function()
      device:shutdown()
      dashboard:shutdown()
    end)

    local device_connected, dashboard_connected = false, false
    device:on("connect", function() device_connected = true end)
    dashboard:on("connect", function() dashboard_connected = true end)
    mqtt_loop.add(device)
    mqtt_loop.add(dashboard)

    -- Subscribing before the CONNACK has arrived fails silently, so wait for
    -- the connection before doing anything else with a client.
    bc.wait(function() return device_connected and dashboard_connected end)

    local subscribed, received = false, nil
    dashboard:on("subscribe", function() subscribed = true end)
    dashboard:on("message", function(packet) received = packet end)
    dashboard:subscribe{ topic = "devices/+/state" }
    bc.wait(function() return subscribed end)

    device:publish{ topic = "devices/kitchen/state", payload = "on" }

    bc.wait(function() return received ~= nil end)
    assert.equals("devices/kitchen/state", received.topic)
    assert.equals("on", received.payload)
  end))

end)
