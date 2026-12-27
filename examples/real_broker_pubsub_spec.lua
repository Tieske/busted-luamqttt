-- example test file, against a real local broker
-- Run with: busted examples/real_broker_pubsub_spec.lua
--
-- Needs `docker` or `podman` on PATH; skips (via `pending`) instead of
-- failing when neither is found, or the broker container fails to start.

local bc = require "busted-copas"
local RealBroker = require "busted-luamqttt.real_broker"
local connect = require "busted-luamqttt.connect"


describe("a device publishing its state, against a real broker", function()

  -- Code at this level (inside `describe`, outside `before_each`/`it`) runs once
  -- when the file is loaded, not per test. Resources therefore belong in
  -- `before_each`, so every test starts from a clean broker.
  local broker, info, start_err


  before_each(function()
    broker, info, start_err = RealBroker.start_if_available()
  end)


  after_each(function()
    if broker then
      broker:stop()
    end
  end)



  it("is delivered to a subscriber on a matching topic", bc.timeout(10, function()
    local reason = RealBroker.unavailable_reason(broker, start_err)
    if reason then pending(reason) return end

    local device = connect(info.uri, "kitchen-sensor")
    local dashboard = connect(info.uri, "dashboard")
    -- Register cleanup right after acquiring each client, so it still runs
    -- if a later assertion in this test fails.
    finally(function()
      device:shutdown()
      dashboard:shutdown()
    end)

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
