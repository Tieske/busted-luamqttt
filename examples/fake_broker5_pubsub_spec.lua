-- example test file, against the MQTT v5.0 fake broker
-- Run with: busted examples/fake_broker5_pubsub_spec.lua

local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"
local FakeBroker5 = require "busted-luamqttt.fake_broker5"


describe("a device publishing its state, with v5.0 properties", function()

  -- Code at this level (inside `describe`, outside `before_each`/`it`) runs once
  -- when the file is loaded, not per test. Resources therefore belong in
  -- `before_each`, so every test starts from a clean broker.
  local broker


  before_each(function()
    broker = FakeBroker5.new()
  end)


  after_each(function()
    broker:stop()
  end)



  it("is delivered to a subscriber, with its properties and user_properties intact",
  bc.timeout(2, function()
    local device = mqtt.client{
      id = "kitchen-sensor",
      uri = "fake-broker", -- not a real address, the fake broker ignores it
      version = 5,
      clean = true,
      connector = broker:connector(),
    }
    local dashboard = mqtt.client{
      id = "dashboard",
      uri = "fake-broker",
      version = 5,
      clean = true,
      connector = broker:connector(),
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

    device:publish{
      topic = "devices/kitchen/state",
      payload = "on",
      properties = { content_type = "text/plain" },
      user_properties = { room = "kitchen" },
    }

    bc.wait(function() return received ~= nil end)
    assert.equals("devices/kitchen/state", received.topic)
    assert.equals("on", received.payload)
    assert.equals("text/plain", received.properties.content_type)
    assert.equals("kitchen", received.user_properties.room)
  end))

end)
