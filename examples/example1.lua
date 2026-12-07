-- Two fake MQTT clients talking to the same in-process fake broker, with no
-- network involved at all. Run with: lua examples/example1.lua
local copas = require "copas"
local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local fake_broker = require "busted-luamqttt.fake_broker"

copas.addthread(function()
  local broker = fake_broker.new()

  local subscriber = mqtt.client{ id = "subscriber", uri = "fake-broker", clean = true,
    connector = broker:connector() }
  local publisher = mqtt.client{ id = "publisher", uri = "fake-broker", clean = true,
    connector = broker:connector() }

  subscriber:on("message", function(packet)
    print(("received on %q: %s"):format(packet.topic, packet.payload))
    os.exit(0)
  end)

  subscriber:on("connect", function()
    subscriber:subscribe{ topic = "devices/+/state" }
  end)

  mqtt_loop.add(subscriber)
  mqtt_loop.add(publisher)

  copas.pause(0.2) -- let the subscribe round-trip finish
  publisher:publish{ topic = "devices/kitchen/state", payload = "on" }
end)

copas.loop()
