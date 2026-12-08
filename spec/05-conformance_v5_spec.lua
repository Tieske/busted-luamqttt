local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"
local FakeBroker5 = require "busted-luamqttt.fake_broker5"
local RealBroker = require "busted-luamqttt.real_broker"


-- Each provider starts a broker and returns the `mqtt.client` options
-- needed to reach it with an MQTT v5.0 client. Unlike 03-conformance_spec.lua
-- (plain topic/payload scenarios, where parametrizing the v4 scenarios over
-- v5 would have added nothing new to check), these scenarios specifically
-- exercise v5-only wire features -- reason codes and properties
-- round-tripping -- so they're a separate file, not an extension of 03's
-- provider list.
local providers = {

  {
    name = "fake broker v5",
    start = function()
      local broker = FakeBroker5.new()
      return broker, function(id)
        return {
          id = id, uri = "fake-broker", version = 5, clean = true,
          connector = broker:connector(),
        }
      end
    end,
    stop = function(broker) broker:stop() end,
  },

  {
    name = "real broker (docker/podman) v5",
    start = function()
      -- RealBroker.new() itself errors out if neither docker nor podman is
      -- on PATH, so it needs the same pcall as start() does.
      local new_ok, broker = pcall(RealBroker.new)
      if not new_ok then
        return nil, nil, broker -- `broker` is the error message in this branch
      end
      local ok, info = pcall(broker.start, broker)
      if not ok then
        return nil, nil, info -- `info` is the error message in this branch
      end
      return broker, function(id)
        return { id = id, uri = info.uri, version = 5, clean = true }
      end
    end,
    stop = function(broker) broker:stop() end,
  },

}


for _, provider in ipairs(providers) do

  describe("conformance v5: " .. provider.name, function()

    local broker, client_opts, start_err


    before_each(function()
      broker, client_opts, start_err = provider.start()
    end)


    after_each(function()
      if broker then
        provider.stop(broker)
      end
    end)



    -- Creates a client against whichever broker this provider started, and
    -- waits for it to finish connecting before returning it.
    local function new_client(id)
      local client = mqtt.client(client_opts(id))

      local connected = false
      client:on("connect", function() connected = true end)
      mqtt_loop.add(client)
      bc.wait(function() return connected end)

      return client
    end


    local function skip_if_unavailable()
      if not broker then
        pending("broker unavailable: " .. tostring(start_err))
        return true
      end
      return false
    end



    it("CONNACKs with reason code 0x00 (Success)", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local client = new_client("client-a")

      assert.is_not_nil(client.connection)
      assert.equals(0x00, client.connection.connack.rc)
    end))


    it("SUBACKs with one success reason code per requested filter", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local client = new_client("client-a")
      local subscribed

      client:on("subscribe", function(packet) subscribed = packet end)
      client:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed ~= nil end)
      assert.equals(1, #subscribed.rc)
      assert.equals(0x00, subscribed.rc[1])
    end))


    it("UNSUBACKs with one success reason code per filter", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local client = new_client("client-a")
      local subscribed, unsubscribed = false, nil

      client:on("subscribe", function() subscribed = true end)
      client:on("unsubscribe", function(packet) unsubscribed = packet end)
      client:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      client:unsubscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return unsubscribed ~= nil end)
      assert.equals(1, #unsubscribed.rc)
      assert.equals(0x00, unsubscribed.rc[1])
    end))


    it("round-trips a PUBLISH's properties and user_properties to a subscriber",
    bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function(packet) received = packet end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      publisher:publish{
        topic = "devices/kitchen/state",
        payload = "on",
        properties = { content_type = "text/plain" },
        user_properties = { room = "kitchen" },
      }

      bc.wait(function() return received ~= nil end)
      assert.equals("on", received.payload)
      assert.equals("text/plain", received.properties.content_type)
      assert.equals("kitchen", received.user_properties.room)
    end))


    it("PUBACKs a QoS 1 publish with reason code 0x00 (Success)", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local client = new_client("client-a")
      local subscribed, acked = false, nil

      -- Subscribe first: a real broker PUBACKs with 0x10 ("No matching
      -- subscribers", DOC Table 3-4), not 0x00, when nobody is subscribed --
      -- a real, correct distinction this fake broker doesn't implement (see
      -- doc_topics/03-fake-broker-v4-vs-v5.md's limitations), so this test
      -- sticks to the one case both brokers agree on.
      client:on("subscribe", function() subscribed = true end)
      client:subscribe{ topic = "devices/kitchen/state" }
      bc.wait(function() return subscribed end)

      client:on("acknowledge", function(packet) acked = packet end)
      client:publish{ topic = "devices/kitchen/state", payload = "on", qos = 1 }

      bc.wait(function() return acked ~= nil end)
      assert.equals(0x00, acked.rc)
    end))

  end)

end
