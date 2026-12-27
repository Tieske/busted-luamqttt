local copas = require "copas"
local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"
local FakeBroker5 = require "busted-luamqttt.fake_broker5"


describe("fake_broker5", function()

  local broker


  -- Creates a client and waits for it to finish connecting before returning
  -- it, so tests never race the (asynchronous) CONNECT/CONNACK handshake --
  -- e.g. calling `:subscribe()` before `client.connection` exists just fails
  -- silently with "network connection is not opened".
  local function new_client(id, opts)
    opts = opts or {}
    opts.id = id
    opts.uri = opts.uri or "fake-broker"
    opts.version = 5
    opts.clean = (opts.clean == nil) and true or opts.clean
    opts.connector = broker:connector()
    local client = mqtt.client(opts)

    local connected = false
    client:on("connect", function() connected = true end)
    mqtt_loop.add(client)
    bc.wait(function() return connected end)

    return client
  end


  before_each(function()
    broker = FakeBroker5.new()
  end)


  after_each(function()
    broker:stop()
  end)



  describe("CONNECT/CONNACK", function()

    it("accepts a connecting client with reason code 0x00 (Success)", bc.timeout(2, function()
      local client = new_client("client-a")

      assert.is_not_nil(client.connection)
      assert.equals(0x00, client.connection.connack.rc)
    end))

  end)



  describe("SUBSCRIBE/PUBLISH routing", function()

    it("delivers a publish to a matching plain-topic subscriber", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received

      subscriber:on("subscribe", function(packet) subscribed = packet end)
      subscriber:on("message", function(packet) received = packet end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed ~= nil end)
      assert.equals(0x00, subscribed.rc[1]) -- DOC Table 3-8: 0x00 == "Granted QoS 0"
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      bc.wait(function() return received ~= nil end)
      assert.equals("devices/kitchen/state", received.topic)
      assert.equals("on", received.payload)
    end))


    it("does not deliver a publish on a non-matching topic", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received = false, false

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function() received = true end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/bedroom/state", payload = "on" }

      -- give the (non-)delivery a moment to (not) happen
      copas.pause(0.2)
      assert.is_false(received)
    end))


    it("matches a single-level '+' wildcard", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function(packet) received = packet end)
      subscriber:subscribe{ topic = "devices/+/state" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      bc.wait(function() return received ~= nil end)
      assert.equals("devices/kitchen/state", received.topic)
    end))


    it("matches a multi-level '#' wildcard", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function(packet) received = packet end)
      subscriber:subscribe{ topic = "devices/#" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/kitchen/sensors/temperature", payload = "21.5" }

      bc.wait(function() return received ~= nil end)
      assert.equals("devices/kitchen/sensors/temperature", received.topic)
    end))


    it("does not match a leading wildcard against a '$'-prefixed topic", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received = false, false

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function() received = true end)
      subscriber:subscribe{ topic = "#" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "$SYS/broker/uptime", payload = "123" }

      -- give the (non-)delivery a moment to (not) happen
      copas.pause(0.2)
      assert.is_false(received)
    end))


    it("delivers to the publisher itself when subscribed to a matching topic", bc.timeout(2,
    function()
      local client = new_client("client-a")
      local subscribed, received

      client:on("subscribe", function() subscribed = true end)
      client:on("message", function(packet) received = packet end)
      client:subscribe{ topic = "echo" }

      bc.wait(function() return subscribed end)
      client:publish{ topic = "echo", payload = "hello" }

      bc.wait(function() return received ~= nil end)
      assert.equals("hello", received.payload)
    end))


    it("stops delivery after unsubscribe, with one reason code per filter", bc.timeout(2,
    function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, unsubscribed, received = false, nil, false

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("unsubscribe", function(packet) unsubscribed = packet end)
      subscriber:on("message", function() received = true end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      subscriber:unsubscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return unsubscribed ~= nil end)
      assert.equals(1, #unsubscribed.rc)
      assert.equals(0x00, unsubscribed.rc[1]) -- DOC Table 3-9: 0x00 == "Success"
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      -- give the (non-)delivery a moment to (not) happen
      copas.pause(0.2)
      assert.is_false(received)
    end))

  end)



  describe("properties pass-through", function()

    it("forwards a PUBLISH's properties and user_properties to subscribers unexamined",
    bc.timeout(2, function()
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
      assert.equals("text/plain", received.properties.content_type)
      assert.equals("kitchen", received.user_properties.room)
    end))

  end)



  describe("disconnect()", function()

    it("closes a specific client's connection", bc.timeout(2, function()
      local client = new_client("client-a")
      local closed = false

      client:on("close", function() closed = true end)

      assert.is_true(broker:disconnect("client-a"))

      bc.wait(function() return closed end)
    end))


    it("returns false for an unknown client id", bc.timeout(2, function()
      assert.is_false(broker:disconnect("no-such-client"))
    end))

  end)



  describe("find_connection()", function()

    it("returns the connection a client id is currently connected with", bc.timeout(2, function()
      local client = new_client("client-a")
      local subscribed = false
      client:on("subscribe", function() subscribed = true end)
      client:subscribe{ topic = "devices/kitchen/state" }
      bc.wait(function() return subscribed end)

      local conn = broker:find_connection("client-a")
      assert.is.table(conn)
      assert.equals("client-a", conn.client_id)
      assert.same({ "devices/kitchen/state" }, conn.subscriptions)
    end))


    it("returns nil for an unknown client id", function()
      assert.is_nil(broker:find_connection("no-such-client"))
    end)

  end)

end)
