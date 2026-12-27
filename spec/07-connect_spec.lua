local FakeBroker4 = require "busted-luamqttt.fake_broker4"
local RealBroker = require "busted-luamqttt.real_broker"
local connect = require "busted-luamqttt.connect"
local bc = require "busted-copas"


describe("connect()", function()

  describe("against a fake broker object", function()

    local broker


    before_each(function()
      broker = FakeBroker4.new()
    end)


    after_each(function()
      broker:stop()
    end)



    it("connects via the broker's :connector() and returns a connected client", function()
      local client = connect(broker, "observer")

      assert.is_table(client)
      assert.is_not_nil(client.connection)
    end)


    it("defaults clean to true", function()
      local client = connect(broker, "observer")

      assert.is_true(client.opts.clean)
    end)


    it("passes extra opts through to mqtt.client, including overriding clean", function()
      local client = connect(broker, "observer", { clean = false })

      assert.is_false(client.opts.clean)
    end)


    it("rejects opts.id", function()
      assert.has_error(function()
        connect(broker, "observer", { id = "other" })
      end)
    end)


    it("rejects opts.uri", function()
      assert.has_error(function()
        connect(broker, "observer", { uri = "something" })
      end)
    end)


    it("rejects opts.connector", function()
      assert.has_error(function()
        connect(broker, "observer", { connector = {} })
      end)
    end)


    it("rejects a broker_or_uri that is neither a uri string nor a connector table", function()
      assert.has_error(function()
        connect(42, "observer")
      end)
    end)

  end)



  describe("against a real broker's uri string", function()

    local broker, start_err, uri


    before_each(function()
      local new_ok, result = pcall(RealBroker.new)
      if not new_ok then
        start_err = result
        return
      end
      local ok, info = pcall(result.start, result)
      if not ok then
        start_err = info
        return
      end
      broker = result
      uri = info.uri
    end)


    after_each(function()
      if broker then
        broker:stop()
      end
    end)


    local function skip_if_unavailable()
      if not broker then
        pending("real broker unavailable: " .. tostring(start_err))
        return true
      end
      return false
    end



    it("connects via a plain uri string", bc.timeout(10, function()
      if skip_if_unavailable() then return end

      local client = connect(uri, "observer")

      assert.is_table(client)
      assert.is_not_nil(client.connection)
    end))

  end)

end)
