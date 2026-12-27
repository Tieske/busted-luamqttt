local RealBroker = require "busted-luamqttt.real_broker"


describe("RealBroker", function()

  describe(".start_if_available()", function()

    local broker, info, start_err


    before_each(function()
      broker, info, start_err = RealBroker.start_if_available()
    end)


    after_each(function()
      if broker then
        broker:stop()
      end
    end)



    it("starts a broker and returns it with its connection info", function()
      local reason = RealBroker.unavailable_reason(broker, start_err)
      if reason then pending(reason) return end

      assert.is.table(info)
      assert.is.string(info.uri)
    end)

  end)



  describe(".start_if_available() with a bad engine", function()

    it("returns nil, nil, err if the broker fails to start", function()
      local broker, info, err = RealBroker.start_if_available{ engine = "not-a-real-engine" }

      assert.is_nil(broker)
      assert.is_nil(info)
      assert.is.string(err)
    end)

  end)



  describe(".unavailable_reason()", function()

    it("returns nil when broker is truthy", function()
      assert.is_nil(RealBroker.unavailable_reason({}, "irrelevant"))
    end)


    it("returns a pending-reason message when broker is falsy", function()
      local reason = RealBroker.unavailable_reason(nil, "simulated unavailable")

      assert.is.string(reason)
      assert.matches("simulated unavailable", reason, 1, true)
    end)

  end)

end)
