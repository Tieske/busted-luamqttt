--- Locally-managed, real MQTT broker, for tests that need one.
--
-- For any test that should run against a real broker rather than the fake
-- one — without hand-managing a broker container yourself in every test
-- suite that needs one. Starts/stops a plain `eclipse-mosquitto` container
-- via `docker` or `podman` (whichever is found on `PATH`), bound to an
-- ephemeral host port so parallel test runs don't collide. Returns a
-- connection `uri` only — no custom connector is involved, since talking to
-- a real local broker is exactly what luamqtt's own, unmodified connectors
-- (e.g. `mqtt.connector.copas`) already do.
--
-- It is minimal, not configurable: a fixed image, and a fixed bare config
-- (`listener 1883`, `allow_anonymous true`) with no way to pass TLS, auth,
-- or other mosquitto options. `spec/03-conformance_spec.lua` uses it to
-- check the fake broker's behaviour against a real one on a handful of
-- scenarios, but that's one use among others, not this module's only
-- purpose. See
-- [fake vs. real broker](../topics/02-fake-vs-real-broker.md.html) for the
-- macOS/Docker Desktop bind-mount gotcha this module works around.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local copas = require "copas"
local socket = require "socket"
local pl_utils = require "pl.utils"
local pl_dir = require "pl.dir"
local pl_path = require "pl.path"

local str_gsub = string.gsub


--- Initialize the module table
local RealBroker = {}
RealBroker.__index = RealBroker


local DEFAULT_IMAGE = "eclipse-mosquitto:2"


-- Find a container engine on PATH, preferring docker. Uses `pl.utils.execute`
-- rather than plain `os.execute`: on Lua 5.1, `os.execute` returns a raw
-- status code rather than a boolean, and any non-nil number is truthy, so
-- `if os.execute(...)` would treat a failed `command -v` as success.
-- @local
local function detect_engine()
  for _, engine in ipairs({ "docker", "podman" }) do
    if pl_utils.execute(("command -v %s > /dev/null 2>&1"):format(engine)) then
      return engine
    end
  end
  error("neither 'docker' nor 'podman' found on PATH; the real broker " ..
        "needs one of them")
end


-- A path under $HOME, not under the system temp directory, to write the
-- generated mosquitto config to. On macOS, Docker Desktop/podman machine run
-- the engine inside a VM that by default only has the user's home directory
-- (and a few others) shared in via virtiofs/9p -- NOT the host's `/tmp` --
-- so a bind-mount of an `os.tmpname()` path fails there with something like
-- "statfs ...: no such file or directory". $HOME works on every platform
-- this runs on, including plain Linux Docker with no VM involved at all.
-- @local
local function tmp_conf_path()
  local home = assert(pl_path.expanduser("~"))
  local dir = home.."/.cache/busted-luamqttt"
  assert(pl_dir.makepath(dir))
  -- os.tmpname() only to borrow a unique suffix; the file it creates (in the
  -- system temp dir) is unused and removed again immediately
  local tmp = os.tmpname()
  os.remove(tmp)
  return dir.."/mosquitto-"..tmp:match("[^/\\]+$")..".conf"
end



--- Create a new real-broker handle. Does not start anything yet.
-- @tparam[opt] table opts
-- @tparam[opt] string opts.engine `"docker"` or `"podman"`; auto-detected
-- (preferring docker) if not given
-- @tparam[opt="eclipse-mosquitto:2"] string opts.image broker image to run
-- @treturn RealBroker
function RealBroker.new(opts)
  opts = opts or {}
  return setmetatable({
    engine = opts.engine or detect_engine(),
    image = opts.image or DEFAULT_IMAGE,
  }, RealBroker)
end


-- Poll `host:port` with a copas-wrapped connect (yields instead of blocking
-- the whole scheduler) until it accepts connections, or `timeout` seconds
-- pass. `copas.pause` between attempts is just a retry backoff -- the
-- connect itself already yields to other coroutines while it waits.
-- @local
function RealBroker:_wait_ready(timeout)
  timeout = timeout or 5
  local deadline = copas.gettime() + timeout
  repeat
    local sock = copas.wrap(socket.tcp())
    sock:settimeout(0.2)
    local ok = sock:connect(self.host, self.port)
    sock:close()
    if ok then
      return
    end
    copas.pause(0.1)
  until copas.gettime() >= deadline
  error(("real broker did not become ready on %s:%d within %d seconds")
    :format(self.host, self.port, timeout))
end


--- Start the broker container.
-- @treturn table `{ uri = "host:port" }`, suitable as `mqtt.client`'s `uri`
-- option (together with luamqtt's normal, unmodified connector)
function RealBroker:start()
  assert(not self.container_id, "real_broker already started")

  local conf_path = tmp_conf_path()
  assert(pl_utils.writefile(conf_path, "listener 1883\nallow_anonymous true\n"))
  self.conf_path = conf_path

  local cmd = "%s run -d --rm -p 127.0.0.1::1883 -v %s:/mosquitto/config/mosquitto.conf %s"
  local ok, _, stdout, stderr = pl_utils.executeex(cmd:format(self.engine, conf_path, self.image))
  if not ok then
    os.remove(conf_path)
    self.conf_path = nil
    error("failed to start real broker container: "..stdout..stderr)
  end
  self.container_id = (str_gsub(stdout, "%s+$", ""))

  local port_ok, _, port_stdout, port_stderr =
    pl_utils.executeex(("%s port %s 1883/tcp"):format(self.engine, self.container_id))
  if not port_ok then
    self:stop()
    error("failed to read real broker container port: "..port_stdout..port_stderr)
  end
  local host, port = port_stdout:match("([%d%.]+):(%d+)")
  if not (host and port) then
    self:stop()
    error("could not parse container port mapping: "..port_stdout)
  end
  self.host = host
  self.port = tonumber(port)

  self:_wait_ready()

  return { uri = self.host..":"..self.port }
end


--- Stop the broker container and remove the generated config file. Safe to
-- call on an already-stopped (or never-started) real_broker.
function RealBroker:stop()
  if self.container_id then
    pl_utils.executeex(("%s stop %s"):format(self.engine, self.container_id))
    self.container_id = nil
  end
  if self.conf_path then
    os.remove(self.conf_path)
    self.conf_path = nil
  end
end


return RealBroker
