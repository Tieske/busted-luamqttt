--- Locally-managed, real MQTT broker, for the conformance tier.
--
-- For the handful of scenarios that should be checked against a real
-- broker rather than the fake one — without hand-managing a broker
-- container yourself in every test suite that needs one. Starts/stops a
-- plain `eclipse-mosquitto` container via `docker` or `podman` (whichever
-- is found on `PATH`), bound to an ephemeral host port so parallel test
-- runs don't collide. Returns a connection `uri` only — no custom
-- connector is involved, since talking to a real local broker is exactly
-- what luamqtt's own, unmodified connectors (e.g. `mqtt.connector.copas`)
-- already do.
--
-- This is for the conformance tier (checking the fake broker's behaviour
-- against a real one on a handful of scenarios), not a general
-- integration-testing facility. See
-- [fake vs. real broker](../topics/02-fake-vs-real-broker.md.html) for the
-- macOS/Docker Desktop bind-mount gotcha this module works around.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local copas = require "copas"
local socket = require "socket"

local str_gsub = string.gsub


--- Initialize the module table
local real_broker = {}
real_broker.__index = real_broker
real_broker._VERSION = "0.0.1"
real_broker._COPYRIGHT = "Copyright (c) 2026-2026 Thijs Schreijer"
real_broker._DESCRIPTION = "Local docker/podman MQTT broker for the conformance tests"


local DEFAULT_IMAGE = "eclipse-mosquitto:2"


-- Run a shell command, returning success, combined stdout+stderr, and exit code.
-- @local
local function run(cmd)
  local handle = assert(io.popen(cmd.." 2>&1"))
  local output = handle:read("*a") or ""
  local ok, _, code = handle:close()
  return not not ok, output, code
end


-- Find a container engine on PATH, preferring docker.
-- @local
local function detect_engine()
  for _, engine in ipairs({ "docker", "podman" }) do
    if os.execute(("command -v %s > /dev/null 2>&1"):format(engine)) then
      return engine
    end
  end
  error("neither 'docker' nor 'podman' found on PATH; the real-broker " ..
        "conformance tier needs one of them")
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
  local home = assert(os.getenv("HOME"),
    "HOME environment variable not set; needed to place the generated " ..
    "broker config somewhere the container engine can bind-mount it from")
  local dir = home.."/.cache/busted-luamqttt"
  assert(os.execute(("mkdir -p '%s'"):format(dir)))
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
-- @treturn real_broker
function real_broker.new(opts)
  opts = opts or {}
  return setmetatable({
    engine = opts.engine or detect_engine(),
    image = opts.image or DEFAULT_IMAGE,
  }, real_broker)
end


-- Poll `host:port` with a plain blocking connect until it accepts
-- connections, or `timeout` seconds pass. Uses `copas.pause` between
-- attempts (not a blocking sleep) so other coroutines keep running while
-- this, one-time, setup wait is in progress.
-- @local
function real_broker:_wait_ready(timeout)
  timeout = timeout or 5
  local deadline = os.time() + timeout
  repeat
    local sock = socket.tcp()
    sock:settimeout(0.2)
    local ok = sock:connect(self.host, self.port)
    sock:close()
    if ok then
      return
    end
    copas.pause(0.1)
  until os.time() >= deadline
  error(("real broker did not become ready on %s:%d within %d seconds")
    :format(self.host, self.port, timeout))
end


--- Start the broker container.
-- @treturn table `{ uri = "host:port" }`, suitable as `mqtt.client`'s `uri`
-- option (together with luamqtt's normal, unmodified connector)
function real_broker:start()
  assert(not self.container_id, "real_broker already started")

  local conf_path = tmp_conf_path()
  local conf = assert(io.open(conf_path, "w"))
  conf:write("listener 1883\nallow_anonymous true\n")
  conf:close()
  self.conf_path = conf_path

  local cmd = "%s run -d --rm -p 127.0.0.1::1883 -v %s:/mosquitto/config/mosquitto.conf %s"
  local ok, output = run(cmd:format(self.engine, conf_path, self.image))
  if not ok then
    os.remove(conf_path)
    self.conf_path = nil
    error("failed to start real broker container: "..output)
  end
  self.container_id = (str_gsub(output, "%s+$", ""))

  local port_ok, port_output = run(("%s port %s 1883/tcp"):format(self.engine, self.container_id))
  if not port_ok then
    self:stop()
    error("failed to read real broker container port: "..port_output)
  end
  local host, port = port_output:match("([%d%.]+):(%d+)")
  if not (host and port) then
    self:stop()
    error("could not parse container port mapping: "..port_output)
  end
  self.host = host
  self.port = tonumber(port)

  self:_wait_ready()

  return { uri = self.host..":"..self.port }
end


--- Stop the broker container and remove the generated config file. Safe to
-- call on an already-stopped (or never-started) real_broker.
function real_broker:stop()
  if self.container_id then
    run(("%s stop %s"):format(self.engine, self.container_id))
    self.container_id = nil
  end
  if self.conf_path then
    os.remove(self.conf_path)
    self.conf_path = nil
  end
end


return real_broker
