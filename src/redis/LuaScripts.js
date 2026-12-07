/**
 * Registers a Lua script on an ioredis client via defineCommand (EVALSHA with
 * automatic NOSCRIPT fallback). Returns true if the command is registered and
 * callable on the client, or false for mock clients that lack defineCommand.
 */
function ensureCommand(redis, name, spec) {
  if (!redis || typeof redis.defineCommand !== "function") {
    return false;
  }

  if (typeof redis[name] !== "function") {
    const def = { lua: spec.lua };
    if (spec.numberOfKeys !== undefined) {
      def.numberOfKeys = spec.numberOfKeys;
    }
    redis.defineCommand(name, def);
  }

  return typeof redis[name] === "function";
}

/**
 * Registers a dictionary of Lua command specs on a Redis client.
 */
function registerCommands(redis, specs) {
  if (!redis || typeof redis.defineCommand !== "function" || !specs) {
    return;
  }
  for (const [name, spec] of Object.entries(specs)) {
    ensureCommand(redis, name, spec);
  }
}

/**
 * Executes a registered Lua command via EVALSHA (ioredis defineCommand),
 * falling back to eval() on mock clients that do not implement defineCommand.
 */
async function execLua(redis, name, spec, keys = [], args = []) {
  if (ensureCommand(redis, name, spec)) {
    if (spec.numberOfKeys !== undefined) {
      return await redis[name](...keys, ...args);
    }
    return await redis[name](keys.length, ...keys, ...args);
  }

  return await redis.eval(spec.lua, keys.length, ...keys, ...args);
}

/**
 * Appends a registered Lua command to an ioredis pipeline,
 * falling back to pipeline.eval() when defineCommand is unavailable.
 */
function appendLua(pipeline, redis, name, spec, keys = [], args = []) {
  if (ensureCommand(redis, name, spec) && typeof pipeline[name] === "function") {
    if (spec.numberOfKeys !== undefined) {
      pipeline[name](...keys, ...args);
    } else {
      pipeline[name](keys.length, ...keys, ...args);
    }
    return;
  }

  pipeline.eval(spec.lua, keys.length, ...keys, ...args);
}

module.exports = {
  ensureCommand,
  registerCommands,
  execLua,
  appendLua
};
