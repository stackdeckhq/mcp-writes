import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { log } from "node:console";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import process from "node:process";
import { URL, fileURLToPath } from "node:url";

const packageRoot = new URL("../", import.meta.url);
const repoRoot = new URL("../../", packageRoot);
const read = (path, root = repoRoot) => readFileSync(new URL(path, root), "utf8");
const manifest = JSON.parse(read("package.json", packageRoot));
const required = {
  ".": "createWriteGuard",
  "./http": "executeHttpWrite",
  "./mcp": "withWriteEnvelope",
  "./stores/memory": "createMemoryStore",
  "./stores/sqlite": "createSqliteStore",
  "./stores/mysql": "createMysqlStore",
  "./stores/postgres": "createPostgresStore",
  "./stores/redis": "createRedisStore",
  "./testing": "verifyWriteSafetyStore",
};
assert.ok(Number(manifest.engines.node.match(/\d+/)?.[0]) >= 22);
assert.deepEqual(manifest.dependencies ?? {}, {});
for (const peer of ["@modelcontextprotocol/sdk", "zod"]) {
  assert.ok(manifest.peerDependencies[peer]);
  assert.equal(manifest.peerDependenciesMeta[peer].optional, true);
}
assert.deepEqual(Object.keys(manifest.exports).sort(), Object.keys(required).sort());
for (const [subpath, name] of Object.entries(required)) {
  const { types, import: source } = manifest.exports[subpath];
  assert.ok(read(types, packageRoot).includes(name));
  const module = await import(new URL(source, packageRoot).href);
  assert.equal(typeof module[name], "function");
}

const readme = read("README.md");
const snippet = (source, language) => {
  const code = source.split(`\`\`\`${language}\n`)[1]?.split("\n```")[0];
  assert.ok(code, `README needs a ${language} quick start`);
  return code;
};
const packageReadme = read("README.md", packageRoot);
const quickStart = snippet(readme, "ts");
assert.equal(snippet(packageReadme, "ts"), quickStart);
assert.equal(read("LICENSE", packageRoot), read("LICENSE"));

const scratch = mkdtempSync(join(tmpdir(), "mcp-writes-consumer-"));
try {
  const workspace = fileURLToPath(repoRoot);
  const [packed] = JSON.parse(execFileSync("npm", [
    "pack", "--json", "--pack-destination", scratch, "./packages/mcp-writes",
  ], { cwd: workspace, encoding: "utf8" }));
  for (const filename of ["README.md", "LICENSE", "package.json"]) {
    assert.ok(packed.files.some(({ path }) => path === filename), `${filename} is missing from the tarball`);
  }
  const allowedTop = new Set(["README.md", "LICENSE", "package.json"]);
  for (const { path } of packed.files) {
    assert.ok(
      allowedTop.has(path) || path.startsWith("dist/"),
      `Unexpected file packed into npm tarball: ${path}`,
    );
  }
  const imports = Object.entries(required).map(([subpath, name]) => {
    const specifier = subpath === "." ? manifest.name : manifest.name + subpath.slice(1);
    return `import { ${name} } from "${specifier}";`;
  });
  const exportsSource = `${imports.join("\n")}
import { registerSafeWriteTool } from "@stackdeck/mcp-writes/mcp";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";

const server = new McpServer({ name: "consumer", version: "1.0.0" });
const guard = createWriteGuard({ store: createMemoryStore() });
void executeHttpWrite(guard, {
  operation: "test", scope: "ws", headers: { "idempotency-key": "test" },
  input: { amount: 1 }, handler: ({ amount }) => amount.toFixed(2),
});
registerSafeWriteTool(server, guard, {
  name: "test",
  inputSchema: withWriteEnvelope(z, { amount: z.number() }),
  handler: ({ amount }) => amount.toFixed(2),
});
`;
  const tsc = fileURLToPath(new URL("node_modules/typescript/bin/tsc", repoRoot));
  const sdk = "@modelcontextprotocol/sdk";
  const minimumSdk = manifest.peerDependencies[sdk].slice(1);
  const nodeTypes = JSON.parse(read("package.json")).devDependencies["@types/node"];
  const cases = [
    ...manifest.peerDependencies.zod.split(" || ").map((range) => ({
      sdkVersion: minimumSdk, zodVersion: range.slice(1),
    })),
    { sdkVersion: manifest.devDependencies[sdk], zodVersion: manifest.devDependencies.zod },
  ];
  for (const { sdkVersion, zodVersion } of cases) {
    const consumer = join(scratch, `sdk-${sdkVersion}-zod-${zodVersion}`);
    mkdirSync(consumer);
    const versions = { [sdk]: sdkVersion, zod: zodVersion, "@types/node": nodeTypes };
    execFileSync("npm", [
      "install", "--ignore-scripts", "--no-audit", "--no-fund", "--no-package-lock", "--no-save",
      join(scratch, packed.filename), ...Object.entries(versions).map(([name, version]) => `${name}@${version}`),
    ], { cwd: consumer, stdio: "inherit" });
    for (const [name, version] of Object.entries(versions)) {
      assert.equal(JSON.parse(readFileSync(join(consumer, "node_modules", name, "package.json"), "utf8")).version, version);
    }
    writeFileSync(join(consumer, "quick-start.mts"), quickStart);
    writeFileSync(join(consumer, "exports.mts"), exportsSource);
    execFileSync(process.execPath, [
      tsc, "--strict", "--noEmit", "--exactOptionalPropertyTypes", "--noUncheckedIndexedAccess",
      "--module", "NodeNext", "--target", "ES2023", "quick-start.mts", "exports.mts",
    ], { cwd: consumer, stdio: "inherit" });
    execFileSync(process.execPath, ["--experimental-strip-types", "quick-start.mts"], {
      cwd: consumer, stdio: "inherit",
    });
    execFileSync(process.execPath, ["--experimental-strip-types", "exports.mts"], {
      cwd: consumer, stdio: "inherit",
    });
    log(`Packed consumer passed with MCP SDK ${sdkVersion} and Zod ${zodVersion}.`);
  }
} finally {
  rmSync(scratch, { recursive: true, force: true });
}

const python = process.env.MCP_WRITES_PYTHON || "python3";
const pythonEnv = { ...process.env, PYTHONPATH: fileURLToPath(new URL("packages/mcp-writes-py/src", repoRoot)) };
for (const source of [readme, read("packages/mcp-writes-py/README.md")]) {
  execFileSync(python, ["-B", "-c", snippet(source, "python")], {
    cwd: fileURLToPath(repoRoot), stdio: "inherit",
    env: pythonEnv,
  });
}
assert.equal(snippet(readme, "rust"), snippet(read("packages/mcp-writes-rs/README.md"), "rust"));

const header = "| Capability | TypeScript | Python | Rust |";
const matrix = (source, label) => {
  const start = source.indexOf(header);
  assert.ok(start >= 0, `${label} needs a language support matrix`);
  return source.slice(start).split("\n\n")[0].split("\n");
};
const expected = matrix(readme, "README.md");
for (const doc of ["SPEC.md", "docs/llms.txt", "docs/SKILL.md"]) {
  assert.deepEqual(matrix(read(doc), doc), expected);
}
const scripts = await import(new URL(manifest.exports["./stores/redis"].import, packageRoot).href);
const actions = ["CLAIM", "COMPLETE", "RELEASE", "EXTEND_LEASE"];
const redisScript = read("packages/mcp-writes-rs/src/redis.lua").trimEnd();
const pythonScripts = JSON.parse(execFileSync(python, [
  "-B", "-c",
  "import json, sys, stackdeck_mcp_writes as m; print(json.dumps([getattr(m, name) for name in sys.argv[1:]]))",
  ...actions.map((action) => `REDIS_${action}_LUA`),
], { encoding: "utf8", env: pythonEnv }));
for (const [index, action] of actions.entries()) {
  const script = scripts[`REDIS_${action}_LUA`];
  assert.equal(script, pythonScripts[index]);
  assert.equal(script.slice(script.indexOf("\n") + 1), redisScript);
}
log("Packed files, strict TypeScript consumer, README quick starts, support matrices, and Redis scripts passed.");
