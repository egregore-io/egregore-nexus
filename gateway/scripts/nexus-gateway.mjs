#!/usr/bin/env node

// Public headless gateway executable. The WebUI is a separate installation, so this entrypoint
// always selects the REST/WebSocket server and writes discovery for `nexus gateway status`.
// Also serves as Gateway's declared v2 plugin lifecycle entrypoint (`on-enable` / `on-upgrade`).
const subcommand = process.argv[2];
if (subcommand === "on-enable" || subcommand === "on-upgrade") {
  const { runGatewayPluginLifecycleMigrationFromEnv } = await import("../dist-gateway/headless.mjs");
  const result = await runGatewayPluginLifecycleMigrationFromEnv(process.env);
  process.stdout.write(`${JSON.stringify(result)}\n`);
  process.exit(0);
}
if (process.argv.includes("--help")) {
  process.stdout.write("Usage: nexus-gateway [on-enable|on-upgrade] [--migrate-only] [--api-only]\n");
  process.exit(0);
}
if (process.argv.includes("--migrate-only")) {
  const { migrateHeadlessGatewayStore } = await import("../dist-gateway/headless.mjs");
  const result = await migrateHeadlessGatewayStore();
  process.stdout.write(`${JSON.stringify(result)}\n`);
  process.exit(0);
}
if (!process.argv.includes("--api-only")) {
  process.argv.push("--api-only");
}
if (!process.argv.some((argument) => argument.startsWith("--discovery="))) {
  process.argv.push("--discovery=write");
}

await import("./gateway-serve.mjs");
