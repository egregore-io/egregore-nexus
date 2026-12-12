import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { accessSync, constants, createReadStream, lstatSync } from "node:fs";
import { isAbsolute, join } from "node:path";
import { fileURLToPath } from "node:url";
import { verifiedAcp } from "../packages/nexus-cli/lib/native-package.mjs";

const usage = `Usage: node scripts/nexus-runtime-acp.mjs --runtime /absolute/runtime [--verify SHA256]
Stage adapters beside bin/nexus before sealing the desktop runtime. Save the printed
SHA256 in the installer. Use --verify with that release's pin for both candidate
and rollback preflight; verification never installs or rewrites files.`;

async function digest(path) {
  if (!lstatSync(path).isFile()) throw new Error(`Expected regular file: ${path}`);
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest("hex");
}

async function main(args) {
  if (args.length === 1 && ["--help", "-h"].includes(args[0])) return console.log(usage);
  const [option, runtime, verify, pin] = args;
  if (option !== "--runtime" || !runtime || !isAbsolute(runtime) ||
      !(args.length === 2 || (args.length === 4 && verify === "--verify" && /^[a-f0-9]{64}$/.test(pin)))) {
    throw new Error(usage);
  }
  const acp = join(runtime, "acp");
  for (const path of [runtime, join(runtime, "bin")]) {
    if (!lstatSync(path).isDirectory()) throw new Error(`Expected directory: ${path}`);
  }
  const binary = join(runtime, "bin/nexus");
  accessSync(binary, constants.X_OK);
  if (!verify) {
    const stage = fileURLToPath(new URL("./stage-acp.mjs", import.meta.url));
    const command = [stage, "--dest", acp];
    execFileSync(process.execPath, command);
    execFileSync(process.execPath, [...command, "--verify"]);
  }
  // A rollback must be checked against its own sealed bytes, not today's builder pins.
  if (!lstatSync(acp).isDirectory()) throw new Error("Missing ACP runtime directory");
  const inventory = await digest(join(acp, "SHA256SUMS"));
  const value = createHash("sha256").update(`${await digest(binary)}  bin/nexus\n${inventory}  acp/SHA256SUMS\n`).digest("hex");
  if ((verify && value !== pin) || !verifiedAcp(acp, inventory)) throw new Error("Nexus runtime/ACP integrity mismatch");
  console.log(value);
}

main(process.argv.slice(2)).catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
