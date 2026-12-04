// @vitest-environment node
import { fileURLToPath } from "node:url";
import { afterEach, expect, it } from "vitest";
import { gatewaySqliteWorkerEntry, ThreadClient } from "./threadClient";

const clients: ThreadClient[] = [];
afterEach(async () => {
  for (const client of clients.splice(0)) { client.close(); await client.exited; }
});

it("keeps source SQLite worker resolution and real SQL working without a packaged bundle", async () => {
  const source = new URL("./threadClient.ts", import.meta.url).href;
  expect(gatewaySqliteWorkerEntry(source)).toBe(fileURLToPath(new URL("../../../scripts/sqlite-worker.mjs", import.meta.url)));
  const client = new ThreadClient({ url: "file::memory:" });
  clients.push(client);
  await client.execute("CREATE TABLE source_worker_fixture(value TEXT NOT NULL)");
  await client.execute({ sql: "INSERT INTO source_worker_fixture VALUES (?)", args: ["fixture-only"] });
  expect((await client.execute("SELECT value FROM source_worker_fixture")).rows[0]?.value).toBe("fixture-only");
});

it("selects the packaged sibling deterministically without a source-worker fallback", () => {
  expect(gatewaySqliteWorkerEntry("file:///fixture/package/dist-gateway/headless.mjs")).toEqual(
    new URL("file:///fixture/package/dist-gateway/sqlite-worker.mjs"),
  );
  expect(gatewaySqliteWorkerEntry("file:///C:/fixture/package/dist-gateway/headless.mjs")).toEqual(
    new URL("file:///C:/fixture/package/dist-gateway/sqlite-worker.mjs"),
  );
});
