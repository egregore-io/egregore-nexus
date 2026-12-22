// Test support: an owner who has already signed up. Since T-1108 Part B r3 the Gateway refuses to
// pair a device while no owner exists (REQUIRE_SIGNUP_BEFORE_PAIRING). Fixtures that test device
// pairing, auth and grants start from a Gateway with its owner, as a real install does. The owner
// sign-up flow itself is tested in devices/signupBeforePairing.test.ts and operatorAuthAndPasskeyFailClosed.test.ts.
import { generateKeyPairSync } from "node:crypto";

import type { Client } from "@libsql/client";

import { emptyDeviceResources } from "@server/devices/crypto";

export const TEST_OWNER_DEVICE_ID = "dev_test_owner";

/** Record an active owner passkey, the state after sign-up (no audit or policy side effects). */
export async function seedSignedUpOwner(db: Pick<Client, "execute">, now = Date.now()): Promise<void> {
  const { publicKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  await db.execute({
    sql: `INSERT INTO gateway_owner_devices
            (device_id, label, role, owner_name, device_kind, auth_kind, public_key_spki_b64, credential_id,
             key_epoch, status, grant_revision, resources_json, operate_expires_at, created_at, approved_at)
          VALUES (?, 'Owner passkey', 'owner', 'Owner', 'browser', 'webauthn_es256', ?, ?, 1, 'active', 1, ?, NULL, ?, ?)`,
    args: [
      TEST_OWNER_DEVICE_ID,
      spkiB64,
      "cred_test_owner",
      JSON.stringify(emptyDeviceResources()),
      now,
      now,
    ],
  });
}
