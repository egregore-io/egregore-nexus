export type DeviceRole = "device" | "owner";

export const FIRST_PASSKEY_DEFAULT: DeviceRole = "owner";
export const MULTI_PASSKEY_OWNER = true;
export const REQUIRE_SIGNUP_BEFORE_PAIRING = false;
export const DEFAULT_REVOKE_SCOPE: "everywhere" | "local" = "everywhere";
