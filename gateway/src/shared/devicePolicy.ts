export type DeviceRole = "device" | "owner";

export const FIRST_PASSKEY_DEFAULT: DeviceRole = "owner";
export const MULTI_PASSKEY_OWNER = true;
/** No owner means no device can be paired: the Gateway cannot tell whose device it is. */
export const REQUIRE_SIGNUP_BEFORE_PAIRING = true;
export const DEFAULT_REVOKE_SCOPE: "everywhere" | "local" = "everywhere";
