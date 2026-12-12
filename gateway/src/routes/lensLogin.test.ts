import { createElement } from "react";
import { createHash } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { render, screen, fireEvent, waitFor } from "@testing-library/react";
import { DeviceApiError, signInDiscoverableOwner, signInAndroidOwner } from "@app/deviceAuth";
import { LoginPage, isLensLogin } from "./login";

vi.mock("@app/deviceAuth", async (original) => ({
  ...await original<typeof import("@app/deviceAuth")>(),
  isBrowserWebAuthnSupported: () => true,
  signInDiscoverableOwner: vi.fn(async () => ({})),
  signInAndroidOwner: vi.fn(),
}));

describe("T-1300 Lens return from Nexus", () => {
  const before = window.location.href;
  afterEach(() => {
    window.history.replaceState(null, "", before);
    vi.unstubAllGlobals();
    vi.clearAllMocks();
  });

  function showLogin(extra = "") {
    window.history.replaceState(null, "", "/login?mode=device&returnTo=%2Flens%2F" + extra);
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      ownerEnrolled: true, webAuthnRpId: "example.test",
    }, { status: 401 })));
    const done = vi.fn();
    render(createElement(LoginPage, { onSuccess: done }));
    return done;
  }

  it("T-1302 returns only a bound code to the fixed Android package", async () => {
    const state = "A".repeat(43);
    const codeChallenge = "B".repeat(43);
    const code = "C".repeat(43);
    vi.mocked(signInAndroidOwner).mockResolvedValueOnce({ code, state });
    const done = showLogin(`&lensApp=android&state=${state}&code_challenge=${codeChallenge}`);
    fireEvent.click(await screen.findByRole("button", { name: "Continue with passkey" }));
    const link = await screen.findByRole("link", { name: "Return to Lens" });
    expect(link.getAttribute("href")).toBe(`intent://passkey/finish?code=${code}&state=${state}#Intent;scheme=io.egregorelabs.lens.phone;package=io.egregorelabs.lens.phone;end`);
    expect(signInAndroidOwner).toHaveBeenCalledWith({ rpId: "example.test", android: { state, codeChallenge } });
    expect(window.location.href).not.toContain(code);
    expect(signInDiscoverableOwner).not.toHaveBeenCalled();
    expect(done).not.toHaveBeenCalled();
  });

  function expectDesktopLogo() {
    const icon = document.head.querySelector('link[rel="icon"]')?.getAttribute("href");
    expect(icon).toMatch(/^data:image\/svg\+xml,/);
    const svg = decodeURIComponent(icon!.slice(icon!.indexOf(",") + 1));
    expect(createHash("sha256").update(svg).digest("hex")).toBe(
      "c6fa703a6c4c0df752f21fb09e3f3a0d33ef79ccc523b93db3539002ab37e53d",
    );
    expect(document.querySelector("img")).toHaveAttribute("src", "/lens-1c-i.png");
    expect(document.head.querySelector('link[rel="apple-touch-icon"]')).toHaveAttribute("href", "/lens-1c-i.png");
  }

  it("uses the existing owner passkey ceremony and a fixed return path", async () => {
    const done = showLogin();
    expect(await screen.findByText("Open Lens")).toBeInTheDocument();
    expectDesktopLogo();
    expect(signInDiscoverableOwner).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Continue with passkey" }));
    await waitFor(() => expect(done).toHaveBeenCalledOnce());
    expect(signInDiscoverableOwner).toHaveBeenCalledWith({ rpId: "example.test" });
    expect(isLensLogin()).toBe(true);
    window.history.replaceState(null, "", "/login?returnTo=//elsewhere.example/lens/");
    expect(isLensLogin()).toBe(false);
  });

  it("offers pairing after a revoked device, without completing sign-in", async () => {
    vi.mocked(signInDiscoverableOwner).mockRejectedValueOnce(
      new DeviceApiError("not active", 403, "device_not_active"),
    );
    const done = showLogin();
    fireEvent.click(await screen.findByRole("button", { name: "Continue with passkey" }));
    fireEvent.click(await screen.findByRole("button", { name: "Pair again" }));
    expectDesktopLogo();
    fireEvent.click(screen.getByRole("button", { name: "Request pairing" }));
    expectDesktopLogo();
    expect(screen.getByRole("button", { name: "Pair this browser" })).toBeInTheDocument();
    expect(done).not.toHaveBeenCalled();
  });
});
