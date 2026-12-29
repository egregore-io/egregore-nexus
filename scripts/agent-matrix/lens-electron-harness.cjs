"use strict";

// Sealed-box Electron main wrapper for real-Lens screen checks.
// Loads the read-only /app/electron/main.cjs without modifying it, logs IPC and console
// diagnostics to /out, and executes driver queries dropped into /out/ask.

const path = require("node:path");
const fs = require("node:fs");
const { app, BrowserWindow, ipcMain, shell } = require("electron");

const SEALED_HOME = process.env.SEALED_HOME || "/work/run";
if (process.env.HOME !== SEALED_HOME) {
  console.error(`Refusing to run outside sealed HOME=${SEALED_HOME}`);
  process.exit(2);
}

app.setName("lens-sealed-screen-check");

const appendJsonl = (file, value) => {
  try {
    fs.appendFileSync(path.join("/out", file), JSON.stringify(value) + "\n");
  } catch {}
};

shell.openExternal = async (url) => appendJsonl("caught.jsonl", { url });
shell.openPath = async (file) => {
  appendJsonl("caught.jsonl", { file });
  return "";
};

const main = () => BrowserWindow.getAllWindows().filter((w) => !w.isDestroyed())[0];

app.on("web-contents-created", (_e, wc) => {
  wc.on("console-message", (event) => {
    if (event.level === "error" || event.level === "warning") {
      appendJsonl("window.jsonl", {
        at: Date.now(),
        level: event.level,
        message: String(event.message || "").slice(0, 1600),
      });
    }
  });
});

process.on("unhandledRejection", (e) => {
  appendJsonl("main.jsonl", {
    at: Date.now(),
    message: String(e?.stack ?? e).slice(0, 1200),
  });
});

require(path.join("/app", "electron/main.cjs"));

const ownInvoke = ipcMain._invokeHandlers.get("lens:invoke");
if (ownInvoke) {
  ipcMain.removeHandler("lens:invoke");
  ipcMain.handle("lens:invoke", async (e, command, args) => {
    const at = Date.now();
    const result = await ownInvoke(e, command, args);
    appendJsonl("asked.jsonl", {
      at,
      command,
      ms: Date.now() - at,
      path: args?.path ?? args?.body?.path,
      ...(result?.__lensInvokeResult === false
        ? { refused: String(result.message || "").slice(0, 300) }
        : {}),
    });
    return result;
  });
}

const ownBridgeStatus = ipcMain._invokeHandlers.get("lens:bridge-live-status");

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const js = (code) => main().webContents.executeJavaScript(`(async () => { ${code} })()`);

const FIND_HELPER = `
const all = (s, root = document) => [...root.querySelectorAll(s)];
const seen = (e) => {
  const b = e.getBoundingClientRect();
  return b.width > 0 && b.height > 0 && getComputedStyle(e).visibility !== "hidden" && !e.closest("[hidden],[inert]");
};
const named = (e) => (e.getAttribute("aria-label") || e.getAttribute("title") || e.textContent || "").trim();
const find = (what) => {
  if (what.startsWith("css:")) return all(what.slice(4)).filter(seen);
  return all("button,a,[role=button],[role=tab],[role=menuitem],[role=option],[role=link],input,textarea,[contenteditable=true],[role=textbox]")
    .filter(seen)
    .filter((e) => {
      const n = named(e);
      if (what.startsWith("~")) return n.toLowerCase().includes(what.slice(1).toLowerCase());
      return n === what || n.includes(what);
    });
};
`;

const h = {
  wait,
  js: (code) => js(FIND_HELPER + code),
  app,
  main,
  async call(command, args = {}) {
    if (!ownInvoke) throw new Error("lens:invoke handler not registered");
    const c = main().webContents;
    const r = await ownInvoke({ sender: c, senderFrame: c.mainFrame }, command, args);
    if (r?.__lensInvokeResult) return r.value;
    throw new Error(`${command}: ${r?.message || JSON.stringify(r)}`);
  },
  async bridgeStatus() {
    if (!ownBridgeStatus) return { available: false, reason: "no_handler" };
    const c = main().webContents;
    return await ownBridgeStatus({ sender: c, senderFrame: c.mainFrame });
  },
  async reload() {
    const wc = main().webContents;
    const loaded = new Promise((resolve) => wc.once("did-finish-load", resolve));
    wc.reload();
    await loaded;
    await wait(1500);
    return true;
  },
  async click(what, nth = 0, button = "left") {
    let at = null;
    for (const end = Date.now() + 8000; ; await wait(150)) {
      at = await h.js(`
        const e = find(${JSON.stringify(what)}).at(${nth});
        if (!e) return null;
        e.scrollIntoView({ block: "center" });
        const b = e.getBoundingClientRect();
        return { x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2) };
      `);
      if (at || Date.now() > end) break;
    }
    if (!at) throw new Error("not found on screen: " + what);
    const c = main().webContents;
    for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
      c.sendInputEvent({ type, ...at, button, clickCount: 1 });
    }
    await wait(250);
    return at;
  },
  async type(text) {
    await main().webContents.insertText(text);
    await wait(100);
  },
  async key(keyCode, modifiers = []) {
    const c = main().webContents;
    for (const type of ["keyDown", "char", "keyUp"]) {
      if (type === "char" && keyCode !== "Return") continue;
      c.sendInputEvent({ type, keyCode, modifiers });
    }
    await wait(150);
  },
  async until(code, ms = 15000) {
    const end = Date.now() + ms;
    for (;;) {
      const v = await h.js(code);
      if (v) return v;
      if (Date.now() > end) throw new Error("timed out waiting for: " + code.slice(0, 200));
      await wait(150);
    }
  },
  async shot(name) {
    const image = await main().webContents.capturePage();
    fs.writeFileSync(path.join("/out", `${name}.png`), image.toPNG());
    return `${name}.png`;
  },
  async buttons() {
    return await h.js(`
      return all("button,a,[role=button],[role=tab],[role=menuitem],[role=textbox],textarea,input")
        .filter(seen)
        .map((e) => e.tagName.toLowerCase() + ":" + named(e).slice(0, 80))
        .filter((t, i, a) => a.indexOf(t) === i);
    `);
  },
  async text(css = "body") {
    return await h.js(`return document.querySelector(${JSON.stringify(css)})?.innerText ?? "";`);
  },
  async openChat(name) {
    const c = main().webContents;
    for (let i = 0; i < 6; i++) {
      // Dismiss any rail hover-peek popover before clicking a rail item.
      c.sendInputEvent({ type: "mouseMove", x: 960, y: 120 });
      await wait(150);
      const clickedRail = await h.js(`
        const railBtn = all("button.nx-sess-open").filter(seen).find((e) => {
          const t = (e.textContent || "").trim();
          const n = named(e);
          return t === ${JSON.stringify(name)} || t.includes(${JSON.stringify(name)}) || n === ${JSON.stringify(name)} || n.includes(${JSON.stringify(name)});
        });
        if (!railBtn) return null;
        railBtn.scrollIntoView({ block: "center" });
        railBtn.click();
        return true;
      `);
      if (!clickedRail) {
        await h.click(name);
      }
      await wait(1000);
      const hasBox = await h.js(`
        return all("textarea,[contenteditable=true],[role=textbox]").filter(seen).some((e) => {
          const ph = (e.getAttribute("placeholder") || e.getAttribute("aria-label") || "").toLowerCase();
          if (ph.includes("#")) return false;
          return ph.includes(${JSON.stringify(name.toLowerCase())}) || ph.includes("message");
        });
      `);
      if (hasBox) return true;
    }
    return false;
  },
  async scrollChatToTop() {
    return await h.js(`
      const candidates = all("div,main,section,[role=log],[role=list]").filter((el) => {
        if (!seen(el)) return false;
        const st = getComputedStyle(el);
        const scrollable = (st.overflowY === "auto" || st.overflowY === "scroll") && el.scrollHeight > el.clientHeight + 20;
        return scrollable && el.getBoundingClientRect().width > 300;
      });
      candidates.sort((a, b) => (b.scrollHeight - b.clientHeight) - (a.scrollHeight - a.clientHeight));
      const target = candidates[0] || document.scrollingElement;
      if (!target) return { found: false, scrollTop: 0, scrollHeight: 0 };
      target.scrollTop = 0;
      target.dispatchEvent(new Event("scroll", { bubbles: true }));
      target.dispatchEvent(new WheelEvent("wheel", { deltaY: -800, bubbles: true, cancelable: true }));
      return { found: true, scrollTop: target.scrollTop, scrollHeight: target.scrollHeight, clientHeight: target.clientHeight };
    `);
  },
  async expandToolOutputs() {
    // Under Obsidian Deco, Sleek view intentionally hides raw tool output on plain steps;
    // switching to Detailed (the Appearance toggle watched by useChatDetail) exposes OpenStep
    // so clicking the tool group + step reveals the exact tool result inline on screen.
    await h.js(`
      if (
        document.documentElement.dataset.lensTheme === "obsidian-deco" &&
        document.documentElement.dataset.chatDetail !== "detailed"
      ) {
        document.documentElement.dataset.chatDetail = "detailed";
      }
      return true;
    `);
    await wait(300);
    const groupsExpanded = await h.js(`
      let clicked = 0;
      for (const btn of all('.lens-chat-tools button.lens-chat-work-line[aria-expanded="false"], button.lens-tool-group-toggle').filter(seen)) {
        if (btn.disabled) continue;
        const caret = btn.querySelector('.lens-tool-group-caret');
        if (caret && caret.getAttribute('data-open') === 'true') continue;
        btn.click();
        clicked += 1;
      }
      return clicked;
    `);
    if (groupsExpanded > 0) await wait(250);
    const stepsExpanded = await h.js(`
      let clicked = 0;
      for (const btn of all('.lens-chat-steps button.lens-chat-step-row[aria-expanded="false"], [data-testid="tool-row-raw-payload-btn"][aria-pressed="false"]').filter(seen)) {
        if (btn.disabled) continue;
        btn.click();
        clicked += 1;
      }
      return clicked;
    `);
    if (stepsExpanded > 0) await wait(250);
    return { groupsExpanded, stepsExpanded };
  },
  async clickStopButton() {
    const clicked = await h.js(`
      const isEnabledVisible = (e) => {
        if (!seen(e) || e.disabled || e.getAttribute("aria-disabled") === "true") return false;
        const st = getComputedStyle(e);
        if (parseFloat(st.opacity || "1") <= 0.05 || st.pointerEvents === "none") return false;
        const b = e.getBoundingClientRect();
        return b.y >= 0 && b.y < window.innerHeight && b.x >= 0 && b.x < window.innerWidth;
      };
      const exactComposer = all('button.lens-composer-send[aria-label="Stop"], button[aria-label="Stop"]').filter(isEnabledVisible);
      const fallback = all("button,[role=button]").filter(isEnabledVisible).filter((e) => {
        const label = named(e).toLowerCase();
        return label === "stop" || label === "interrupt" || label === "cancel turn";
      });
      const btn = exactComposer.at(-1) || fallback.at(-1) || null;
      if (!btn) return null;
      btn.scrollIntoView({ block: "center" });
      const b = btn.getBoundingClientRect();
      return { x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2), label: named(btn) };
    `);
    if (!clicked) return { clicked: false };
    const c = main().webContents;
    for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
      c.sendInputEvent({ type, x: clicked.x, y: clicked.y, button: "left", clickCount: 1 });
    }
    await wait(250);
    return { clicked: true, label: clicked.label };
  },
  async ensureRailExpanded() {
    const expanded = await h.js(`
      const btn = all('button[aria-label="Expand rail"]').filter(seen)[0];
      if (!btn || btn.disabled) return false;
      btn.click();
      return true;
    `);
    if (expanded) await wait(400);
    return expanded;
  },
  async ensureChannelsExpanded() {
    await h.ensureRailExpanded();
    const expanded = await h.js(`
      const existing = all('button.nx-chan-row').filter(seen);
      if (existing.length > 0) return false;
      const head = all('button').filter(seen).find((b) => {
        const n = named(b).toLowerCase();
        return (n === "channels" || n.startsWith("channels,") || n.startsWith("channels "))
          && b.getAttribute("aria-expanded") !== "true";
      });
      if (!head || head.disabled) return false;
      head.click();
      return true;
    `);
    if (expanded) await wait(450);
    return expanded;
  },
  async openChannel(name) {
    await h.ensureChannelsExpanded();
    for (let i = 0; i < 6; i++) {
      const ok = await h.js(`
        const btn = all('button.nx-chan-row[data-nxv-ch=' + ${JSON.stringify(name)} + ']').filter(seen)[0]
          || find(${JSON.stringify(`#${name}`)}).at(0)
          || find(${JSON.stringify(name)}).at(0);
        if (!btn) return null;
        btn.scrollIntoView({ block: "center" });
        const b = btn.getBoundingClientRect();
        return { x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2) };
      `);
      if (ok) {
        const c = main().webContents;
        for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
          c.sendInputEvent({ type, ...ok, button: "left", clickCount: 1 });
        }
        await wait(1200);
        const hasBox = await h.js(`
          return all("textarea,[contenteditable=true],[role=textbox]").filter(seen).length > 0;
        `);
        if (hasBox) return true;
      }
      await h.ensureChannelsExpanded();
      await wait(400);
    }
    return false;
  },
  async hasChannelUnread(name) {
    await h.ensureChannelsExpanded();
    return await h.js(`
      const row = all('button.nx-chan-row[data-nxv-ch=' + ${JSON.stringify(name)} + ']').filter(seen)[0];
      if (!row) return { foundRow: false, unread: false, label: "" };
      const dot = row.querySelector(".nx-rail-unread, .nx-chan-unread, .nx-rail-unread-pill");
      return {
        foundRow: true,
        unread: Boolean(dot && seen(dot)),
        label: dot ? (dot.getAttribute("aria-label") || dot.textContent || "").trim() : "",
      };
    `);
  },
  async openAgentMenu(name) {
    await h.ensureRailExpanded();
    const at = await h.js(`
      const railCandidates = all("button.nx-sess-open").filter(seen).filter((e) => {
        const t = (e.textContent || "").trim();
        const n = named(e);
        return t === ${JSON.stringify(name)} || t.includes(${JSON.stringify(name)}) || n === ${JSON.stringify(name)} || n.includes(${JSON.stringify(name)});
      });
      const fallbackCandidates = all("button,a,[role=button]").filter(seen).filter((e) => {
        const t = (e.textContent || "").trim();
        const n = named(e);
        return t === ${JSON.stringify(name)} || t.includes(${JSON.stringify(name)}) || n === ${JSON.stringify(name)} || n.includes(${JSON.stringify(name)});
      });
      const target = railCandidates[0] || fallbackCandidates[0] || null;
      if (!target) return null;
      target.scrollIntoView({ block: "center" });
      const b = target.getBoundingClientRect();
      return { x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2) };
    `);
    if (!at) return { opened: false };
    const c = main().webContents;
    for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
      c.sendInputEvent({ type, ...at, button: "right", clickCount: 1 });
    }
    await wait(400);
    const items = await h.js(`
      return all('[role="menuitem"]').filter(seen).map((e) => (e.textContent || "").trim());
    `);
    return { opened: items.length > 0, items };
  },
  async clickMenuItem(label) {
    const at = await h.js(`
      const target = all('[role="menuitem"], button').filter(seen).find((e) => {
        if (e.disabled || e.getAttribute("aria-disabled") === "true") return false;
        const n = named(e).toLowerCase();
        return n === ${JSON.stringify(label.toLowerCase())} || n.includes(${JSON.stringify(label.toLowerCase())});
      });
      if (!target) return null;
      target.scrollIntoView({ block: "center" });
      const b = target.getBoundingClientRect();
      return { x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2), label: named(target) };
    `);
    if (!at) return { clicked: false };
    const c = main().webContents;
    for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
      c.sendInputEvent({ type, x: at.x, y: at.y, button: "left", clickCount: 1 });
    }
    await wait(350);
    return { clicked: true, label: at.label };
  },
  async createNewAgent(name) {
    let hasInput = await h.js(`return Boolean(all('#agent-setup-name').filter(seen)[0]);`);
    if (!hasInput) {
      const openedDirectly = await h.js(`
        const btn = all('button[aria-label="New agent settings"]').filter(seen)[0];
        if (!btn || btn.disabled) return false;
        btn.click();
        return true;
      `);
      if (openedDirectly) {
        await wait(600);
        hasInput = await h.js(`return Boolean(all('#agent-setup-name').filter(seen)[0]);`);
      }
    }
    if (!hasInput) {
      await h.click("New session").catch(() => h.click("New agent")).catch(() => {});
      await wait(700);
      hasInput = await h.js(`return Boolean(all('#agent-setup-name').filter(seen)[0]);`);
      if (!hasInput) {
        const openedSettings = await h.js(`
          const btn = all('button[aria-label="New agent settings"]').filter(seen)[0];
          if (!btn || btn.disabled) return false;
          btn.click();
          return true;
        `);
        if (openedSettings) {
          await wait(600);
          hasInput = await h.js(`return Boolean(all('#agent-setup-name').filter(seen)[0]);`);
        }
      }
    }
    if (!hasInput) return { submitted: false, reason: "setup_card_not_found" };
    await h.click("css:#agent-setup-name");
    await h.js(`
      const el = document.querySelector('#agent-setup-name');
      if (el) {
        const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
        setter.call(el, ${JSON.stringify(name)});
        el.dispatchEvent(new Event('input', { bubbles: true }));
        el.dispatchEvent(new Event('change', { bubbles: true }));
      }
      return true;
    `);
    await wait(250);
    // Prefer headless ("In the background") if the Runs with tile currently shows terminal mode.
    await h.js(`
      const tile = all('button').filter(seen).find((b) => /Runs with/i.test(named(b)) && /Terminal/i.test(named(b)));
      if (tile && !tile.disabled) tile.click();
      return Boolean(tile);
    `);
    await wait(250);
    await h.js(`
      const bg = all('[role="radio"], button').filter(seen).find((b) => /In the background/i.test(named(b)));
      if (bg && !bg.disabled) bg.click();
      return Boolean(bg);
    `);
    await wait(250);
    const startClicked = await h.js(`
      const btn = all('button.agent-setup-start').filter(seen)[0]
        || all('button').filter(seen).find((b) => /^Start\\b/i.test(named(b)));
      if (!btn || btn.disabled) return { ok: false, label: btn ? named(btn) : "" };
      btn.click();
      return { ok: true, label: named(btn) };
    `);
    await wait(500);
    return { submitted: Boolean(startClicked?.ok), button: startClicked?.label || "" };
  },
  async chooseModel(targetLabel) {
    const chipAt = await h.js(`
      const span = all('.lens-composer-chip-model').filter(seen)[0];
      const btn = span ? span.closest('button,[role="button"]') : null;
      if (!btn || btn.disabled) return null;
      btn.scrollIntoView({ block: "center" });
      const b = btn.getBoundingClientRect();
      return { x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2), before: (span.textContent || "").trim() };
    `);
    if (!chipAt) return { picked: false, reason: "model_chip_not_found" };
    const c = main().webContents;
    for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
      c.sendInputEvent({ type, x: chipAt.x, y: chipAt.y, button: "left", clickCount: 1 });
    }
    await wait(700);
    const picked = await h.js(`
      const needle = ${JSON.stringify(targetLabel.toLowerCase())};
      const opt = all('[role="menuitemcheckbox"],[role="menuitemradio"],[role="option"],[role="menuitem"],button').filter(seen).find((e) => {
        if (e.disabled || e.getAttribute("aria-disabled") === "true" || e.hasAttribute("data-disabled")) return false;
        const n = (e.textContent || named(e) || "").toLowerCase();
        return n.includes(needle);
      });
      if (!opt) return null;
      opt.scrollIntoView({ block: "center" });
      const b = opt.getBoundingClientRect();
      return { x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2), label: (opt.textContent || named(opt) || "").trim() };
    `);
    if (!picked) {
      await h.key("Escape").catch(() => {});
      return { picked: false, before: chipAt.before, reason: "model_option_not_found" };
    }
    for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
      c.sendInputEvent({ type, x: picked.x, y: picked.y, button: "left", clickCount: 1 });
    }
    await wait(900);
    const afterInfo = await h.js(`
      const span = all('.lens-composer-chip-model').filter(seen)[0];
      const host = span ? span.closest('button,[role="button"],[role="group"],span.lens-composer-chip') : null;
      const err = all('.lens-composer-model-error, [role="alert"]').filter(seen).map((e) => (e.textContent || "").trim()).filter(Boolean);
      return {
        after: span ? (span.textContent || "").trim() : "",
        chipTitle: host ? (host.getAttribute("title") || host.getAttribute("aria-label") || "") : "",
        chipTag: host ? host.tagName.toLowerCase() : "",
        errors: err,
      };
    `);
    return { picked: true, before: chipAt.before, chosen: picked.label, ...afterInfo };
  },
  async answerPermission(titleSubstr, optionLabel) {
    const matched = await h.js(`
      const body = document.body?.innerText || "";
      if (!body.includes(${JSON.stringify(titleSubstr)})) return null;
      const needle = ${JSON.stringify(optionLabel.toLowerCase())};
      const btn = all('button,[role="button"]').filter(seen).find((e) => {
        if (e.disabled || e.getAttribute("aria-disabled") === "true") return false;
        const n = named(e).toLowerCase();
        return n === needle || n.includes(needle);
      });
      if (!btn) return { sawPrompt: true, clicked: false };
      btn.scrollIntoView({ block: "center" });
      const b = btn.getBoundingClientRect();
      return { sawPrompt: true, x: Math.round(b.x + b.width / 2), y: Math.round(b.y + b.height / 2), label: named(btn) };
    `);
    if (!matched || !matched.sawPrompt) return { sawPrompt: false, clicked: false };
    if (matched.x === undefined) return { sawPrompt: true, clicked: false };
    const c = main().webContents;
    for (const type of ["mouseMove", "mouseDown", "mouseUp"]) {
      c.sendInputEvent({ type, x: matched.x, y: matched.y, button: "left", clickCount: 1 });
    }
    await wait(400);
    return { sawPrompt: true, clicked: true, label: matched.label };
  },
};

fs.mkdirSync("/out/ask", { recursive: true });
let busy = false;
setInterval(async () => {
  if (busy) return;
  let files = [];
  try {
    files = fs.readdirSync("/out/ask").filter((f) => f.endsWith(".js")).sort();
  } catch {
    return;
  }
  const next = files[0];
  if (!next) return;
  busy = true;
  const full = path.join("/out/ask", next);
  const code = fs.readFileSync(full, "utf8");
  fs.unlinkSync(full);
  let said;
  try {
    const value = await new Function("h", "require", `return (async () => {\n${code}\n})()`)(h, require);
    said = { ok: true, value };
  } catch (err) {
    said = { ok: false, error: String(err?.stack ?? err).slice(0, 1500) };
  }
  try {
    fs.writeFileSync(`${full}.tmp`, JSON.stringify(said ?? null));
    fs.renameSync(`${full}.tmp`, `${full}.said`);
  } catch {}
  busy = false;
}, 60);
