// Deterministic, fail-closed Nexus patches for bundled ACP adapters.
// Throws if an upstream anchor is missing or non-unique so upgrades never silently drop a patch.

function replaceExactlyOnce(source, target, replacement, label) {
  const first = source.indexOf(target);
  if (first === -1) {
    throw new Error(`ACP patch anchor not found: ${label}`);
  }
  const second = source.indexOf(target, first + target.length);
  if (second !== -1) {
    throw new Error(`ACP patch anchor is not unique: ${label}`);
  }
  return source.slice(0, first) + replacement + source.slice(first + target.length);
}

export function patchCodexAcpSteering(source) {
  let out = source;

  // 1. Advertise `_meta.steering.supported = true` in `initialize()` response.
  out = replaceExactlyOnce(
    out,
    `      authMethods: getCodexAuthMethods(_params.clientCapabilities)\n    };`,
    `      authMethods: getCodexAuthMethods(_params.clientCapabilities),\n      _meta: { steering: { supported: true } }\n    };`,
    "codex initialize _meta",
  );

  // 2. Add `steerSession(params)` using Codex app-server `turn/steer` (t3code CodexAdapterV2 wire shape).
  out = replaceExactlyOnce(
    out,
    `  async extMethod(method, params) {`,
    `  async steerSession(params) {
    const sessionId = typeof params?.sessionId === "string" ? params.sessionId : "";
    const promptBlocks = Array.isArray(params?.prompt) ? params.prompt : null;
    if (!sessionId || !promptBlocks) {
      throw RequestError.invalidParams("sessionId and prompt are required");
    }
    const sessionState = this.sessions.get(sessionId);
    const activePrompt = this.activePrompts.get(sessionId);
    if (
      !sessionState ||
      !activePrompt ||
      !sessionState.currentTurnId ||
      activePrompt.signal.aborted ||
      this.sessionIsClosing(sessionId)
    ) {
      return { outcome: "promptRequired" };
    }
    const expectedTurnId = sessionState.currentTurnId;
    const input = buildPromptItems(promptBlocks);
    try {
      await this.runWithProcessCheck(() =>
        this.codexAcpClient.codexClient.sendRequest({
          method: "turn/steer",
          params: {
            threadId: sessionId,
            expectedTurnId,
            input
          }
        })
      );
      return { outcome: "injected" };
    } catch (err) {
      const msg = String(err?.message ?? err ?? "").toLowerCase();
      if (
        activePrompt.signal.aborted ||
        !sessionState.currentTurnId ||
        sessionState.currentTurnId !== expectedTurnId ||
        msg.includes("no active turn") ||
        msg.includes("not active") ||
        msg.includes("expectedturnid") ||
        msg.includes("expected turn") ||
        msg.includes("turn mismatch") ||
        msg.includes("cannot steer") ||
        msg.includes("compact") ||
        msg.includes("review")
      ) {
        return { outcome: "promptRequired" };
      }
      throw err;
    }
  }
  async extMethod(method, params) {`,
    "codex steerSession method",
  );

  // 3. Register `_session/steering` on the ACP request router.
  out = replaceExactlyOnce(
    out,
    `.onRequest("authentication/status", emptyExtensionParamsParser, (ctx) => getAgent().extMethod("authentication/status", ctx.params))`,
    `.onRequest("_session/steering", emptyExtensionParamsParser, (ctx) => getAgent().steerSession(ctx.params)).onRequest("authentication/status", emptyExtensionParamsParser, (ctx) => getAgent().extMethod("authentication/status", ctx.params))`,
    "codex onRequest _session/steering",
  );

  return out;
}

export function patchClaudeAcp(source) {
  let out = source;

  // 1. Advertise `_meta.steering.supported = true` in `initialize()` response.
  out = replaceExactlyOnce(
    out,
    `      authMethods: [\n        ...terminalAuthMethods,\n        ...supportsGatewayAuth ? [gatewayAuthMethod, gatewayBedrockAuthMethod] : []\n      ]\n    };`,
    `      authMethods: [\n        ...terminalAuthMethods,\n        ...supportsGatewayAuth ? [gatewayAuthMethod, gatewayBedrockAuthMethod] : []\n      ],\n      _meta: { steering: { supported: true } }\n    };`,
    "claude initialize _meta",
  );

  // 2. Mirror compaction state onto `session.compactionInProgress` so steering defers during compaction.
  out = replaceExactlyOnce(
    out,
    `      compactionInProgress = false;\n      stopReason = "end_turn";`,
    `      compactionInProgress = false;\n      session.compactionInProgress = false;\n      stopReason = "end_turn";`,
    "claude reset compactionInProgress",
  );
  out = replaceExactlyOnce(
    out,
    `                  compactionInProgress = true;`,
    `                  compactionInProgress = true;\n                  session.compactionInProgress = true;`,
    "claude set compactionInProgress true",
  );
  out = replaceExactlyOnce(
    out,
    `                } else if (message.compact_result === "success" && compactionInProgress) {\n                  compactionInProgress = false;`,
    `                } else if (message.compact_result === "success" && compactionInProgress) {\n                  compactionInProgress = false;\n                  session.compactionInProgress = false;`,
    "claude set compactionInProgress false on success",
  );
  out = replaceExactlyOnce(
    out,
    `                } else if (message.compact_result === "failed" && compactionInProgress) {\n                  compactionInProgress = false;`,
    `                } else if (message.compact_result === "failed" && compactionInProgress) {\n                  compactionInProgress = false;\n                  session.compactionInProgress = false;`,
    "claude set compactionInProgress false on failed",
  );

  // 3. Add `steerSession(params)` to push mid-turn user input into the live Claude SDK input stream.
  out = replaceExactlyOnce(
    out,
    `  async prompt(params) {`,
    `  async steerSession(params) {
    const sessionId = typeof params?.sessionId === "string" ? params.sessionId : "";
    const promptBlocks = Array.isArray(params?.prompt) ? params.prompt : null;
    if (!sessionId || !promptBlocks) {
      throw RequestError.invalidParams("sessionId and prompt are required");
    }
    const session = this.sessions[sessionId];
    if (
      !session ||
      session.queryClosed ||
      !session.turnQueue?.length ||
      session.cancelled ||
      session.cancelController?.signal?.aborted ||
      session.compactionInProgress
    ) {
      return { outcome: "promptRequired" };
    }
    const userMessage = promptToClaude({ sessionId, prompt: promptBlocks });
    userMessage.uuid = randomUUID2();
    session.input.push(userMessage);
    return { outcome: "injected" };
  }
  async prompt(params) {`,
    "claude steerSession method",
  );

  // 4. Register `_session/steering` on the ACP request router.
  out = replaceExactlyOnce(
    out,
    `.onRequest(methods.agent.session.prompt, (ctx) => runPromptWithCancellation(agent2, ctx.params, ctx.signal))`,
    `.onRequest(methods.agent.session.prompt, (ctx) => runPromptWithCancellation(agent2, ctx.params, ctx.signal)).onRequest("_session/steering", { safeParse: (params) => ({ success: true, data: params ?? {} }), parse: (params) => params ?? {} }, (ctx) => agent2.steerSession(ctx.params))`,
    "claude onRequest _session/steering",
  );

  // Automatic compaction continues the same ACP message. End the status
  // paragraph here so the next assistant chunk starts on its own line.
  return replaceExactlyOnce(
    out,
    'content: { type: "text", text: "\\n\\nCompacting completed." }',
    'content: { type: "text", text: "\\n\\nCompacting completed.\\n\\n" }',
    "Claude compaction completion notice",
  );
}
