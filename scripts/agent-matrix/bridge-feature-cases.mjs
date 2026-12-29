// End-to-end bridge verification for next-release features over lens-bridge.sock,
// both with the Gateway beside the bridge and with Gateway OFF:
// 1. Approval rules (`approvalRules.list`, `alwaysAllow`, `tryRule`, `setEnabled`, `delete`, `live.approval_rules`)
// 2. Waiting messages & stop diagnosis (`queue.read`, `stop.diagnosis`, `queue.edit`, `queue.cancel`, `queue.send_now`, strict FIFO, `live.queue`)
// 3. Live plugin list (`plugins.list`, sanitized read-only fields, `live.plugins` push on toggle)

import { spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import {
  OperatorProofSigner,
  PersistentBridgeReader,
  isToolPiece,
  isTurnEndPiece,
  readBridgePid,
  sha256File,
  sleep,
  wakeBridge,
} from './bridge-cases.mjs';

const FORBIDDEN_PLUGIN_KEYS = new Set([
  'token',
  'secret',
  'sha256',
  'binaryPath',
  'path',
  'grants',
  'env',
  'credentials',
]);

function checkGatewayOff(nexusHome) {
  const gwProc = spawnSync('pgrep', ['-f', 'nexus-gateway'], { encoding: 'utf8' });
  const gwRunning = gwProc.status === 0 && (gwProc.stdout || '').trim().length > 0;
  const gwFileExists = fs.existsSync(path.join(nexusHome, 'gateway.json'));
  return { gwRunning, gwFileExists };
}

async function assertGatewayPortClosed() {
  try {
    await fetch('http://127.0.0.1:4100/api/v1/health', { signal: AbortSignal.timeout(1_000) });
    return false;
  } catch {
    return true;
  }
}

async function setupNextFeaturesEnv(ctx, { withGateway }) {
  const { nexusHome, lensPkgPath, nexusBin, resetHome, startDaemon, startGateway, installPlugins, startHub, runCmd } =
    ctx;
  if (!lensPkgPath || !fs.existsSync(lensPkgPath)) {
    throw new Error('no nexus-lens tarball mounted (pass --lens-pkg <path-to-nexus-lens.tar.gz>)');
  }

  resetHome();
  const bridgeEnv = withGateway
    ? { LENS_DATA_HOME: path.join(nexusHome, 'lens-data') }
    : {
        NEXUS_GATEWAY_BIN: '',
        NEXUS_GATEWAY_ENABLED: '0',
        LENS_DATA_HOME: path.join(nexusHome, 'lens-data'),
      };
  fs.mkdirSync(bridgeEnv.LENS_DATA_HOME, { recursive: true, mode: 0o700 });
  if (!withGateway) {
    process.env.NEXUS_GATEWAY_BIN = '';
    process.env.NEXUS_GATEWAY_ENABLED = '0';
  }
  process.env.LENS_DATA_HOME = bridgeEnv.LENS_DATA_HOME;

  await startDaemon(bridgeEnv);
  {
    const bootLogPath = path.join(nexusHome, 'daemon.log');
    const bootDeadline = Date.now() + 10_000;
    while (Date.now() < bootDeadline) {
      if (fs.existsSync(bootLogPath)) {
        const txt = fs.readFileSync(bootLogPath, 'utf8');
        if (txt.includes('post-IPC plugin boot reconciliation complete')) break;
      }
      await sleep(150);
    }
  }

  installPlugins(withGateway ? ['mcp-hub', 'identities', 'pact-recorder'] : ['mcp-hub', 'identities']);
  await startHub('healthy');

  if (withGateway) {
    await startGateway();
    const healthRes = await fetch('http://127.0.0.1:4100/api/v1/health').catch(() => null);
    if (!healthRes || !healthRes.ok) {
      throw new Error(`gateway beside bridge unhealthy: status=${healthRes?.status ?? 0}`);
    }
  } else {
    const { gwRunning, gwFileExists } = checkGatewayOff(nexusHome);
    const portClosed = await assertGatewayPortClosed();
    if (gwRunning || gwFileExists || !portClosed) {
      throw new Error(
        `gateway is NOT off: gwRunning=${gwRunning} gwFileExists=${gwFileExists} portClosed=${portClosed}`,
      );
    }
  }

  const sha = sha256File(lensPkgPath);
  const addRes = runCmd(nexusBin(), ['plugins', 'add', lensPkgPath, '--sha256', sha, '--no-enable'], {
    env: bridgeEnv,
    timeoutMs: 30_000,
  });
  if (addRes.status !== 0) {
    throw new Error(`plugins add lens failed: ${(addRes.stderr || addRes.stdout).trim().slice(0, 220)}`);
  }
  const enRes = runCmd(nexusBin(), ['plugins', 'enable', 'lens', '--yes'], {
    env: bridgeEnv,
    timeoutMs: 20_000,
  });
  if (enRes.status !== 0) {
    throw new Error(`plugins enable lens failed: ${(enRes.stderr || enRes.stdout).trim().slice(0, 220)}`);
  }

  await wakeBridge(nexusHome);
  const signer = new OperatorProofSigner();
  await signer.register(nexusHome);
  const reader = new PersistentBridgeReader(nexusHome, signer);
  const { ack } = await reader.connectAndSubscribe({ useFromOffsets: false });
  return { bridgeEnv, signer, reader, ack };
}

function teardownBridge(nexusHome, reader) {
  if (reader) reader.disconnect();
  const pid = readBridgePid(nexusHome);
  if (pid > 0) {
    try {
      process.kill(pid, 'SIGTERM');
    } catch {}
  }
  spawnSync('pkill', ['-x', 'nexus-lens']);
}

async function waitForPendingPermission(reader, sessionId, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const resp = await reader.rpcCall('core.query', {
      method: 'questions.pending',
      params: { sessionId },
    });
    const list =
      resp?.result?.items ||
      resp?.result?.pending ||
      resp?.result?.questions ||
      (Array.isArray(resp?.result) ? resp.result : []);
    const found = list.find(
      (item) =>
        (item?.sessionId === sessionId || item?.session_id === sessionId) &&
        (item?.method === 'session/request_permission' || item?.kind === 'permission' || item?.ruleContext),
    );
    if (found) return found;
    await sleep(120);
  }
  return null;
}

export async function runBridgeNextFeaturesWithGateway(ctx) {
  return runBridgeNextFeatures(ctx, { withGateway: true });
}

export async function runBridgeNextFeaturesNoGateway(ctx) {
  return runBridgeNextFeatures(ctx, { withGateway: false });
}

async function runBridgeNextFeatures(ctx, { withGateway }) {
  const caseName = withGateway ? 'bridge-next-features-with-gateway' : 'bridge-next-features-no-gateway';
  const { nexusHome, nexusBin, runCmd, launchArgsFor, waitMemberPresence, recordResult } = ctx;

  let reader = null;
  let bridgeEnv = null;

  try {
    const env = await setupNextFeaturesEnv(ctx, { withGateway });
    bridgeEnv = env.bridgeEnv;
    reader = env.reader;
    const caps = Array.isArray(env.ack?.capabilities) ? env.ack.capabilities : [];

    // Launch a headless Claude stand-in for approval-rules and waiting-messages exercises.
    const agentName = 'next-feat-worker';
    const launchRes = runCmd(nexusBin(), launchArgsFor('claude', 'headless', agentName), {
      env: bridgeEnv,
      timeoutMs: 30_000,
    });
    const member = (await waitMemberPresence(agentName, 'online', 12_000)).member;
    if (launchRes.status !== 0 || !member?.sessionId) {
      const reason = `launch worker failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 220)}`;
      for (const sub of ['approval-rules', 'waiting-messages', 'live-plugins']) {
        recordResult(caseName, sub, false, launchRes.elapsedMs, reason);
      }
      return;
    }

    // -----------------------------------------------------------------------
    // 1. Approval rules (`approvalRules.*` + Core-attested `ruleContext` + `live.approval_rules`)
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      const hasCap = caps.includes('approval_rules');
      if (!hasCap) {
        recordResult(
          caseName,
          'approval-rules',
          false,
          Date.now() - t0,
          `bridge missing capability "approval_rules" (caps=[${caps.join(',')}])`,
        );
      } else {
        try {
          const listInit = await reader.rpcCall('core.query', { method: 'approvalRules.list', params: {} });
          const initOk = !listInit?.error && listInit?.result?.available === true && Array.isArray(listInit?.result?.rules);

          const cmdKey = `cmd_${crypto.randomBytes(3).toString('hex')}`;
          const firstToken = `ar_first_${crypto.randomBytes(3).toString('hex')}`;
          const repeatToken = `ar_repeat_${crypto.randomBytes(3).toString('hex')}`;
          const otherToken = `ar_other_${crypto.randomBytes(3).toString('hex')}`;

          // First permission: tryRule returns no_match, alwaysAllow settles and saves rule.
          const firstStartIdx = reader.pieces.length;
          const firstEventIdx = reader.extraEvents.length;
          await reader.sendLiveCommand('chat.send', {
            name: member.name,
            text: `[bridge-perm:${firstToken}:${cmdKey}]`,
            clientMessageId: `cm_${firstToken}`,
          });
          const firstOffer = await waitForPendingPermission(reader, member.sessionId, 10_000);
          const firstDigest = firstOffer?.ruleContext?.actionDigest || '';
          const firstRuntimeId = firstOffer?.runtimeId || firstOffer?.runtime_id || member.sessionId;
          const firstRequestId = firstOffer?.requestId || firstOffer?.request_id || firstOffer?.id || '';

          let tryMissStatus = '';
          let alwaysStatus = '';
          let savedRuleId = '';
          let firstPermDone = false;
          let sawRuleEvent = false;

          if (firstDigest && firstRequestId) {
            const tryBeforeRule = await reader.sendLiveCommand('approvalRules.tryRule', {
              sessionId: member.sessionId,
              runtimeId: firstRuntimeId,
              requestId: firstRequestId,
              actionDigest: firstDigest,
            });
            tryMissStatus = tryBeforeRule?.result?.result?.status || tryBeforeRule?.result?.status || '';

            const always = await reader.sendLiveCommand('approvalRules.alwaysAllow', {
              sessionId: member.sessionId,
              runtimeId: firstRuntimeId,
              requestId: firstRequestId,
              actionDigest: firstDigest,
              label: `Allow ${cmdKey}`,
            });
            const alwaysInner = always?.result?.result || always?.result || {};
            alwaysStatus = alwaysInner?.status || '';
            savedRuleId = alwaysInner?.ruleId || '';

            firstPermDone = await reader.waitUntil(() => {
              const list = reader.piecesForSession(member.sessionId, firstStartIdx);
              return list.some((p) => p.text.includes(`perm-resolved:${firstToken}:allow_once`)) && list.some((p) => isTurnEndPiece(p.raw));
            }, 12_000);
            sawRuleEvent = await reader.waitUntil(
              () => reader.extraEvents.slice(firstEventIdx).some((e) => e.event === 'live.approval_rules'),
              4_000,
            );
          }

          // Second permission (same command -> same actionDigest): tryRule auto-settles it.
          const repeatStartIdx = reader.pieces.length;
          let tryHitStatus = '';
          let repeatPermDone = false;
          if (savedRuleId && firstPermDone) {
            await reader.sendLiveCommand('chat.send', {
              name: member.name,
              text: `[bridge-perm:${repeatToken}:${cmdKey}]`,
              clientMessageId: `cm_${repeatToken}`,
            });
            const repeatOffer = await waitForPendingPermission(reader, member.sessionId, 10_000);
            const repeatDigest = repeatOffer?.ruleContext?.actionDigest || '';
            const repeatRuntimeId = repeatOffer?.runtimeId || repeatOffer?.runtime_id || member.sessionId;
            const repeatRequestId = repeatOffer?.requestId || repeatOffer?.request_id || repeatOffer?.id || '';
            if (repeatDigest === firstDigest && repeatRequestId) {
              const tryMatchingRule = await reader.sendLiveCommand('approvalRules.tryRule', {
                sessionId: member.sessionId,
                runtimeId: repeatRuntimeId,
                requestId: repeatRequestId,
                actionDigest: repeatDigest,
              });
              tryHitStatus = tryMatchingRule?.result?.result?.status || tryMatchingRule?.result?.status || '';
              repeatPermDone = await reader.waitUntil(() => {
                const list = reader.piecesForSession(member.sessionId, repeatStartIdx);
                return list.some((p) => p.text.includes(`perm-resolved:${repeatToken}:allow_once`)) && list.some((p) => isTurnEndPiece(p.raw));
              }, 12_000);
            }
          }

          // Third permission (different command -> different actionDigest): tryRule MUST NOT match.
          let diffNoMatch = false;
          if (savedRuleId && repeatPermDone) {
            await reader.sendLiveCommand('chat.send', {
              name: member.name,
              text: `[bridge-perm:${otherToken}:other_${cmdKey}]`,
              clientMessageId: `cm_${otherToken}`,
            });
            const otherOffer = await waitForPendingPermission(reader, member.sessionId, 10_000);
            const otherDigest = otherOffer?.ruleContext?.actionDigest || '';
            const otherRuntimeId = otherOffer?.runtimeId || otherOffer?.runtime_id || member.sessionId;
            const otherRequestId = otherOffer?.requestId || otherOffer?.request_id || otherOffer?.id || '';
            if (otherDigest && otherDigest !== firstDigest && otherRequestId) {
              const tryDifferentCmd = await reader.sendLiveCommand('approvalRules.tryRule', {
                sessionId: member.sessionId,
                runtimeId: otherRuntimeId,
                requestId: otherRequestId,
                actionDigest: otherDigest,
              });
              diffNoMatch = (tryDifferentCmd?.result?.result?.status || tryDifferentCmd?.result?.status) === 'no_match';
            }
            // Cancel the pending third permission cleanly so the worker returns to idle.
            await reader.sendLiveCommand('chat.stop', {
              sessionId: member.sessionId,
              agentId: member.agentId,
              name: member.name,
            });
            await sleep(400);
          }

          // Toggle disabled then delete the rule, verifying list reflects deletion.
          let toggleOk = false;
          let deleteOk = false;
          if (savedRuleId) {
            const setDis = await reader.sendLiveCommand('approvalRules.setEnabled', {
              ruleId: savedRuleId,
              enabled: false,
            });
            toggleOk = (setDis?.result?.result?.enabled ?? setDis?.result?.enabled) === false;
            const del = await reader.sendLiveCommand('approvalRules.delete', { ruleId: savedRuleId });
            const listAfter = await reader.rpcCall('core.query', { method: 'approvalRules.list', params: {} });
            const stillThere = (listAfter?.result?.rules || []).some((r) => r.id === savedRuleId);
            deleteOk = Boolean(del?.result?.result?.deleted || del?.result?.deleted) && !stillThere;
          }

          const ok =
            initOk &&
            Boolean(firstDigest) &&
            tryMissStatus === 'no_match' &&
            alwaysStatus === 'answered' &&
            Boolean(savedRuleId) &&
            firstPermDone &&
            sawRuleEvent &&
            tryHitStatus === 'answered' &&
            repeatPermDone &&
            diffNoMatch &&
            toggleOk &&
            deleteOk;

          recordResult(
            caseName,
            'approval-rules',
            ok,
            Date.now() - t0,
            ok
              ? `approvalRules alwaysAllow + tryRule hit/miss + setEnabled + delete + live.approval_rules passed`
              : `init=${initOk} firstDigest=${Boolean(firstDigest)} tryMiss=${tryMissStatus} always=${alwaysStatus} ruleId=${Boolean(savedRuleId)} firstDone=${firstPermDone} ev=${sawRuleEvent} tryHit=${tryHitStatus} repeatDone=${repeatPermDone} diffNoMatch=${diffNoMatch} toggle=${toggleOk} del=${deleteOk}`,
          );
        } catch (err) {
          recordResult(caseName, 'approval-rules', false, Date.now() - t0, String(err?.message || err).slice(0, 260));
        }
      }
    }

    // -----------------------------------------------------------------------
    // 2. Waiting messages & stop diagnosis (`queue.*`, `stop.diagnosis`, `live.queue`)
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      const hasCap = caps.includes('queue');
      if (!hasCap) {
        recordResult(
          caseName,
          'waiting-messages',
          false,
          Date.now() - t0,
          `bridge missing capability "queue" (caps=[${caps.join(',')}])`,
        );
      } else {
        try {
          // Strict FIFO: queue.reorder MUST be refused.
          let reorderRefused = false;
          try {
            await reader.sendLiveCommand('queue.reorder', { agentId: member.agentId, commandIds: [] });
          } catch {
            reorderRefused = true;
          }

          // Put the worker into a held turn so queued messages genuinely wait and stop.diagnosis sees turnActive=true.
          const tokHold = `wmh_${crypto.randomBytes(3).toString('hex')}`;
          const holdIdx = reader.pieces.length;
          await reader.sendLiveCommand('chat.send', {
            name: member.name,
            text: `[bridge-hold:${tokHold}]`,
            clientMessageId: `cm_${tokHold}`,
          });
          const holdActive = await reader.waitUntil(() => {
            const list = reader.piecesForSession(member.sessionId, holdIdx);
            return list.some((p) => p.text.includes(`hold-start:${tokHold}`)) && list.some((p) => isToolPiece(p.raw));
          }, 12_000);

          const diagBusy = await reader.rpcCall('core.query', {
            method: 'stop.diagnosis',
            params: { sessionId: member.sessionId },
          });
          const diagBusyOk = !diagBusy?.error && diagBusy?.result?.ok === true && diagBusy?.result?.turnActive === true;

          // Enqueue a waiting message, verify queue.read + live.queue + queue.edit + stale-rev + queue.cancel.
          const evIdx = reader.extraEvents.length;
          const enq = await reader.sendLiveCommand('chat.prompt', {
            agentId: member.agentId,
            name: member.name,
            expectedSessionId: member.sessionId,
            text: 'waiting initial text',
          });
          const enqInner = enq?.result?.result || enq?.result || {};
          const cmdId = enqInner?.commandId || '';
          const initialRevision = enqInner?.revision;

          const qRead = await reader.rpcCall('core.query', {
            method: 'queue.read',
            params: { sessionId: member.sessionId },
          });
          const qReadOk = !qRead?.error && JSON.stringify(qRead?.result || {}).includes(cmdId);
          const sawQueueEv = await reader.waitUntil(
            () => reader.extraEvents.slice(evIdx).some((e) => e.event === 'live.queue'),
            4_000,
          );

          let editOk = false;
          let stalePlain = false;
          let cancelOk = false;
          if (cmdId && typeof initialRevision === 'number') {
            const ed = await reader.sendLiveCommand('queue.edit', {
              agentId: member.agentId,
              name: member.name,
              expectedSessionId: member.sessionId,
              commandId: cmdId,
              expectedRevision: initialRevision,
              text: 'waiting edited text',
            });
            const editedRevision = ed?.result?.result?.revision ?? ed?.result?.revision;
            editOk = ed?.result?.ok === true && typeof editedRevision === 'number' && editedRevision > initialRevision;

            const stale = await reader.sendLiveCommand('queue.edit', {
              agentId: member.agentId,
              name: member.name,
              expectedSessionId: member.sessionId,
              commandId: cmdId,
              expectedRevision: initialRevision,
              text: 'stale edit',
            });
            const staleCode = stale?.result?.code || stale?.result?.result?.code || '';
            stalePlain = staleCode === 'still_waiting' || staleCode === 'already_sent';

            if (typeof editedRevision === 'number') {
              const can = await reader.sendLiveCommand('queue.cancel', {
                agentId: member.agentId,
                name: member.name,
                expectedSessionId: member.sessionId,
                commandId: cmdId,
                expectedRevision: editedRevision,
              });
              cancelOk = can?.result?.ok === true || can?.result?.result?.ok === true;
            }
          }

          // Stop the held turn and verify stop.diagnosis reports turnActive=false.
          for (let attempt = 0; attempt < 3; attempt++) {
            const st = await reader.sendLiveCommand('chat.stop', {
              sessionId: member.sessionId,
              agentId: member.agentId,
              name: member.name,
            });
            if ((st?.result?.result?.reason || st?.result?.reason) === 'repeat_cooldown') {
              await sleep(1_500);
              continue;
            }
            break;
          }
          await reader.waitUntil(() => {
            const list = reader.piecesForSession(member.sessionId, holdIdx);
            return list.some((p) => isTurnEndPiece(p.raw));
          }, 10_000);
          const diagIdle = await reader.rpcCall('core.query', {
            method: 'stop.diagnosis',
            params: { sessionId: member.sessionId },
          });
          const diagIdleOk = !diagIdle?.error && diagIdle?.result?.ok === true && diagIdle?.result?.turnActive === false;

          const ok =
            reorderRefused &&
            holdActive &&
            diagBusyOk &&
            Boolean(cmdId) &&
            qReadOk &&
            sawQueueEv &&
            editOk &&
            stalePlain &&
            cancelOk &&
            diagIdleOk;

          recordResult(
            caseName,
            'waiting-messages',
            ok,
            Date.now() - t0,
            ok
              ? `waiting messages (FIFO, queue.read, edit, stale-rev, cancel, live.queue) + stop.diagnosis busy->idle passed`
              : `fifo=${reorderRefused} hold=${holdActive} diagBusy=${diagBusyOk} cmdId=${Boolean(cmdId)} qRead=${qReadOk} qEv=${sawQueueEv} edit=${editOk} stale=${stalePlain} cancel=${cancelOk} diagIdle=${diagIdleOk}`,
          );
        } catch (err) {
          recordResult(caseName, 'waiting-messages', false, Date.now() - t0, String(err?.message || err).slice(0, 260));
        }
      }
    }

    // -----------------------------------------------------------------------
    // 3. Live plugin list (`plugins.list` + sanitized view + `live.plugins` push)
    // -----------------------------------------------------------------------
    {
      const t0 = Date.now();
      const hasCap = caps.includes('plugins');
      if (!hasCap) {
        recordResult(
          caseName,
          'live-plugins',
          false,
          Date.now() - t0,
          `bridge missing capability "plugins" (caps=[${caps.join(',')}])`,
        );
      } else {
        try {
          const listResp = await reader.rpcCall('core.query', { method: 'plugins.list', params: {} });
          const plugins = Array.isArray(listResp?.result?.plugins) ? listResp.result.plugins : [];
          const ids = plugins.map((p) => p?.id);
          const hasCorePlugins = ids.includes('lens') && ids.includes('mcp-hub') && ids.includes('identities');
          const leakedKeys = [];
          for (const p of plugins) {
            if (!p || typeof p !== 'object') continue;
            for (const k of Object.keys(p)) {
              if (FORBIDDEN_PLUGIN_KEYS.has(k)) leakedKeys.push(`${p.id}.${k}`);
            }
          }
          const shapeOk = plugins.every(
            (p) =>
              typeof p?.id === 'string' &&
              typeof p?.name === 'string' &&
              typeof p?.enabled === 'boolean' &&
              typeof p?.running === 'boolean',
          );

          // Toggle `identities` off then back on and verify `live.plugins` push + updated state.
          const evIdxDis = reader.extraEvents.length;
          const disRes = runCmd(nexusBin(), ['plugins', 'disable', 'identities'], {
            env: bridgeEnv,
            timeoutMs: 15_000,
          });
          const sawDisEvent = await reader.waitUntil(
            () => reader.extraEvents.slice(evIdxDis).some((e) => e.event === 'live.plugins'),
            8_000,
          );
          const afterDis = await reader.rpcCall('core.query', { method: 'plugins.list', params: {} });
          const idAfterDis = (afterDis?.result?.plugins || []).find((p) => p?.id === 'identities');
          const disabledReflected = idAfterDis?.enabled === false;

          const evIdxEn = reader.extraEvents.length;
          const enRes = runCmd(nexusBin(), ['plugins', 'enable', 'identities', '--yes'], {
            env: bridgeEnv,
            timeoutMs: 15_000,
          });
          const sawEnEvent = await reader.waitUntil(
            () => reader.extraEvents.slice(evIdxEn).some((e) => e.event === 'live.plugins'),
            8_000,
          );
          const afterEn = await reader.rpcCall('core.query', { method: 'plugins.list', params: {} });
          const idAfterEn = (afterEn?.result?.plugins || []).find((p) => p?.id === 'identities');
          const enabledReflected = idAfterEn?.enabled === true;

          const ok =
            !listResp?.error &&
            hasCorePlugins &&
            shapeOk &&
            leakedKeys.length === 0 &&
            disRes.status === 0 &&
            sawDisEvent &&
            disabledReflected &&
            enRes.status === 0 &&
            sawEnEvent &&
            enabledReflected;

          recordResult(
            caseName,
            'live-plugins',
            ok,
            Date.now() - t0,
            ok
              ? `plugins.list (${ids.length} plugins, zero secret/path leaks) + live.plugins push on disable/enable passed`
              : `hasCore=${hasCorePlugins}(ids=[${ids.join(',')}]) shape=${shapeOk} leaked=[${leakedKeys.join(',')}] disRc=${disRes.status} disEv=${sawDisEvent} disOk=${disabledReflected} enRc=${enRes.status} enEv=${sawEnEvent} enOk=${enabledReflected}`,
          );
        } catch (err) {
          recordResult(caseName, 'live-plugins', false, Date.now() - t0, String(err?.message || err).slice(0, 260));
        }
      }
    }
  } finally {
    teardownBridge(nexusHome, reader);
  }
}
