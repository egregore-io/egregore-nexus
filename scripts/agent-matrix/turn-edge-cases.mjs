// Bridge turn-edge verification across all four harnesses (agy, claude, codex, opencode),
// both with the Gateway beside the bridge and with Gateway OFF:
// 1. Self-started answer (unsolicited assistant turn with no user prompt)
// 2. Message sent in mid-answer while an earlier turn is still streaming
// 3. Stop followed immediately by a new message (no race closing the new turn)
// 4. Close and reopen reader after Stop (no stuck open turn, prior turn intact, clean follow-up)
// Plus headed Stop verification across all four terminal/headed harnesses.

import { spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import {
  FramedSocketClient,
  OperatorProofSigner,
  PersistentBridgeReader,
  isToolPiece,
  isTurnEndPiece,
  readBridgePid,
  sha256File,
  sleep,
  verifyMarkersExactOnce,
  wakeBridge,
} from './bridge-cases.mjs';

const ALL_HARNESSES = ['agy', 'claude', 'codex', 'opencode'];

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

async function setupBridgeEnvironment(ctx, { caseName, withGateway }) {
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
  await reader.connectAndSubscribe({ useFromOffsets: false });
  return { bridgeEnv, signer, reader };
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

async function queryBridgeHistoryText(reader, member) {
  try {
    const resp = await reader.rpcCall(
      'core.query',
      {
        method: 'session.history',
        params: { sessionId: member.sessionId, agentId: member.agentId, limit: 50 },
      },
      10_000,
    );
    if (resp?.error) return { ok: false, text: '', error: JSON.stringify(resp.error) };
    return { ok: true, text: JSON.stringify(resp?.result ?? {}) };
  } catch (err) {
    return { ok: false, text: '', error: String(err?.message || err) };
  }
}

function hasTurnEndAfterMarker(pieces, marker) {
  let markerIdx = -1;
  for (let i = 0; i < pieces.length; i++) {
    if (pieces[i].text.includes(marker)) markerIdx = i;
  }
  if (markerIdx < 0) return false;
  for (let i = markerIdx; i < pieces.length; i++) {
    if (isTurnEndPiece(pieces[i].raw)) return true;
  }
  return false;
}

export async function runBridgeTurnEdgesWithGateway(ctx) {
  return runBridgeTurnEdges(ctx, { withGateway: true });
}

export async function runBridgeTurnEdgesNoGateway(ctx) {
  return runBridgeTurnEdges(ctx, { withGateway: false });
}

async function runBridgeTurnEdges(ctx, { withGateway }) {
  const caseName = withGateway ? 'bridge-turn-edges-with-gateway' : 'bridge-turn-edges-no-gateway';
  const { nexusHome, nexusBin, runCmd, launchArgsFor, waitMemberPresence, readJournalSince, recordResult } = ctx;

  let reader = null;
  let signer = null;
  let bridgeEnv = null;

  try {
    const env = await setupBridgeEnvironment(ctx, { caseName, withGateway });
    bridgeEnv = env.bridgeEnv;
    signer = env.signer;
    reader = env.reader;

    for (const harness of ALL_HARNESSES) {
      const agentName = `edge-${harness}-hl`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, 'headless', agentName), {
        env: bridgeEnv,
        timeoutMs: 30_000,
      });
      const member = (await waitMemberPresence(agentName, 'online', 12_000)).member;
      if (launchRes.status !== 0 || !member?.sessionId) {
        const reason = `launch ${harness} failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 220)}`;
        for (const sub of ['self-started-answer', 'mid-answer-message', 'stop-then-new-message', 'reopen-after-stop']) {
          recordResult(caseName, `${harness}:${sub}`, false, launchRes.elapsedMs, reason);
        }
        continue;
      }

      // ---------------------------------------------------------------------
      // Scenario A: An answer the agent starts by itself (unsolicited turn)
      // ---------------------------------------------------------------------
      {
        const t0 = Date.now();
        const tok = `self_${harness}_${crypto.randomBytes(3).toString('hex')}`;
        const startIdx = reader.pieces.length;
        const dupWalBefore = reader.duplicateWalOffsets.length;
        const dupStreamBefore = reader.duplicateStreamKeys.length;
        const selfMarkers = [
          `self-piece-1:${tok}`,
          `self-piece-2:${tok}`,
          `self-piece-3:${tok}`,
          `self-answer:${tok}`,
        ];

        await reader.sendLiveCommand('chat.send', {
          name: member.name,
          text: `[bridge-self-start:${tok}]`,
          clientMessageId: `cm_${tok}`,
        });

        const gotLive = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, startIdx);
          return (
            list.some((p) => p.text.includes(`self-trigger-ack:${tok}`)) &&
            list.some((p) => p.text.includes(`self-answer:${tok}`))
          );
        }, 15_000);

        // Give idle close / recording a brief window to flush before reopening cleanly.
        await sleep(900);
        const livePieces = reader.piecesForSession(member.sessionId, startIdx);
        const liveCheck = verifyMarkersExactOnce(livePieces, [`self-trigger-ack:${tok}`, ...selfMarkers]);

        // Verify persistence: a fresh reader with zero offsets MUST see every self-started piece
        // in either `session.history` OR WAL replay (never silently vanished).
        const probeReader = new PersistentBridgeReader(nexusHome, signer);
        let histText = '';
        let replayText = '';
        try {
          await probeReader.connectAndSubscribe({ useFromOffsets: false });
          const replayPieces = probeReader.piecesForSession(member.sessionId, 0);
          replayText = replayPieces.map((p) => p.text).join('\n');
          const hist = await queryBridgeHistoryText(probeReader, member);
          histText = hist.text;
        } finally {
          probeReader.disconnect();
        }
        const durableCombined = `${histText}\n${replayText}`;
        const missingDurable = selfMarkers.filter((m) => !durableCombined.includes(m));
        const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
        const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;

        const ok =
          gotLive &&
          liveCheck.missing.length === 0 &&
          liveCheck.duplicates.length === 0 &&
          missingDurable.length === 0 &&
          newWalDups === 0 &&
          newStreamDups === 0;

        recordResult(
          caseName,
          `${harness}:self-started-answer`,
          ok,
          Date.now() - t0,
          ok
            ? `unsolicited self-started answer arrived live and survived fresh reopen (0 missing, 0 duplicates)`
            : `gotLive=${gotLive} liveMiss=[${liveCheck.missing.join(',')}] liveDup=[${liveCheck.duplicates.join(',')}] missingDurable=[${missingDurable.join(',')}] walDups=${newWalDups} streamDups=${newStreamDups}`,
        );
      }

      // ---------------------------------------------------------------------
      // Scenario B: A message sent while an earlier answer is still streaming
      // ---------------------------------------------------------------------
      {
        const t0 = Date.now();
        const tokA = `mida_${harness}_${crypto.randomBytes(3).toString('hex')}`;
        const tokB = `midb_${harness}_${crypto.randomBytes(3).toString('hex')}`;
        const startIdx = reader.pieces.length;
        const dupWalBefore = reader.duplicateWalOffsets.length;
        const dupStreamBefore = reader.duplicateStreamKeys.length;
        const markersA = [
          `piece-1:${tokA}`,
          `piece-2:${tokA}`,
          `piece-3:${tokA}`,
          `piece-4:${tokA}`,
          `piece-5:${tokA}`,
          `piece-6:${tokA}`,
          `answer:${tokA}`,
        ];
        const markersB = [`live-chunk-a:${tokB}`, `live-chunk-b:${tokB}`, `answer:${tokB}`];

        await reader.sendLiveCommand('chat.send', {
          name: member.name,
          text: `[bridge-paced:6:220:${tokA}]`,
          clientMessageId: `cm_${tokA}`,
        });

        const sawMidStream = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, startIdx);
          return list.some((p) => p.text.includes(`piece-1:${tokA}`));
        }, 12_000);

        let sendBStatus = null;
        if (sawMidStream) {
          const sendB = await reader.sendLiveCommand('chat.send', {
            name: member.name,
            text: `[bridge-stream-tool:${tokB}]`,
            clientMessageId: `cm_${tokB}`,
          });
          sendBStatus = await reader.waitCommandDone(sendB.callId, 15_000);
        }

        const gotBoth = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, startIdx);
          return list.some((p) => p.text.includes(`answer:${tokA}`)) && hasTurnEndAfterMarker(list, `answer:${tokB}`);
        }, 20_000);

        const list = reader.piecesForSession(member.sessionId, startIdx);
        const checkA = verifyMarkersExactOnce(list, markersA);
        const checkB = verifyMarkersExactOnce(list, markersB);
        const sawToolB = list.some((p) => JSON.stringify(p.raw).includes(`tool-out:${tokB}`));
        const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
        const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;

        const ok =
          sawMidStream &&
          sendBStatus?.status === 'done' &&
          gotBoth &&
          checkA.missing.length === 0 &&
          checkA.duplicates.length === 0 &&
          checkB.missing.length === 0 &&
          checkB.duplicates.length === 0 &&
          sawToolB &&
          newWalDups === 0 &&
          newStreamDups === 0;

        recordResult(
          caseName,
          `${harness}:mid-answer-message`,
          ok,
          Date.now() - t0,
          ok
            ? `message sent mid-answer queued/delivered cleanly; both turns finished exact-once (0 missing, 0 duplicates)`
            : `midStream=${sawMidStream} cmdB=${sendBStatus?.status} gotBoth=${gotBoth} missA=[${checkA.missing.join(',')}] dupA=[${checkA.duplicates.join(',')}] missB=[${checkB.missing.join(',')}] dupB=[${checkB.duplicates.join(',')}] toolB=${sawToolB} walDups=${newWalDups} streamDups=${newStreamDups}`,
        );
      }

      // ---------------------------------------------------------------------
      // Scenario C: Stop and immediately send a new message (no late-end race)
      // ---------------------------------------------------------------------
      const tokNext = `immn_${harness}_${crypto.randomBytes(3).toString('hex')}`;
      {
        const t0 = Date.now();
        const tokHold = `immh_${harness}_${crypto.randomBytes(3).toString('hex')}`;
        const startIdx = reader.pieces.length;
        const dupWalBefore = reader.duplicateWalOffsets.length;
        const dupStreamBefore = reader.duplicateStreamKeys.length;
        const markersNext = [`live-chunk-a:${tokNext}`, `live-chunk-b:${tokNext}`, `answer:${tokNext}`];

        await reader.sendLiveCommand('chat.send', {
          name: member.name,
          text: `[bridge-hold:${tokHold}]`,
          clientMessageId: `cm_${tokHold}`,
        });

        const holdActive = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, startIdx);
          return list.some((p) => p.text.includes(`hold-start:${tokHold}`)) && list.some((p) => isToolPiece(p.raw));
        }, 12_000);

        let stopErr = '';
        let nextCmdStatus = null;
        if (holdActive) {
          // Dispatch chat.stop and IMMEDIATELY dispatch the new message without waiting for turn_end.
          const stopPromise = reader.sendLiveCommand('chat.stop', {
            sessionId: member.sessionId,
            agentId: member.agentId,
            name: member.name,
          });
          const nextPromise = reader.sendLiveCommand('chat.send', {
            name: member.name,
            text: `[bridge-stream-tool:${tokNext}]`,
            clientMessageId: `cm_${tokNext}`,
          });
          const [stopResp, nextResp] = await Promise.all([stopPromise, nextPromise]);
          if (stopResp?.error) stopErr = JSON.stringify(stopResp.error);
          nextCmdStatus = await reader.waitCommandDone(nextResp.callId, 15_000);
        }

        const gotNext = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, startIdx);
          return hasTurnEndAfterMarker(list, `answer:${tokNext}`);
        }, 20_000);

        await sleep(300);
        const list = reader.piecesForSession(member.sessionId, startIdx);
        const holdCompletedAnyway = list.some((p) => p.text.includes(`hold-done:${tokHold}`));
        const checkNext = verifyMarkersExactOnce(list, markersNext);
        const sawToolNext = list.some((p) => JSON.stringify(p.raw).includes(`tool-out:${tokNext}`));
        const newWalDups = reader.duplicateWalOffsets.length - dupWalBefore;
        const newStreamDups = reader.duplicateStreamKeys.length - dupStreamBefore;

        const ok =
          holdActive &&
          !stopErr &&
          nextCmdStatus?.status === 'done' &&
          gotNext &&
          !holdCompletedAnyway &&
          checkNext.missing.length === 0 &&
          checkNext.duplicates.length === 0 &&
          sawToolNext &&
          newWalDups === 0 &&
          newStreamDups === 0;

        recordResult(
          caseName,
          `${harness}:stop-then-new-message`,
          ok,
          Date.now() - t0,
          ok
            ? `stop + immediate new message settled cleanly; held turn cancelled and follow-up finished exact-once`
            : `holdActive=${holdActive} stopErr=${stopErr || 'none'} nextCmd=${nextCmdStatus?.status} gotNext=${gotNext} holdDone=${holdCompletedAnyway} miss=[${checkNext.missing.join(',')}] dup=[${checkNext.duplicates.join(',')}] tool=${sawToolNext} walDups=${newWalDups} streamDups=${newStreamDups}`,
        );
      }

      // ---------------------------------------------------------------------
      // Scenario D: Close and reopen reader from scratch after Stop
      // ---------------------------------------------------------------------
      {
        const t0 = Date.now();
        const tokStop = `reops_${harness}_${crypto.randomBytes(3).toString('hex')}`;
        const tokAfter = `reopa_${harness}_${crypto.randomBytes(3).toString('hex')}`;
        const stopIdx = reader.pieces.length;
        const journalStart = Date.now();

        await reader.sendLiveCommand('chat.send', {
          name: member.name,
          text: `[bridge-hold:${tokStop}]`,
          clientMessageId: `cm_${tokStop}`,
        });

        const holdActive = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, stopIdx);
          return list.some((p) => p.text.includes(`hold-start:${tokStop}`)) && list.some((p) => isToolPiece(p.raw));
        }, 12_000);

        let stopResp = null;
        let stopSettled = false;
        let sawEnd = false;
        let sawCancel = false;
        if (holdActive) {
          for (let attempt = 0; attempt < 3; attempt++) {
            stopResp = await reader.sendLiveCommand('chat.stop', {
              sessionId: member.sessionId,
              agentId: member.agentId,
              name: member.name,
            });
            const reason = stopResp?.result?.result?.reason || stopResp?.result?.reason || '';
            if (reason === 'repeat_cooldown') {
              await sleep(1_500);
              continue;
            }
            break;
          }
          stopSettled = await reader.waitUntil(() => {
            const list = reader.piecesForSession(member.sessionId, stopIdx);
            sawEnd = list.some((p) => isTurnEndPiece(p.raw));
            sawCancel = readJournalSince(journalStart).some(
              (e) => e.harness === harness && (e.event === 'cancelled' || e.event === 'interrupted'),
            );
            return sawEnd && sawCancel;
          }, 12_000);
        }

        // Completely close and recreate the reader with zero carried offsets (simulating Lens close + reopen).
        reader.disconnect();
        await sleep(350);
        reader = new PersistentBridgeReader(nexusHome, signer);
        const reconn = await reader.connectAndSubscribe({ useFromOffsets: false });
        const openTurns = Array.isArray(reconn.sub?.snapshot?.data?.openTurns)
          ? reconn.sub.snapshot.data.openTurns
          : [];
        const stuckOpen = openTurns.some(
          (ot) => (ot?.sessionId || ot?.session_id) === member.sessionId,
        );

        const replayPieces = reader.piecesForSession(member.sessionId, 0);
        const replayText = replayPieces.map((p) => p.text).join('\n');
        const hist = await queryBridgeHistoryText(reader, member);
        const combined = `${hist.text}\n${replayText}`;
        const seesPriorFinished = combined.includes(`answer:${tokNext}`);
        const holdDoneAbsent = !combined.includes(`hold-done:${tokStop}`);
        const reopenWalDups = reader.duplicateWalOffsets.length;

        // Fresh turn after reopening must succeed cleanly.
        const postIdx = reader.pieces.length;
        const postSend = await reader.sendLiveCommand('chat.send', {
          name: member.name,
          text: `[bridge-stream-tool:${tokAfter}]`,
          clientMessageId: `cm_${tokAfter}`,
        });
        const postCmdStatus = await reader.waitCommandDone(postSend.callId, 10_000);
        const gotPost = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, postIdx);
          return hasTurnEndAfterMarker(list, `answer:${tokAfter}`);
        }, 15_000);
        const postPieces = reader.piecesForSession(member.sessionId, postIdx);
        const postCheck = verifyMarkersExactOnce(postPieces, [
          `live-chunk-a:${tokAfter}`,
          `live-chunk-b:${tokAfter}`,
          `answer:${tokAfter}`,
        ]);
        const jEv = readJournalSince(journalStart)
          .filter((e) => e.harness === harness)
          .map((e) => e.event)
          .join(',');

        const ok =
          holdActive &&
          stopSettled &&
          !stuckOpen &&
          seesPriorFinished &&
          holdDoneAbsent &&
          reopenWalDups === 0 &&
          gotPost &&
          postCheck.missing.length === 0 &&
          postCheck.duplicates.length === 0;

        recordResult(
          caseName,
          `${harness}:reopen-after-stop`,
          ok,
          Date.now() - t0,
          ok
            ? `reopened reader cleanly after stop (no stuck openTurn, prior turn preserved, follow-up exact-once)`
            : `holdActive=${holdActive} stopResp=${JSON.stringify(stopResp?.result || stopResp?.error || null)} sawEnd=${sawEnd} sawCancel=${sawCancel} stuckOpen=${stuckOpen} seesPrior=${seesPriorFinished} holdDoneAbsent=${holdDoneAbsent} reopenWalDups=${reopenWalDups} postCmd=${postCmdStatus?.status} gotPost=${gotPost} postMiss=[${postCheck.missing.join(',')}] journal=[${jEv}]`,
        );
      }
    }
  } finally {
    teardownBridge(nexusHome, reader);
  }
}

export async function runHeadedStopAllHarnesses(ctx) {
  const caseName = 'headed-stop-all-harnesses';
  const { nexusHome, nexusBin, runCmd, launchArgsFor, waitMemberPresence, readJournalSince, recordResult } = ctx;

  let reader = null;
  let bridgeEnv = null;

  try {
    const env = await setupBridgeEnvironment(ctx, { caseName, withGateway: true });
    bridgeEnv = env.bridgeEnv;
    reader = env.reader;

    for (const harness of ALL_HARNESSES) {
      const t0 = Date.now();
      const agentName = `stop-${harness}-hd`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, 'headed', agentName), {
        env: bridgeEnv,
        timeoutMs: 30_000,
      });
      const member = (await waitMemberPresence(agentName, 'online', 15_000)).member;
      if (launchRes.status !== 0 || !member?.sessionId) {
        recordResult(
          caseName,
          `${harness}:stop-and-followup`,
          false,
          launchRes.elapsedMs,
          `failed to launch headed ${harness}: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 220)}`,
        );
        continue;
      }
      await sleep(700);

      const tokHold = `hdh_${harness}_${crypto.randomBytes(3).toString('hex')}`;
      const tokNext = `hdn_${harness}_${crypto.randomBytes(3).toString('hex')}`;
      const startIdx = reader.pieces.length;
      const journalStart = Date.now();

      await reader.sendLiveCommand('chat.send', {
        name: member.name,
        text: `[bridge-hold:${tokHold}]`,
        clientMessageId: `cm_${tokHold}`,
      });

      const holdActive = await reader.waitUntil(() => {
        const list = reader.piecesForSession(member.sessionId, startIdx);
        if (harness === 'codex') {
          return list.some((p) => isToolPiece(p.raw) && JSON.stringify(p.raw).includes(`hold-start:${tokHold}`));
        }
        return list.some((p) => p.text.includes(`hold-start:${tokHold}`));
      }, 10_000);

      let stopResp = null;
      let stopSettled = false;
      let journalSawInterrupt = false;
      let holdCompletedAnyway = false;

      if (holdActive) {
        stopResp = await reader.sendLiveCommand('chat.stop', {
          sessionId: member.sessionId,
          agentId: member.agentId,
          name: member.name,
        });
        stopSettled = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, startIdx);
          const hasEnd = list.some((p) => isTurnEndPiece(p.raw));
          const sawInt = readJournalSince(journalStart).some(
            (e) => e.harness === harness && e.mode === 'headed' && (e.event === 'interrupted' || e.event === 'cancelled'),
          );
          if (sawInt) journalSawInterrupt = true;
          return hasEnd && sawInt;
        }, 12_000);
        await sleep(300);
        const holdPieces = reader.piecesForSession(member.sessionId, startIdx);
        holdCompletedAnyway = holdPieces.some((p) => p.text.includes(`hold-done:${tokHold}`));
      }

      // Send a fresh follow-up after Stop to prove the headed agent recovered cleanly.
      const nextIdx = reader.pieces.length;
      let gotNext = false;
      if (holdActive) {
        await reader.sendLiveCommand('chat.send', {
          name: member.name,
          text: `[bridge-stream-tool:${tokNext}]`,
          clientMessageId: `cm_${tokNext}`,
        });
        gotNext = await reader.waitUntil(() => {
          const list = reader.piecesForSession(member.sessionId, nextIdx);
          return hasTurnEndAfterMarker(list, `answer:${tokNext}`);
        }, 15_000);
      }
      const nextPieces = reader.piecesForSession(member.sessionId, nextIdx);
      const nextCheck = verifyMarkersExactOnce(nextPieces, [`live-chunk-a:${tokNext}`, `answer:${tokNext}`]);

      const ok =
        holdActive &&
        !stopResp?.error &&
        stopSettled &&
        journalSawInterrupt &&
        !holdCompletedAnyway &&
        gotNext &&
        nextCheck.missing.length === 0 &&
        nextCheck.duplicates.length === 0;

      const journalEvents = readJournalSince(journalStart)
        .filter((e) => e.harness === harness)
        .map((e) => e.event)
        .join(',');

      recordResult(
        caseName,
        `${harness}:stop-and-followup`,
        ok,
        Date.now() - t0,
        ok
          ? `headed ${harness} stopped cleanly via native interrupt and answered follow-up`
          : `holdActive=${holdActive} stopErr=${stopResp?.error ? JSON.stringify(stopResp.error) : 'none'} stopSettled=${stopSettled} journalInterrupt=${journalSawInterrupt} holdDone=${holdCompletedAnyway} gotNext=${gotNext} miss=[${nextCheck.missing.join(',')}] dup=[${nextCheck.duplicates.join(',')}] journal=[${journalEvents}]`,
      );
    }
  } finally {
    teardownBridge(nexusHome, reader);
  }
}
