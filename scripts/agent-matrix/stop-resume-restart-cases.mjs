// Standing regression cases for stop, resume, and restart of agents
// across Claude, Codex, Antigravity, and OpenCode — both headless and headed.
//
// Cases:
//   lifecycle-case1-stop     — Stop while idle, mid-answer, with a background child,
//                              and with half-typed draft text. Verifies program +
//                              children + mux-host are gone, state says stopped, no false error.
//   lifecycle-case2-resume   — Resume preserves identity + conversation and answers
//                              the first message within the 5s stand-in SLA.
//   lifecycle-case3-restart  — Restart while idle, while busy (waits & explains why),
//                              with --now (does not wait), and self-restart.
//   lifecycle-case4-soak20   — 20x stop+resume and 20x restart in a row: no second
//                              program, no orphan mux-host, no lost or doubled message.
//   lifecycle-case5-messages — Messages before, during, while stopped, and after
//                              transitions: each delivered once, never lost/doubled.

import crypto from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { rpc, sleep, waitForSessionReply } from './rpc.mjs';

const ALL_HARNESSES = ['claude', 'codex', 'agy', 'opencode'];
const HARNESSES = (process.env.NEXUS_MATRIX_HARNESSES || '')
  .split(',')
  .map((s) => s.trim())
  .filter((s) => ALL_HARNESSES.includes(s));
if (HARNESSES.length === 0) HARNESSES.push(...ALL_HARNESSES);
const MODES = ['headless', 'headed'];
const FAST_LIMIT_MS = 5_000;

function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 1) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

function scanProcEntries() {
  const rows = [];
  let entries = [];
  try {
    entries = fs.readdirSync('/proc');
  } catch {
    return rows;
  }
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    try {
      const rawCmd = fs.readFileSync(`/proc/${name}/cmdline`, 'utf8');
      const argv = rawCmd.split('\0').filter((s) => s.length > 0);
      const cmdline = argv.join(' ').trim();
      let environ = '';
      try {
        environ = fs.readFileSync(`/proc/${name}/environ`, 'utf8');
      } catch {}
      rows.push({ pid, cmdline, argv, environ });
    } catch {}
  }
  return rows;
}

function findPidsByEnvNeedle(needle) {
  return scanProcEntries()
    .filter((p) => p.environ.includes(needle))
    .map((p) => p.pid);
}

function findLiveStandinPids(harness, mode) {
  const scriptByMode =
    mode === 'headless'
      ? 'standin-acp.mjs'
      : harness === 'codex'
        ? 'standin-codex.mjs'
        : harness === 'opencode'
          ? 'standin-opencode.mjs'
          : 'standin-tui.mjs';
  return scanProcEntries()
    .filter(
      (p) =>
        p.cmdline.includes(scriptByMode) &&
        p.environ.includes(`STANDIN_HARNESS=${harness}\0`),
    )
    .map((p) => p.pid);
}

function expectedStandinCount(harness, mode) {
  // Headed Codex runs app-server + --remote viewer; headed OpenCode runs serve + attach.
  return mode === 'headed' && (harness === 'codex' || harness === 'opencode') ? 2 : 1;
}

function findLiveMuxHosts() {
  return scanProcEntries().filter(
    (p) => /\bmux-host\b/.test(p.cmdline) || p.cmdline.includes('nexus-mux'),
  );
}

async function waitPidsGone(pids, timeoutMs = 4_000) {
  const unique = [...new Set(pids.filter((p) => Number.isInteger(p) && p > 1))];
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const still = unique.filter(pidAlive);
    if (still.length === 0) return { ok: true, alive: [] };
    await sleep(100);
  }
  return { ok: false, alive: unique.filter(pidAlive) };
}

function countJournalPromptsContaining(readJournalSince, harness, sinceMs, token) {
  return readJournalSince(sinceMs).filter(
    (e) =>
      e.harness === harness &&
      e.event === 'prompt' &&
      typeof e.text === 'string' &&
      e.text.includes(token),
  ).length;
}

async function waitForJournalPrompt(readJournalSince, harness, sinceMs, needle, timeoutMs = 8_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (countJournalPromptsContaining(readJournalSince, harness, sinceMs, needle) > 0) {
      return true;
    }
    await sleep(80);
  }
  return false;
}

function checkDurableStoppedState(ctx, name) {
  const rows = ctx.listAllRegisteredAgents();
  const row = rows.find((r) => r.name === name);
  if (!row) return { ok: false, state: 'missing' };
  const state = String(row.presence ?? row.status ?? row.lifecycle ?? '').toLowerCase();
  const stoppedLike = !state || state === 'stopped' || state === 'offline' || state === 'inactive';
  return { ok: stoppedLike, state: state || 'offline' };
}

function sendPromptFire(member, text, label) {
  return rpc(
    {
      mode: 'command',
      commandId: `cmd_${label}_${Date.now()}_${crypto.randomBytes(2).toString('hex')}`,
      kind: 'harness.prompt',
      params: {
        name: member.name,
        agentId: member.agentId,
        expectedSessionId: member.sessionId,
        text,
        clientMessageId: `cm_${label}_${crypto.randomBytes(3).toString('hex')}`,
      },
    },
    { timeoutMs: 25_000 },
  );
}

async function stopAgent(member, tag) {
  const t0 = Date.now();
  const res = await rpc(
    {
      mode: 'command',
      commandId: `cmd_stop_${tag}_${Date.now()}_${crypto.randomBytes(2).toString('hex')}`,
      kind: 'harness.stop',
      params: { sessionId: member.sessionId },
    },
    { timeoutMs: 25_000 },
  );
  return { res, elapsedMs: Date.now() - t0 };
}

async function restartAgent(member, tag, extraParams = {}) {
  const t0 = Date.now();
  const res = await rpc(
    {
      mode: 'command',
      commandId: `cmd_rst_${tag}_${Date.now()}_${crypto.randomBytes(2).toString('hex')}`,
      kind: 'harness.restart',
      params: { sessionId: member.sessionId, ...extraParams },
    },
    { timeoutMs: 35_000 },
  );
  return { res, elapsedMs: Date.now() - t0 };
}

// ---------------------------------------------------------------------------
// Case 1: Stop while idle, mid-answer, with background command, with half-typed draft
// ---------------------------------------------------------------------------
export async function runLifecycleCase1Stop(ctx) {
  const caseName = 'lifecycle-case1-stop';
  const {
    resetHome,
    startDaemon,
    installPlugins,
    startHub,
    nexusBin,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    verifyPromptRoundTrip,
    readJournalSince,
    recordResult,
    nexusHome,
  } = ctx;

  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  for (const harness of HARNESSES) {
    for (const mode of MODES) {
      const name = `c1-${harness}-${mode}`;
      const tag = `${harness}-${mode}`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, mode, name), { timeoutMs: 30_000 });
      const member = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status !== 0 || !member?.sessionId) {
        recordResult(
          caseName,
          `${tag}:launch`,
          false,
          launchRes.elapsedMs,
          `launch failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 260)}`,
        );
        continue;
      }

      // 1a. Stop while idle.
      {
        const p = await verifyPromptRoundTrip(member, harness, mode, `c1idle-${tag}`);
        const standinPids = findLiveStandinPids(harness, mode);
        const muxPidsBefore = findLiveMuxHosts().map((m) => m.pid);
        const { res: stopRes, elapsedMs } = await stopAgent(member, `c1idle_${tag}`);
        const waitOff = await waitMemberStopped(name, 8_000);
        const gone = await waitPidsGone(standinPids, 4_000);
        const muxGone = await waitPidsGone(muxPidsBefore, 4_000);
        const muxLeft = findLiveMuxHosts();
        const durable = checkDurableStoppedState(ctx, name);
        const ok =
          p.ok &&
          !stopRes.error &&
          !waitOff.timedOut &&
          durable.ok &&
          gone.ok &&
          muxGone.ok &&
          muxLeft.length === 0;
        recordResult(
          caseName,
          `${tag}:stop-idle`,
          ok,
          elapsedMs,
          ok
            ? `stopped cleanly (state=${durable.state}, pids gone, muxLeft=0)`
            : `promptOk=${p.ok} stopErr=${JSON.stringify(stopRes.error || null)} memberTimedOut=${waitOff.timedOut} durable=${durable.state} alivePids=[${gone.alive.join(',')}] muxLeft=[${muxLeft.map((m) => `${m.pid}:${m.cmdline.slice(0, 40)}`).join(',')}]`,
        );
      }

      // 1b. Stop in the middle of an answer (mid-turn).
      {
        const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 20_000 });
        const resumed = (await waitMemberPresence(name, 'online', 6_000)).member;
        if (resCmd.status !== 0 || !resumed?.sessionId) {
          recordResult(
            caseName,
            `${tag}:stop-mid-answer`,
            false,
            resCmd.elapsedMs,
            `resume before mid-answer failed (rc=${resCmd.status}): ${(resCmd.stderr || resCmd.stdout).trim().slice(0, 240)}`,
          );
        } else {
          if (mode === 'headed' && (harness === 'claude' || harness === 'agy')) await sleep(600);
          const tok = `c1hold_${harness}_${mode}_${crypto.randomBytes(2).toString('hex')}`;
          const tSend = Date.now();
          const promptPromise = sendPromptFire(resumed, `[bridge-hold:${tok}:25000]`, `c1hold_${tag}`);
          const sawPrompt = await waitForJournalPrompt(readJournalSince, harness, tSend - 200, tok, 8_000);
          await sleep(220);
          const standinPids = findLiveStandinPids(harness, mode);
          const muxPidsBefore = findLiveMuxHosts().map((m) => m.pid);
          const { res: stopRes, elapsedMs } = await stopAgent(resumed, `c1mid_${tag}`);
          await promptPromise.catch(() => null);
          const waitOff = await waitMemberStopped(name, 10_000);
          const gone = await waitPidsGone(standinPids, 4_000);
          const muxGone = await waitPidsGone(muxPidsBefore, 4_000);
          const durable = checkDurableStoppedState(ctx, name);
          const ok =
            sawPrompt &&
            !stopRes.error &&
            !waitOff.timedOut &&
            durable.ok &&
            gone.ok &&
            muxGone.ok;
          recordResult(
            caseName,
            `${tag}:stop-mid-answer`,
            ok,
            elapsedMs,
            ok
              ? `mid-answer stop clean, process+mux gone, state=${durable.state}, no false error`
              : `sawPrompt=${sawPrompt} stopErr=${JSON.stringify(stopRes.error || null)} memberTimedOut=${waitOff.timedOut} durable=${durable.state} alivePids=[${gone.alive.join(',')}] muxAlive=[${muxGone.alive.join(',')}]`,
          );
        }
      }

      // 1c. Stop with a live background child command.
      {
        const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 20_000 });
        const resumed = (await waitMemberPresence(name, 'online', 6_000)).member;
        if (resCmd.status !== 0 || !resumed?.sessionId) {
          recordResult(
            caseName,
            `${tag}:stop-with-bg-child`,
            false,
            resCmd.elapsedMs,
            `resume before bg-child failed (rc=${resCmd.status}): ${(resCmd.stderr || resCmd.stdout).trim().slice(0, 240)}`,
          );
        } else {
          if (mode === 'headed' && (harness === 'claude' || harness === 'agy')) await sleep(600);
          const bgTag = `bg_${harness}_${mode}_${crypto.randomBytes(3).toString('hex')}`;
          const tBg = Date.now();
          const readyWatch = waitForSessionReply(resumed.sessionId, 'bg-ready:', bgTag, {
            nexusHome,
            timeoutMs: 10_000,
          });
          await sendPromptFire(resumed, `[spawn-bg:${bgTag}]`, `c1bg_${tag}`);
          const ready = await readyWatch;
          const bgEntry = readJournalSince(tBg - 500).find(
            (e) => e.event === 'bg_spawned' && e.tag === bgTag,
          );
          const childPidsBefore = findPidsByEnvNeedle(`NEXUS_BG_TAG=${bgTag}\0`);
          const standinPids = findLiveStandinPids(harness, mode);
          const { res: stopRes, elapsedMs } = await stopAgent(resumed, `c1bg_${tag}`);
          const waitOff = await waitMemberStopped(name, 10_000);
          const standinGone = await waitPidsGone(standinPids, 4_000);
          const childrenGone = await waitPidsGone(
            [...(bgEntry?.childPid ? [bgEntry.childPid] : []), ...childPidsBefore],
            4_000,
          );
          const remainingTagged = findPidsByEnvNeedle(`NEXUS_BG_TAG=${bgTag}\0`);
          for (const orphan of remainingTagged) {
            try {
              process.kill(orphan, 'SIGKILL');
            } catch {}
          }
          const durable = checkDurableStoppedState(ctx, name);
          const ok =
            ready.ok &&
            childPidsBefore.length > 0 &&
            !stopRes.error &&
            !waitOff.timedOut &&
            durable.ok &&
            standinGone.ok &&
            childrenGone.ok &&
            remainingTagged.length === 0;
          recordResult(
            caseName,
            `${tag}:stop-with-bg-child`,
            ok,
            elapsedMs,
            ok
              ? `stopped cleanly and killed background child pid=${bgEntry?.childPid}`
              : `ready=${ready.ok} bgBefore=[${childPidsBefore.join(',')}] stopErr=${JSON.stringify(stopRes.error || null)} durable=${durable.state} standinAlive=[${standinGone.alive.join(',')}] bgAlive=[${remainingTagged.join(',')}]`,
          );
        }
      }

      // 1d. Stop with text half typed (headed TUI composer draft).
      if (mode === 'headed' && (harness === 'claude' || harness === 'agy')) {
        const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 20_000 });
        const resumed = (await waitMemberPresence(name, 'online', 6_000)).member;
        if (resCmd.status !== 0 || !resumed?.sessionId) {
          recordResult(
            caseName,
            `${tag}:stop-half-typed`,
            false,
            resCmd.elapsedMs,
            `resume before draft failed (rc=${resCmd.status}): ${(resCmd.stderr || resCmd.stdout).trim().slice(0, 240)}`,
          );
        } else {
          await sleep(600);
          const tDraft = Date.now();
          const draftWatch = waitForSessionReply(resumed.sessionId, 'draft-ready', '', {
            nexusHome,
            timeoutMs: 10_000,
          });
          await sendPromptFire(resumed, '[enter-draft:half typed unsent message]', `c1draft_${tag}`);
          const ready = await draftWatch;
          const sawDraft = readJournalSince(tDraft - 500).some((e) => e.event === 'draft_entered');
          await sleep(300);
          const standinPids = findLiveStandinPids(harness, mode);
          const muxPidsBefore = findLiveMuxHosts().map((m) => m.pid);
          const { res: stopRes, elapsedMs } = await stopAgent(resumed, `c1draft_${tag}`);
          const waitOff = await waitMemberStopped(name, 10_000);
          const gone = await waitPidsGone(standinPids, 4_000);
          const muxGone = await waitPidsGone(muxPidsBefore, 4_000);
          const durable = checkDurableStoppedState(ctx, name);
          const ok =
            ready.ok &&
            sawDraft &&
            !stopRes.error &&
            !waitOff.timedOut &&
            durable.ok &&
            gone.ok &&
            muxGone.ok;
          recordResult(
            caseName,
            `${tag}:stop-half-typed`,
            ok,
            elapsedMs,
            ok
              ? `stopped cleanly with unsent draft in composer, process+mux gone, state=${durable.state}`
              : `ready=${ready.ok} sawDraft=${sawDraft} stopErr=${JSON.stringify(stopRes.error || null)} durable=${durable.state} alivePids=[${gone.alive.join(',')}] muxAlive=[${muxGone.alive.join(',')}]`,
          );
        }
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Case 2: Resume preserves exact identity + conversation, answers first message <= 5s
// ---------------------------------------------------------------------------
export async function runLifecycleCase2Resume(ctx) {
  const caseName = 'lifecycle-case2-resume';
  const {
    resetHome,
    startDaemon,
    installPlugins,
    startHub,
    nexusBin,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    verifyPromptRoundTrip,
    journalSawOpen,
    recordResult,
  } = ctx;

  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  for (const harness of HARNESSES) {
    for (const mode of MODES) {
      const name = `c2-${harness}-${mode}`;
      const tag = `${harness}-${mode}`;
      const tLaunch = Date.now();
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, mode, name), { timeoutMs: 30_000 });
      const before = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status !== 0 || !before?.sessionId) {
        const probes = ctx.readJournalSince(tLaunch - 500)
          .filter((e) => e.event === 'login_probe')
          .map((e) => `home=${e.home}`)
          .join(',');
        recordResult(
          caseName,
          `${tag}:resume`,
          false,
          launchRes.elapsedMs,
          `initial launch failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 220)} probes=[${probes}]`,
        );
        continue;
      }
      const p1 = await verifyPromptRoundTrip(before, harness, mode, `c2p1-${tag}`);
      const { res: stopRes } = await stopAgent(before, `c2stop_${tag}`);
      const waitOff = await waitMemberStopped(name, 8_000);

      const tRes = Date.now();
      const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 25_000 });
      const after = (await waitMemberPresence(name, 'online', 6_000)).member;
      const resumeMs = Date.now() - tRes;

      const sameAgentId = Boolean(after?.agentId && after.agentId === before.agentId);
      const sameSessionId = Boolean(after?.sessionId && after.sessionId === before.sessionId);
      const sameName = after?.name === before.name;
      const journalResume = journalSawOpen(harness, mode, tRes - 200, true);
      const p2 = after?.presence === 'online'
        ? await verifyPromptRoundTrip(after, harness, mode, `c2p2-${tag}`)
        : { ok: false, detail: 'not online' };

      const ok =
        p1.ok &&
        !stopRes.error &&
        !waitOff.timedOut &&
        resCmd.status === 0 &&
        after?.presence === 'online' &&
        resumeMs <= FAST_LIMIT_MS &&
        sameAgentId &&
        sameSessionId &&
        sameName &&
        journalResume &&
        p2.ok;

      const probes = ctx.readJournalSince(tRes - 200)
        .filter((e) => e.event === 'login_probe')
        .map((e) => `home=${e.home}`)
        .join(',');
      recordResult(
        caseName,
        `${tag}:resume`,
        ok,
        resumeMs,
        ok
          ? `resumed in ${resumeMs}ms same identity+session (${after.agentId}/${after.sessionId}) and answered first prompt`
          : `p1=${p1.ok} stopErr=${JSON.stringify(stopRes.error || null)} rc=${resCmd.status} ms=${resumeMs} sameAgent=${sameAgentId} sameSid=${sameSessionId} journalResume=${journalResume} p2=${p2.detail} probes=[${probes}] stderr=${(resCmd.stderr || resCmd.stdout).trim().slice(0, 220)}`,
      );

      if (after?.sessionId) {
        await stopAgent(after, `c2clean_${tag}`);
        await waitMemberStopped(name, 6_000);
      }

      // Stop+resume immediately after launch BEFORE any turn has run.
      {
        const emptyName = `c2empty-${harness}-${mode}`;
        const emptyLaunchRes = runCmd(nexusBin(), launchArgsFor(harness, mode, emptyName), { timeoutMs: 30_000 });
        const emptyMember = (await waitMemberPresence(emptyName, 'online', 8_000)).member;
        if (emptyLaunchRes.status === 0 && emptyMember?.sessionId) {
          const { res: emptyStopRes } = await stopAgent(emptyMember, `c2empty_stop_${tag}`);
          const emptyOff = await waitMemberStopped(emptyName, 10_000);
          const emptyResumeStarted = Date.now();
          const emptyResumeCmd = runCmd(nexusBin(), ['resume', '--json', emptyName], { timeoutMs: 25_000 });
          const emptyResumed = (await waitMemberPresence(emptyName, 'online', 6_000)).member;
          const emptyResumeMs = Date.now() - emptyResumeStarted;
          const emptyPrompt = emptyResumed?.presence === 'online'
            ? await verifyPromptRoundTrip(emptyResumed, harness, mode, `c2empty-${tag}`)
            : { ok: false, detail: 'not online' };
          const emptyOk =
            !emptyStopRes.error &&
            !emptyOff.timedOut &&
            emptyResumeCmd.status === 0 &&
            emptyResumed?.presence === 'online' &&
            emptyResumed.agentId === emptyMember.agentId &&
            emptyResumed.sessionId === emptyMember.sessionId &&
            emptyPrompt.ok;
          recordResult(
            caseName,
            `${tag}:stop-resume-before-first-turn`,
            emptyOk,
            emptyResumeMs,
            emptyOk
              ? `stopped before first turn and resumed in ${emptyResumeMs}ms`
              : `stopErr=${JSON.stringify(emptyStopRes.error || null)} stopTimedOut=${emptyOff.timedOut} resumeRc=${emptyResumeCmd.status} ms=${emptyResumeMs} presence=${emptyResumed?.presence} p=${emptyPrompt.detail} stderr=${cleanDiagnosticStderr(emptyResumeCmd.stderr || emptyResumeCmd.stdout, 200)}`,
          );
          if (emptyResumed?.sessionId) {
            await stopAgent(emptyResumed, `c2empty_clean_${tag}`).catch(() => null);
            await waitMemberStopped(emptyName, 6_000);
          }
        } else {
          recordResult(
            caseName,
            `${tag}:stop-resume-before-first-turn`,
            false,
            emptyLaunchRes.elapsedMs,
            `launch failed (rc=${emptyLaunchRes.status}): ${cleanDiagnosticStderr(emptyLaunchRes.stderr || emptyLaunchRes.stdout, 220)}`,
          );
        }
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Case 3: Restart while idle, while busy (waits & explains why), --now
// ---------------------------------------------------------------------------
export async function runLifecycleCase3Restart(ctx) {
  const caseName = 'lifecycle-case3-restart';
  const {
    resetHome,
    startDaemon,
    installPlugins,
    startHub,
    nexusBin,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    verifyPromptRoundTrip,
    readJournalSince,
    recordResult,
    nexusHome,
  } = ctx;

  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  // 3-cli. Dedicated `nexus restart <name>` CLI command check (without Gateway).
  {
    const helpRes = runCmd(nexusBin(), ['restart', '--help'], { timeoutMs: 10_000 });
    const hasCli = helpRes.status === 0 && /--now/.test(helpRes.stdout);
    recordResult(
      caseName,
      'cli:nexus-restart-exists',
      hasCli,
      helpRes.elapsedMs,
      hasCli
        ? 'nexus restart CLI with --now present'
        : `missing dedicated nexus restart CLI (rc=${helpRes.status} stderr=${helpRes.stderr.trim().slice(0, 180)})`,
    );
  }

  for (const harness of HARNESSES) {
    for (const mode of MODES) {
      const name = `c3-${harness}-${mode}`;
      const tag = `${harness}-${mode}`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, mode, name), { timeoutMs: 30_000 });
      const member = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status !== 0 || !member?.sessionId) {
        recordResult(
          caseName,
          `${tag}:restart-idle`,
          false,
          launchRes.elapsedMs,
          `launch failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 240)}`,
        );
        continue;
      }

      const sharedServerPids = () =>
        harness === 'codex' && mode === 'headed' ? findPooledCodexAppServerPids(nexusHome) : [];
      const wantPids = expectedStandinCount(harness, mode);

      // 3a. Restart while idle via dedicated `nexus restart <name> --json` CLI (without Gateway).
      {
        const p0 = await verifyPromptRoundTrip(member, harness, mode, `c3p0-${tag}`);
        const oldPids = findLiveStandinPids(harness, mode);
        const rstCmd = await runCmdAsync(nexusBin(), ['restart', '--json', name], { timeoutMs: 30_000 });
        const parsed = parseRestartCliJson(rstCmd.stdout);
        const after = (await waitMemberPresence(name, 'online', 8_000)).member;
        const exempt = sharedServerPids();
        const nonSharedOld = oldPids.filter((pid) => !exempt.includes(pid));
        await waitPidsGone(nonSharedOld, 4_000);
        const newPids = findLiveStandinPids(harness, mode);
        const inc = evaluateIncarnationTransition({
          beforePids: oldPids,
          afterPids: newPids,
          expectedCount: wantPids,
          elapsedMs: rstCmd.elapsedMs,
          maxMs: FAST_LIMIT_MS,
          sharedServerPids: exempt,
        });
        const p1 = after?.presence === 'online'
          ? await verifyPromptRoundTrip(after, harness, mode, `c3p1-${tag}`)
          : { ok: false, detail: `skipped(presence=${after?.presence ?? 'missing'})` };
        const ok =
          p0.ok &&
          rstCmd.status === 0 &&
          parsed?.sessionId === member.sessionId &&
          parsed?.scheduled !== true &&
          after?.presence === 'online' &&
          after.agentId === member.agentId &&
          after.sessionId === member.sessionId &&
          inc.ok &&
          p1.ok;
        recordResult(
          caseName,
          `${tag}:restart-idle`,
          ok,
          rstCmd.elapsedMs,
          ok
            ? `restarted idle via nexus restart in ${rstCmd.elapsedMs}ms pids=[${oldPids.join(',')}]->[${newPids.join(',')}] answered prompt`
            : `p0=${p0.ok} rc=${rstCmd.status} ms=${rstCmd.elapsedMs} parsed=${JSON.stringify(parsed)} inc=${inc.ok ? 'ok' : inc.reason} p1=${p1.detail} stderr=${cleanDiagnosticStderr(rstCmd.stderr, 160)}`,
        );
      }

      // 3b. Restart while busy (2.5s active turn) via `nexus restart <name>` -> must WAIT and explain why.
      {
        const tok = `c3busy_${harness}_${mode}_${crypto.randomBytes(2).toString('hex')}`;
        const tSend = Date.now();
        const holdDone = waitForSessionReply(member.sessionId, 'hold-done:', tok, {
          nexusHome,
          timeoutMs: 12_000,
        });
        const oldPids = findLiveStandinPids(harness, mode);
        const promptPromise = sendPromptFire(member, `[bridge-hold:${tok}:2500]`, `c3busy_${tag}`);
        const sawPrompt = await waitForJournalPrompt(readJournalSince, harness, tSend - 200, tok, 8_000);
        await sleep(300);
        const rstCmd = await runCmdAsync(nexusBin(), ['restart', name], { timeoutMs: 30_000 });
        await promptPromise.catch(() => null);
        const finished = await holdDone;
        const after = (await waitMemberPresence(name, 'online', 8_000)).member;
        const exempt = sharedServerPids();
        await waitPidsGone(oldPids.filter((pid) => !exempt.includes(pid)), 4_000);
        const newPids = findLiveStandinPids(harness, mode);
        const inc = evaluateIncarnationTransition({
          beforePids: oldPids,
          afterPids: newPids,
          expectedCount: wantPids,
          elapsedMs: rstCmd.elapsedMs,
          maxMs: 15_000,
          sharedServerPids: exempt,
        });
        const pAfter = after?.presence === 'online'
          ? await verifyPromptRoundTrip(after, harness, mode, `c3busy-after-${tag}`)
          : { ok: false, detail: `skipped(presence=${after?.presence ?? 'missing'})` };
        const waitedForTurn = rstCmd.elapsedMs >= 1_500 && finished.ok;
        const explainsWait = /waiting for .* to become idle:/i.test(rstCmd.stderr);
        const ok =
          sawPrompt &&
          rstCmd.status === 0 &&
          waitedForTurn &&
          explainsWait &&
          inc.ok &&
          after?.presence === 'online' &&
          pAfter.ok;
        recordResult(
          caseName,
          `${tag}:restart-while-busy-waits`,
          ok,
          rstCmd.elapsedMs,
          ok
            ? `waited ${rstCmd.elapsedMs}ms for active turn (${cleanDiagnosticStderr(rstCmd.stderr, 100)}), then answered prompt`
            : `sawPrompt=${sawPrompt} rc=${rstCmd.status} elapsed=${rstCmd.elapsedMs}ms holdDone=${finished.ok} explainsWait=${explainsWait} inc=${inc.ok ? 'ok' : inc.reason} presence=${after?.presence} pAfter=${pAfter.detail} stderr=${cleanDiagnosticStderr(rstCmd.stderr, 160)}`,
        );
      }

      // 3c. Restart while headed composer has half-typed draft -> refuses naming draft, while `--now` overrides.
      if (mode === 'headed' && (harness === 'claude' || harness === 'agy')) {
        const draftWatch = waitForSessionReply(member.sessionId, 'draft-ready', '', {
          nexusHome,
          timeoutMs: 10_000,
        });
        await sendPromptFire(member, '[enter-draft:unsent draft blocking restart]', `c3draft_${tag}`);
        const ready = await draftWatch;
        await sleep(300);
        const { res: rstRes, elapsedMs } = await restartAgent(member, `c3draft_${tag}`);
        const errMsg = String(rstRes.error?.message || '');
        const explainsDraft = Boolean(rstRes.error) && /draft|typing|human|input|composer/i.test(errMsg);
        const oldPids = findLiveStandinPids(harness, mode);
        const nowCmd = await runCmdAsync(nexusBin(), ['restart', '--now', '--json', name], { timeoutMs: 25_000 });
        const afterNow = (await waitMemberPresence(name, 'online', 8_000)).member;
        await waitPidsGone(oldPids, 4_000);
        const newPids = findLiveStandinPids(harness, mode);
        const nowInc = evaluateIncarnationTransition({
          beforePids: oldPids,
          afterPids: newPids,
          expectedCount: wantPids,
          elapsedMs: nowCmd.elapsedMs,
          maxMs: FAST_LIMIT_MS,
          sharedServerPids: [],
        });
        const pNow = afterNow?.presence === 'online'
          ? await verifyPromptRoundTrip(afterNow, harness, mode, `c3draft-now-${tag}`)
          : { ok: false, detail: `skipped(presence=${afterNow?.presence ?? 'missing'})` };
        const ok = ready.ok && explainsDraft && nowCmd.status === 0 && nowInc.ok && pNow.ok;
        recordResult(
          caseName,
          `${tag}:restart-busy-draft-explains`,
          ok,
          elapsedMs,
          ok
            ? `refused (${errMsg.slice(0, 90)}); --now overrode draft in ${nowCmd.elapsedMs}ms and answered prompt`
            : `ready=${ready.ok} err=${JSON.stringify(rstRes.error || null)} nowRc=${nowCmd.status} nowInc=${nowInc.ok ? 'ok' : nowInc.reason} pNow=${pNow.detail} stderr=${cleanDiagnosticStderr(nowCmd.stderr, 140)}`,
        );
      }

      // 3d. `nexus restart <name> --now` while busy with a 15s turn -> does NOT wait.
      {
        const tok = `c3now_${harness}_${mode}_${crypto.randomBytes(2).toString('hex')}`;
        const tSend = Date.now();
        const oldPids = findLiveStandinPids(harness, mode);
        const promptPromise = sendPromptFire(member, `[bridge-hold:${tok}:15000]`, `c3now_${tag}`);
        const sawPrompt = await waitForJournalPrompt(readJournalSince, harness, tSend - 200, tok, 8_000);
        await sleep(250);
        const nowCmd = await runCmdAsync(nexusBin(), ['restart', '--now', '--json', name], { timeoutMs: 25_000 });
        await promptPromise.catch(() => null);
        const parsed = parseRestartCliJson(nowCmd.stdout);
        const after = (await waitMemberPresence(name, 'online', 8_000)).member;
        const exempt = sharedServerPids();
        await waitPidsGone(oldPids.filter((pid) => !exempt.includes(pid)), 4_000);
        const newPids = findLiveStandinPids(harness, mode);
        const inc = evaluateIncarnationTransition({
          beforePids: oldPids,
          afterPids: newPids,
          expectedCount: wantPids,
          elapsedMs: nowCmd.elapsedMs,
          maxMs: FAST_LIMIT_MS,
          sharedServerPids: exempt,
        });
        const pAfter = after?.presence === 'online'
          ? await verifyPromptRoundTrip(after, harness, mode, `c3now-after-${tag}`)
          : { ok: false, detail: `skipped(presence=${after?.presence ?? 'missing'})` };
        const ok =
          sawPrompt &&
          nowCmd.status === 0 &&
          parsed?.now === true &&
          parsed?.sessionId === member.sessionId &&
          inc.ok &&
          after?.presence === 'online' &&
          after.agentId === member.agentId &&
          after.sessionId === member.sessionId &&
          pAfter.ok;
        recordResult(
          caseName,
          `${tag}:restart-now-does-not-wait`,
          ok,
          nowCmd.elapsedMs,
          ok
            ? `--now restarted mid-15s-turn in ${nowCmd.elapsedMs}ms pids=[${oldPids.join(',')}]->[${newPids.join(',')}] and answered prompt`
            : `sawPrompt=${sawPrompt} rc=${nowCmd.status} ms=${nowCmd.elapsedMs} parsed=${JSON.stringify(parsed)} inc=${inc.ok ? 'ok' : inc.reason} presence=${after?.presence} pAfter=${pAfter.detail} stderr=${cleanDiagnosticStderr(nowCmd.stderr, 160)}`,
        );
      }

      // 3e. Self-restart: privileged agent invokes `nexus restart <self> --now --json` from its own process and comes back.
      if (mode === 'headless' || harness !== 'codex') {
        const grantCmd = runCmd(nexusBin(), ['admin', 'grant-tier', name, 'admin'], { timeoutMs: 10_000 });
        const oldPids = findLiveStandinPids(harness, mode);
        const tSelf = Date.now();
        await sendPromptFire(member, `[self-restart:${name}:now]`, `c3self_${tag}`).catch(() => null);
        let selfEntry = null;
        const callDeadline = Date.now() + 10_000;
        while (Date.now() < callDeadline) {
          const hits = readJournalSince(tSelf - 200).filter(
            (e) => e.event === 'self_restart_called' && e.target === name,
          );
          if (hits.length > 0) {
            selfEntry = hits[hits.length - 1];
            break;
          }
          await sleep(100);
        }
        const selfParsed = selfEntry ? parseRestartCliJson(selfEntry.stdout) : null;
        const gone = await waitPidsGone(oldPids, 10_000);
        // Wait for the detached respawn to settle at the expected stand-in count
        // (avoids snapping while a transient login probe child is mid-exit).
        let newPids = [];
        const spawnDeadline = Date.now() + 10_000;
        while (Date.now() < spawnDeadline) {
          const curPids = findLiveStandinPids(harness, mode);
          if (curPids.length === wantPids && curPids.every((pid) => !oldPids.includes(pid))) {
            newPids = curPids;
            break;
          }
          await sleep(40);
        }
        if (newPids.length === 0) newPids = findLiveStandinPids(harness, mode);
        const after = (await waitMemberPresence(name, 'online', 10_000)).member;
        const selfMs = Date.now() - tSelf;
        const inc = evaluateIncarnationTransition({
          beforePids: oldPids,
          afterPids: newPids,
          expectedCount: wantPids,
          elapsedMs: selfMs,
          maxMs: 10_000,
          sharedServerPids: [],
        });
        const pAfter = after?.presence === 'online'
          ? await verifyPromptRoundTrip(after, harness, mode, `c3self-after-${tag}`)
          : { ok: false, detail: `skipped(presence=${after?.presence ?? 'missing'})` };
        const ok =
          grantCmd.status === 0 &&
          selfEntry?.status === 0 &&
          selfParsed?.scheduled === true &&
          selfParsed?.sessionId === member.sessionId &&
          gone.ok &&
          inc.ok &&
          after?.presence === 'online' &&
          after.agentId === member.agentId &&
          after.sessionId === member.sessionId &&
          pAfter.ok;
        recordResult(
          caseName,
          `${tag}:self-restart`,
          ok,
          selfMs,
          ok
            ? `self-restarted detached in ${selfMs}ms pids=[${oldPids.join(',')}]->[${newPids.join(',')}] same identity and answered prompt`
            : `grantRc=${grantCmd.status} selfStatus=${selfEntry?.status ?? 'missing'} parsed=${JSON.stringify(selfParsed)} selfStderr=${cleanDiagnosticStderr(selfEntry?.stderr || '', 120)} oldAlive=[${gone.alive.join(',')}] inc=${inc.ok ? 'ok' : inc.reason} presence=${after?.presence} pAfter=${pAfter.detail}`,
        );
      }

      try {
        await stopAgent(member, `c3clean_${tag}`);
        await waitMemberStopped(name, 8_000);
      } catch (cleanupErr) {
        recordResult(
          caseName,
          `${tag}:cleanup`,
          false,
          0,
          `cleanup after ${tag} failed (${String(cleanupErr?.message || cleanupErr).slice(0, 140)}); resetting daemon for remaining harnesses`,
        );
        resetHome();
        await startDaemon();
        installPlugins(['mcp-hub']);
        await startHub('healthy');
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Case 4: 20x stop+resume AND 20x restart in a row
// ---------------------------------------------------------------------------
export async function runLifecycleCase4Soak20(ctx) {
  const caseName = 'lifecycle-case4-soak20';
  const {
    resetHome,
    startDaemon,
    installPlugins,
    startHub,
    nexusBin,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    verifyPromptRoundTrip,
    readJournalSince,
    recordResult,
  } = ctx;

  const CYCLES = Number(process.env.NEXUS_MATRIX_SOAK_CYCLES || '20');
  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  for (const harness of HARNESSES) {
    for (const mode of MODES) {
      const name = `c4-${harness}-${mode}`;
      const tag = `${harness}-${mode}`;
      const wantPids = expectedStandinCount(harness, mode);
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, mode, name), { timeoutMs: 30_000 });
      const initial = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status !== 0 || !initial?.sessionId) {
        recordResult(
          caseName,
          `${tag}:soak-stop-resume-${CYCLES}`,
          false,
          launchRes.elapsedMs,
          `launch failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 220)}`,
        );
        recordResult(caseName, `${tag}:soak-restart-${CYCLES}`, false, 0, 'skipped (launch failed)');
        continue;
      }

      // Establish initial verified turn before 20x soak (empty-resume is tested separately in Case 2b).
      const warm = await verifyPromptRoundTrip(initial, harness, mode, `c4warm-${tag}`);
      if (!warm.ok) {
        recordResult(caseName, `${tag}:soak-stop-resume-${CYCLES}`, false, warm.elapsedMs, `initial warm prompt failed: ${warm.detail}`);
        recordResult(caseName, `${tag}:soak-restart-${CYCLES}`, false, 0, 'skipped (warm prompt failed)');
        await stopAgent(initial, `c4warmfail_${tag}`).catch(() => null);
        await waitMemberStopped(name, 6_000);
        continue;
      }

      // 4a. 20x stop + resume in a row.
      {
        const tStart = Date.now();
        const tokens = [];
        let failure = null;
        let maxStepMs = 0;
        let cur = initial;
        for (let i = 1; i <= CYCLES; i++) {
          const oldPids = findLiveStandinPids(harness, mode);
          const { res: stopRes, elapsedMs: stopMs } = await stopAgent(cur, `c4sr_stop_${tag}_${i}`);
          const waitOff = await waitMemberStopped(name, 10_000);
          const gone = await waitPidsGone(oldPids, 4_000);
          if (stopRes.error || waitOff.timedOut || !gone.ok) {
            failure = `cycle ${i}/${CYCLES} stop failed: err=${JSON.stringify(stopRes.error || null)} timedOut=${waitOff.timedOut} alive=[${gone.alive.join(',')}]`;
            break;
          }

          const tRes = Date.now();
          const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 25_000 });
          const resumed = (await waitMemberPresence(name, 'online', 8_000)).member;
          const resMs = Date.now() - tRes;
          maxStepMs = Math.max(maxStepMs, stopMs, resMs);
          if (resCmd.status !== 0 || !resumed?.sessionId || resumed.agentId !== initial.agentId || resumed.sessionId !== initial.sessionId) {
            failure = `cycle ${i}/${CYCLES} resume failed: rc=${resCmd.status} ms=${resMs} presence=${resumed?.presence} stderr=${(resCmd.stderr || resCmd.stdout).trim().slice(0, 160)}`;
            break;
          }
          if (resMs > FAST_LIMIT_MS) {
            failure = `cycle ${i}/${CYCLES} resume exceeded 5s SLA (${resMs}ms)`;
            break;
          }
          const livePids = findLiveStandinPids(harness, mode);
          const muxCount = findLiveMuxHosts().length;
          const maxMux = mode === 'headed' ? 1 : 0;
          if (livePids.length !== wantPids || muxCount > maxMux) {
            failure = `cycle ${i}/${CYCLES} process leak: liveStandins=${livePids.length}(want ${wantPids}) muxHosts=${muxCount}(max ${maxMux})`;
            break;
          }
          const p = await verifyPromptRoundTrip(resumed, harness, mode, `c4sr-${tag}-${i}`);
          if (!p.ok) {
            failure = `cycle ${i}/${CYCLES} prompt failed: ${p.detail}`;
            break;
          }
          tokens.push(p.token);
          cur = resumed;
        }
        const lost = [];
        const doubled = [];
        for (const tok of tokens) {
          const n = countJournalPromptsContaining(readJournalSince, harness, tStart - 500, tok);
          if (n === 0) lost.push(tok);
          else if (n > 1) doubled.push(`${tok}(x${n})`);
        }
        const ok = !failure && tokens.length === CYCLES && lost.length === 0 && doubled.length === 0;
        recordResult(
          caseName,
          `${tag}:soak-stop-resume-${CYCLES}`,
          ok,
          Date.now() - tStart,
          ok
            ? `${CYCLES}/${CYCLES} stop+resume ok (maxStep=${maxStepMs}ms, 0 extra procs, 0 orphan mux-host, 0 lost/doubled)`
            : `${failure || ''} lost=[${lost.join(',')}] doubled=[${doubled.join(',')}]`.trim(),
        );
      }

      // 4b. 20x restart in a row.
      {
        const tStart = Date.now();
        const tokens = [];
        let failure = null;
        let maxStepMs = 0;
        let cur = (await waitMemberPresence(name, 'online', 5_000)).member || initial;
        for (let i = 1; i <= CYCLES; i++) {
          const oldPids = findLiveStandinPids(harness, mode);
          const { res: rstRes, elapsedMs: rstMs } = await restartAgent(cur, `c4rst_${tag}_${i}`);
          const after = (await waitMemberPresence(name, 'online', 8_000)).member;
          const gone = await waitPidsGone(oldPids, 4_000);
          maxStepMs = Math.max(maxStepMs, rstMs);
          if (rstRes.error || !after?.sessionId || after.presence !== 'online' || !gone.ok) {
            failure = `cycle ${i}/${CYCLES} restart failed: err=${JSON.stringify(rstRes.error || null)} presence=${after?.presence} oldAlive=[${gone.alive.join(',')}]`;
            break;
          }
          if (rstMs > FAST_LIMIT_MS) {
            failure = `cycle ${i}/${CYCLES} restart exceeded 5s SLA (${rstMs}ms)`;
            break;
          }
          if (after.agentId !== initial.agentId || after.sessionId !== initial.sessionId) {
            failure = `cycle ${i}/${CYCLES} identity/session changed: ${after.agentId}/${after.sessionId}`;
            break;
          }
          const livePids = findLiveStandinPids(harness, mode);
          const muxCount = findLiveMuxHosts().length;
          const maxMux = mode === 'headed' ? 1 : 0;
          if (livePids.length !== wantPids || muxCount > maxMux) {
            failure = `cycle ${i}/${CYCLES} process leak: liveStandins=${livePids.length}(want ${wantPids}) muxHosts=${muxCount}(max ${maxMux})`;
            break;
          }
          const p = await verifyPromptRoundTrip(after, harness, mode, `c4rst-${tag}-${i}`);
          if (!p.ok) {
            failure = `cycle ${i}/${CYCLES} prompt failed: ${p.detail}`;
            break;
          }
          tokens.push(p.token);
          cur = after;
        }
        const lost = [];
        const doubled = [];
        for (const tok of tokens) {
          const n = countJournalPromptsContaining(readJournalSince, harness, tStart - 500, tok);
          if (n === 0) lost.push(tok);
          else if (n > 1) doubled.push(`${tok}(x${n})`);
        }
        const ok = !failure && tokens.length === CYCLES && lost.length === 0 && doubled.length === 0;
        recordResult(
          caseName,
          `${tag}:soak-restart-${CYCLES}`,
          ok,
          Date.now() - tStart,
          ok
            ? `${CYCLES}/${CYCLES} restarts ok (maxStep=${maxStepMs}ms, 0 extra procs, 0 orphan mux-host, 0 lost/doubled)`
            : `${failure || ''} lost=[${lost.join(',')}] doubled=[${doubled.join(',')}]`.trim(),
        );
      }

      const finalMember = (await waitMemberPresence(name, 'online', 2_000)).member || initial;
      await stopAgent(finalMember, `c4clean_${tag}`).catch(() => null);
      await waitMemberStopped(name, 8_000);
    }
  }
}

// ---------------------------------------------------------------------------
// Case 5: Messages before, during, while stopped, and after (each arrives once)
// ---------------------------------------------------------------------------
export async function runLifecycleCase5Messages(ctx) {
  const caseName = 'lifecycle-case5-messages';
  const {
    resetHome,
    startDaemon,
    installPlugins,
    startHub,
    nexusBin,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    verifyPromptRoundTrip,
    readJournalSince,
    recordResult,
    nexusHome,
  } = ctx;

  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  for (const harness of HARNESSES) {
    for (const mode of MODES) {
      const name = `c5-${harness}-${mode}`;
      const tag = `${harness}-${mode}`;
      const tCase = Date.now();
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, mode, name), { timeoutMs: 30_000 });
      const member = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status !== 0 || !member?.sessionId) {
        recordResult(
          caseName,
          `${tag}:messages`,
          false,
          launchRes.elapsedMs,
          `launch failed: ${(launchRes.stderr || launchRes.stdout).trim().slice(0, 240)}`,
        );
        continue;
      }

      // 1. BEFORE restart.
      const beforeP = await verifyPromptRoundTrip(member, harness, mode, `c5before-${tag}`);

      // 2. DURING restart (synchronize with daemon entering restart / tearing down old PID).
      const duringTok = `tok_c5during_${tag}_${crypto.randomBytes(3).toString('hex')}`;
      const sharedExempt =
        harness === 'codex' && mode === 'headed' ? findPooledCodexAppServerPids(nexusHome) : [];
      const oldPids = findLiveStandinPids(harness, mode);
      const nonSharedOld = oldPids.filter((pid) => !sharedExempt.includes(pid));
      let rstSettled = false;
      const rstPromise = restartAgent(member, `c5rst_${tag}`).finally(() => {
        rstSettled = true;
      });
      // Wait until restart_runtime has passed its idle gate, acquired the restart fence,
      // and torn down the old non-shared stand-in PID while restart is still pending.
      // On timeout or premature settlement, fail without sending the prompt.
      const teardownSync = await waitForRestartTeardownWindow({
        nonSharedOldPids: nonSharedOld,
        isRestartSettled: () => rstSettled,
        timeoutMs: 6_000,
        pollMs: 5,
      });
      const sentWhileRestartInFlight = teardownSync.observedExit && !rstSettled;
      let duringWatch = null;
      let duringRes = null;
      if (sentWhileRestartInFlight) {
        duringWatch = waitForSessionReply(member.sessionId, '', duringTok, {
          nexusHome,
          timeoutMs: 18_000,
        });
        duringRes = await sendPromptFire(member, duringTok, `c5during_${tag}`).catch((e) => ({
          transportError: String(e?.message || e),
        }));
      }
      const { res: rstRes, elapsedMs: rstMs } = await rstPromise;
      await waitMemberPresence(name, 'online', 8_000);
      await waitPidsGone(nonSharedOld, 4_000);
      const newPids = findLiveStandinPids(harness, mode);
      const rstInc = evaluateIncarnationTransition({
        beforePids: oldPids,
        afterPids: newPids,
        expectedCount: expectedStandinCount(harness, mode),
        elapsedMs: rstMs,
        maxMs: 15_000,
        sharedServerPids: sharedExempt,
      });
      const duringReply = duringWatch
        ? await duringWatch
        : { ok: false, detail: teardownSync.reason || 'restart teardown not observed' };

      // 3. WHILE STOPPED (require clean stop + verify exact outcome and matching delivery count).
      const { res: stopRes } = await stopAgent(member, `c5stop_${tag}`).catch((e) => ({
        res: { transportError: String(e?.message || e) },
      }));
      const stopWait = await waitMemberStopped(name, 8_000);
      const durableStopped = checkDurableStoppedState(ctx, name);
      const stoppedTok = `tok_c5stopped_${tag}_${crypto.randomBytes(3).toString('hex')}`;
      const stoppedRes = await sendPromptFire(member, stoppedTok, `c5stopped_${tag}`).catch((e) => ({
        transportError: String(e?.message || e),
      }));

      // 4. AFTER resume.
      const resCmd = runCmd(nexusBin(), ['resume', '--json', name], { timeoutMs: 25_000 });
      const resumed = (await waitMemberPresence(name, 'online', 8_000)).member;
      await sleep(800);
      const afterP = resumed?.presence === 'online'
        ? await verifyPromptRoundTrip(resumed, harness, mode, `c5after-${tag}`)
        : { ok: false, detail: `skipped(presence=${resumed?.presence ?? 'missing'})` };

      const beforeCount = countJournalPromptsContaining(readJournalSince, harness, tCase - 500, beforeP.token);
      const duringCount = countJournalPromptsContaining(readJournalSince, harness, tCase - 500, duringTok);
      const stoppedCount = countJournalPromptsContaining(readJournalSince, harness, tCase - 500, stoppedTok);
      const afterCount = afterP.token
        ? countJournalPromptsContaining(readJournalSince, harness, tCase - 500, afterP.token)
        : 0;

      const duringOutcome = classifyPromptOutcome(duringRes);
      const stoppedOutcome = classifyPromptOutcome(stoppedRes);
      const evalRes = evaluateCase5MessageOutcome({
        beforeOk: beforeP.ok,
        beforeCount,
        restartOk: !rstRes?.error && !rstRes?.transportError && rstInc.ok,
        restartReason: rstRes?.error?.message || rstRes?.transportError || (rstInc.ok ? '' : rstInc.reason),
        sentWhileRestartInFlight,
        teardownSyncReason: teardownSync.reason,
        duringOutcome,
        duringReplyOk: duringReply.ok,
        duringCount,
        stopOk: !stopRes?.error && !stopRes?.transportError,
        stopWaitTimedOut: stopWait.timedOut,
        durableStopped: durableStopped.ok,
        stoppedOutcome,
        stoppedErrorMessage: String(stoppedRes?.error?.message || stoppedRes?.transportError || ''),
        stoppedCount,
        expectedStoppedPolicy: 'refused',
        resumeOk: resCmd.status === 0 && resumed?.presence === 'online',
        afterOk: afterP.ok,
        afterCount,
      });

      recordResult(
        caseName,
        `${tag}:messages`,
        evalRes.ok,
        Date.now() - tCase,
        evalRes.ok
          ? `before=1 during=1(inFlight=true,reply=true) stop=clean whileStopped=${stoppedOutcome}/${stoppedCount}(${String(stoppedRes?.error?.message || 'none').slice(0, 60)}) after=1`
          : `${evalRes.reason} (before=${beforeCount} during=${duringOutcome}/${duringCount} stopErr=${JSON.stringify(stopRes?.error || stopRes?.transportError || null)} stopTimedOut=${stopWait.timedOut} durable=${durableStopped.state} whileStopped=${stoppedOutcome}/${stoppedCount} err=${JSON.stringify(stoppedRes?.error || stoppedRes?.transportError || null)} resumeRc=${resCmd.status} after=${afterCount})`,
      );

      if (resumed?.sessionId) {
        await stopAgent(resumed, `c5clean_${tag}`).catch(() => null);
        await waitMemberStopped(name, 8_000);
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Case 6: Restart of Nexus daemon itself — headed go on (same PID), headless
// come back (<=5s, same identity/session), stopped ones stay stopped.
// ---------------------------------------------------------------------------
export async function runLifecycleCase6DaemonRestart(ctx) {
  const caseName = 'lifecycle-case6-daemon-restart';
  const {
    resetHome,
    startDaemon,
    stopDaemon,
    installPlugins,
    startHub,
    nexusBin,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    findMember,
    verifyPromptRoundTrip,
    recordResult,
  } = ctx;

  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  const headedLive = [];
  const headlessLive = [];
  const stoppedAgents = [];

  for (const harness of HARNESSES) {
    // Headed running agent
    {
      const name = `c6-${harness}-hd-live`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, 'headed', name), { timeoutMs: 30_000 });
      const m = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status === 0 && m?.sessionId) {
        const warm = await verifyPromptRoundTrip(m, harness, 'headed', `c6warm-${name}`);
        const pids = findLiveStandinPids(harness, 'headed');
        headedLive.push({ name, harness, member: m, pidsBefore: pids, warmOk: warm.ok });
      } else {
        recordResult(caseName, `${harness}-headed:seed`, false, launchRes.elapsedMs, (launchRes.stderr || launchRes.stdout).trim().slice(0, 200));
      }
    }
    // Headless running agent
    {
      const name = `c6-${harness}-hl-live`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, 'headless', name), { timeoutMs: 30_000 });
      const m = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status === 0 && m?.sessionId) {
        const warm = await verifyPromptRoundTrip(m, harness, 'headless', `c6warm-${name}`);
        headlessLive.push({ name, harness, member: m, warmOk: warm.ok });
      } else {
        recordResult(caseName, `${harness}-headless:seed`, false, launchRes.elapsedMs, (launchRes.stderr || launchRes.stdout).trim().slice(0, 200));
      }
    }
    // Explicitly stopped agent (must STAY stopped across daemon restart)
    {
      const name = `c6-${harness}-stopped`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, 'headless', name), { timeoutMs: 30_000 });
      const m = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status === 0 && m?.sessionId) {
        await verifyPromptRoundTrip(m, harness, 'headless', `c6warm-${name}`);
        await stopAgent(m, `c6stop_${name}`);
        await waitMemberStopped(name, 8_000);
        stoppedAgents.push({ name, harness, member: m });
      }
    }
  }

  // Restart Nexus daemon itself using `nexus daemon stop` waiting strictly on daemon.pid
  // (NEVER `pkill -x nexus`, which would also kill per-agent `nexus mux-host` processes!).
  const tRestart = Date.now();
  const logOffBefore = ctx.daemonLogSize();
  let daemonPid = 0;
  try {
    daemonPid = Number(fs.readFileSync(path.join(ctx.nexusHome, 'daemon.pid'), 'utf8').trim());
  } catch {}
  runCmd(nexusBin(), ['daemon', 'stop'], { timeoutMs: 15_000 });
  if (daemonPid > 1) {
    await waitPidsGone([daemonPid], 10_000);
  } else {
    await sleep(600);
  }
  fs.rmSync(path.join(ctx.nexusHome, 'daemon-ipc.sock'), { force: true });
  await startDaemon();

  // Wait for boot reconciliation + headless revival (do not exit on stale pre-restart member rows!).
  const deadline = Date.now() + 25_000;
  while (Date.now() < deadline) {
    const newLog = ctx.readDaemonLogSince(logOffBefore);
    const bootDone =
      newLog.includes('startup revival complete') ||
      newLog.includes('post-IPC plugin boot reconciliation complete') ||
      Date.now() - tRestart > 3_500;
    if (bootDone) {
      let ready = true;
      for (const a of headedLive) {
        const m = await findMember(a.name);
        if (!m || m.presence !== 'online') {
          ready = false;
          break;
        }
      }
      for (const a of headlessLive) {
        const m = await findMember(a.name);
        if (!m || m.presence !== 'online' || !ctx.journalSawOpen(a.harness, 'headless', tRestart, true)) {
          ready = false;
          break;
        }
      }
      if (ready) break;
    }
    await sleep(250);
  }
  const reviveMs = Date.now() - tRestart;

  // 6a. Headed agents kept running (same PID survived daemon restart!) and answer prompts.
  for (const a of headedLive) {
    const after = await findMember(a.name);
    const survivedPids = a.pidsBefore.filter(pidAlive);
    const stayedAlive = a.pidsBefore.length > 0 && survivedPids.length === a.pidsBefore.length;
    const sameId = after?.agentId === a.member.agentId && after?.sessionId === a.member.sessionId;
    const p = after?.presence === 'online'
      ? await verifyPromptRoundTrip(after, a.harness, 'headed', `c6post-${a.name}`)
      : { ok: false, detail: `skipped(presence=${after?.presence ?? 'missing'})` };
    const ok = a.warmOk && stayedAlive && sameId && after?.presence === 'online' && p.ok;
    recordResult(
      caseName,
      `${a.harness}-headed:survives-daemon-restart`,
      ok,
      reviveMs,
      ok
        ? `headed process stayed alive across daemon restart (pids=[${survivedPids.join(',')}]) and answered prompt`
        : `warmOk=${a.warmOk} pidsBefore=[${a.pidsBefore.join(',')}] survived=[${survivedPids.join(',')}] sameId=${sameId} presence=${after?.presence} p=${p.detail}`,
    );
  }

  // 6b. Headless agents came back online with same identity+session and answer prompts.
  for (const a of headlessLive) {
    const after = await findMember(a.name);
    const sameId = after?.agentId === a.member.agentId && after?.sessionId === a.member.sessionId;
    const p = after?.presence === 'online'
      ? await verifyPromptRoundTrip(after, a.harness, 'headless', `c6post-${a.name}`)
      : { ok: false, detail: `skipped(presence=${after?.presence ?? 'missing'})` };
    const ok = a.warmOk && sameId && after?.presence === 'online' && p.ok;
    recordResult(
      caseName,
      `${a.harness}-headless:revives-after-daemon-restart`,
      ok,
      reviveMs,
      ok
        ? `headless revived in ${reviveMs}ms same identity+session and answered prompt`
        : `warmOk=${a.warmOk} sameId=${sameId} presence=${after?.presence} p=${p.detail}`,
    );
  }

  // 6c. Stopped agents stayed stopped (never auto-revived).
  await sleep(1_500);
  for (const a of stoppedAgents) {
    const after = await findMember(a.name);
    const durable = checkDurableStoppedState(ctx, a.name);
    const ok = (!after || after.presence !== 'online') && durable.ok;
    recordResult(
      caseName,
      `${a.harness}:stopped-stays-stopped`,
      ok,
      reviveMs,
      ok
        ? `stayed stopped across daemon restart (state=${durable.state})`
        : `unexpectedly revived: presence=${after?.presence} durable=${durable.state}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Pure verification helpers (unit-tested in stop-resume-restart-cases.test.mjs)
// ---------------------------------------------------------------------------
export async function waitForRestartTeardownWindow({
  nonSharedOldPids,
  isRestartSettled,
  isPidAlive = pidAlive,
  timeoutMs = 6_000,
  pollMs = 5,
  nowFn = Date.now,
  sleepFn = sleep,
}) {
  const pids = Array.isArray(nonSharedOldPids) ? nonSharedOldPids : [];
  if (pids.length === 0) {
    return { observedExit: false, exitedPids: [], reason: 'no non-shared old stand-in PID to observe' };
  }
  const deadline = nowFn() + timeoutMs;
  while (true) {
    if (isRestartSettled()) {
      return {
        observedExit: false,
        exitedPids: [],
        reason: 'restart settled before old stand-in PID exit was observed',
      };
    }
    const exitedPids = pids.filter((pid) => !isPidAlive(pid));
    if (exitedPids.length > 0) {
      if (isRestartSettled()) {
        return {
          observedExit: false,
          exitedPids: [],
          reason: 'restart settled before old stand-in PID exit was observed',
        };
      }
      return { observedExit: true, exitedPids, reason: '' };
    }
    if (nowFn() >= deadline) {
      return {
        observedExit: false,
        exitedPids: [],
        reason: `timed out after ${timeoutMs}ms waiting for old stand-in PID(s) [${pids.join(',')}] to exit while restart pending`,
      };
    }
    await sleepFn(pollMs);
  }
}

export function classifyPromptOutcome(res) {
  if (!res || typeof res !== 'object' || res.transportError) {
    return 'transport_error';
  }
  if (res.error) {
    return 'refused';
  }
  return 'accepted';
}

export function evaluateCase5MessageOutcome({
  beforeOk,
  beforeCount,
  restartOk,
  restartReason = '',
  sentWhileRestartInFlight,
  teardownSyncReason = '',
  duringOutcome,
  duringReplyOk,
  duringCount,
  stopOk,
  stopWaitTimedOut,
  durableStopped,
  stoppedOutcome,
  stoppedErrorMessage = '',
  stoppedCount,
  expectedStoppedPolicy = 'refused',
  resumeOk,
  afterOk,
  afterCount,
}) {
  if (!beforeOk || beforeCount !== 1) {
    return { ok: false, reason: `before-restart message failed (ok=${beforeOk}, count=${beforeCount})` };
  }
  if (!restartOk) {
    return { ok: false, reason: `restart failed (${restartReason || 'error'})` };
  }
  if (!sentWhileRestartInFlight) {
    return {
      ok: false,
      reason: teardownSyncReason
        ? `during-restart prompt was not sent while restart was in flight (${teardownSyncReason})`
        : 'during-restart prompt was not sent while restart was in flight',
    };
  }
  if (duringOutcome === 'transport_error') {
    return { ok: false, reason: 'during-restart prompt hit a transport error' };
  }
  if (duringOutcome !== 'accepted' || !duringReplyOk || duringCount !== 1) {
    return {
      ok: false,
      reason: `during-restart message failed (outcome=${duringOutcome}, replyOk=${duringReplyOk}, count=${duringCount})`,
    };
  }
  if (!stopOk) {
    return { ok: false, reason: 'stop before while-stopped send returned an error' };
  }
  if (stopWaitTimedOut) {
    return { ok: false, reason: 'waitMemberStopped timed out before while-stopped send' };
  }
  if (!durableStopped) {
    return { ok: false, reason: 'durable state did not reach stopped/offline before while-stopped send' };
  }
  if (stoppedOutcome === 'transport_error') {
    return { ok: false, reason: `while-stopped prompt hit a transport error (${stoppedErrorMessage})` };
  }
  if (expectedStoppedPolicy === 'refused') {
    if (stoppedOutcome !== 'refused') {
      return {
        ok: false,
        reason: `while-stopped prompt expected refusal but got ${stoppedOutcome} (count=${stoppedCount})`,
      };
    }
    if (!/dead-letter|stopped|offline|unavailable|not running|inactive/i.test(stoppedErrorMessage)) {
      return {
        ok: false,
        reason: `while-stopped refusal lacked stopped/dead-letter reason (${stoppedErrorMessage})`,
      };
    }
    if (stoppedCount !== 0) {
      return {
        ok: false,
        reason: `while-stopped prompt was refused but still delivered (count=${stoppedCount})`,
      };
    }
  } else if (expectedStoppedPolicy === 'accepted') {
    if (stoppedOutcome !== 'accepted') {
      return {
        ok: false,
        reason: `while-stopped prompt expected acceptance but got ${stoppedOutcome} (count=${stoppedCount})`,
      };
    }
    if (stoppedCount === 0) {
      return { ok: false, reason: 'while-stopped prompt was accepted but lost after resume (count=0)' };
    }
    if (stoppedCount !== 1) {
      return { ok: false, reason: `while-stopped prompt was accepted and delivered ${stoppedCount} times` };
    }
  } else {
    return { ok: false, reason: `unknown expectedStoppedPolicy: ${expectedStoppedPolicy}` };
  }
  if (!resumeOk) {
    return { ok: false, reason: 'resume after while-stopped send failed' };
  }
  if (!afterOk || afterCount !== 1) {
    return { ok: false, reason: `after-resume message failed (ok=${afterOk}, count=${afterCount})` };
  }
  return { ok: true, reason: 'ok' };
}

export function cleanDiagnosticStderr(raw, maxLen = 200) {
  const cleaned = String(raw || '')
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line && !/weak version [`']?GLIBC_[\d.]+[`']? not found/i.test(line))
    .join(' | ');
  return cleaned.slice(0, maxLen);
}

export function parseRestartCliJson(stdout) {
  const text = String(stdout || '').trim();
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch {
    const start = text.indexOf('{');
    const end = text.lastIndexOf('}');
    if (start >= 0 && end > start) {
      try {
        return JSON.parse(text.slice(start, end + 1));
      } catch {
        return null;
      }
    }
    return null;
  }
}

function runCmdAsync(cmd, args, opts = {}) {
  const started = Date.now();
  const timeoutMs = opts.timeoutMs ?? 30_000;
  return new Promise((resolve) => {
    const child = spawn(cmd, args, {
      env: { ...process.env, ...(opts.env || {}) },
      cwd: opts.cwd || '/work',
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    let settled = false;
    const finish = (status, signal = null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({
        status: status ?? (signal ? 128 : 1),
        signal,
        stdout,
        stderr,
        elapsedMs: Date.now() - started,
      });
    };
    child.stdout?.on('data', (chunk) => {
      stdout += String(chunk);
    });
    child.stderr?.on('data', (chunk) => {
      stderr += String(chunk);
    });
    child.on('error', (err) => {
      stderr += String(err?.message || err);
      finish(1, null);
    });
    child.on('close', (code, signal) => finish(code, signal));
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {}
      finish(124, 'SIGKILL');
    }, timeoutMs);
  });
}

export function evaluateTerminalAttachOutput({
  output,
  expectedTokens,
  forbidClosed = true,
}) {
  const text = String(output || '');
  if (!text.trim()) {
    return { ok: false, reason: 'empty terminal output (silent timeout)' };
  }
  if (forbidClosed && /connection closed by daemon/i.test(text)) {
    return { ok: false, reason: 'terminal client disconnected (connection closed by daemon)' };
  }
  const tokens = (expectedTokens || []).filter((t) => typeof t === 'string' && t.length > 0);
  if (tokens.length === 0) {
    return { ok: false, reason: 'no expected incarnation markers provided' };
  }
  const matched = tokens.find((tok) => text.includes(tok));
  if (!matched) {
    return {
      ok: false,
      reason: `missing positive terminal output from new incarnation (wanted one of [${tokens.join(', ')}])`,
    };
  }
  return { ok: true, matched };
}

export function isPooledCodexAppServerArgv(argv, nexusHome) {
  if (!Array.isArray(argv) || !nexusHome) return false;
  const scriptIdx = argv.findIndex((arg) => typeof arg === 'string' && path.basename(arg) === 'standin-codex.mjs');
  if (scriptIdx < 0) return false;
  const rest = argv.slice(scriptIdx + 1);
  if (rest[0] !== 'app-server') return false;
  if (rest.includes('--remote')) return false;
  const expectedUri = `unix://${path.join(nexusHome, 'codex-app-server', 'codex.sock')}`;
  let listenUri = null;
  for (let i = 1; i < rest.length; i++) {
    if (rest[i] === '--listen' && typeof rest[i + 1] === 'string') {
      listenUri = rest[i + 1];
      break;
    }
    if (typeof rest[i] === 'string' && rest[i].startsWith('--listen=')) {
      listenUri = rest[i].slice('--listen='.length);
      break;
    }
  }
  return listenUri === expectedUri;
}

function findPooledCodexAppServerPids(nexusHome) {
  const pids = [];
  for (const p of scanProcEntries()) {
    if (isPooledCodexAppServerArgv(p.argv, nexusHome)) {
      pids.push(p.pid);
    }
  }
  return pids;
}

export function evaluateIncarnationTransition({
  beforePids,
  afterPids,
  expectedCount,
  elapsedMs,
  maxMs = FAST_LIMIT_MS,
  sharedServerPids = [],
}) {
  const before = Array.isArray(beforePids) ? beforePids : [];
  const after = Array.isArray(afterPids) ? afterPids : [];
  if (before.length === 0 || after.length === 0) {
    return {
      ok: false,
      reason: `missing live process pids (before=[${before.join(',')}] after=[${after.join(',')}])`,
    };
  }
  if (typeof expectedCount === 'number' && expectedCount > 0 && after.length !== expectedCount) {
    return {
      ok: false,
      reason: `process count mismatch after transition (after=[${after.join(',')}], want ${expectedCount})`,
    };
  }
  const beforeSet = new Set(before);
  const afterSet = new Set(after);
  const sharedSet = new Set(Array.isArray(sharedServerPids) ? sharedServerPids : []);
  const survivingOld = before.filter((p) => afterSet.has(p));
  const disallowedSurviving = survivingOld.filter((p) => !sharedSet.has(p));
  const newlySpawned = after.filter((p) => !beforeSet.has(p));
  if (disallowedSurviving.length > 0 || newlySpawned.length === 0) {
    return {
      ok: false,
      reason: `old process(es) survived transition (before=[${before.join(',')}] after=[${after.join(',')}] surviving=[${disallowedSurviving.join(',')}])`,
    };
  }
  if (typeof elapsedMs !== 'number' || elapsedMs > maxMs) {
    return {
      ok: false,
      reason: `exceeded ${maxMs}ms bound (${elapsedMs}ms)`,
    };
  }
  return { ok: true, newlySpawned, survivingOld };
}

// ---------------------------------------------------------------------------
// Case 8: Refusal carries its reason, and terminal re-attaches after restart
// ---------------------------------------------------------------------------
export async function runLifecycleCase8RefusalAndTerminal(ctx, { includeOpenReconnect = false } = {}) {
  const caseName = includeOpenReconnect
    ? 'lifecycle-case8-open-terminal-reconnect'
    : 'lifecycle-case8-refusal-and-terminal';
  const {
    resetHome,
    startDaemon,
    installPlugins,
    startHub,
    nexusBin,
    runCmd,
    launchArgsFor,
    waitMemberPresence,
    waitMemberStopped,
    verifyPromptRoundTrip,
    recordResult,
    nexusHome,
  } = ctx;

  resetHome();
  await startDaemon();
  installPlugins(['mcp-hub']);
  await startHub('healthy');

  if (!includeOpenReconnect) {
    // 8a. Refusal carries explicit plain reason on headed Claude/Agy with composer draft.
    for (const harness of HARNESSES.filter((h) => h === 'claude' || h === 'agy')) {
      const name = `c8-refuse-${harness}`;
      const launchRes = runCmd(nexusBin(), launchArgsFor(harness, 'headed', name), { timeoutMs: 30_000 });
      const member = (await waitMemberPresence(name, 'online', 8_000)).member;
      if (launchRes.status !== 0 || !member?.sessionId) {
        recordResult(caseName, `${harness}-headed:refusal-carries-reason`, false, launchRes.elapsedMs, 'launch failed');
        continue;
      }

      const warm = await verifyPromptRoundTrip(member, harness, 'headed', `c8warm-${harness}`);
      const draftWatch = waitForSessionReply(member.sessionId, 'draft-ready', '', {
        nexusHome,
        timeoutMs: 10_000,
      });
      await sendPromptFire(member, '[enter-draft:unsent operator draft]', `c8draft_${harness}`);
      const ready = await draftWatch;
      await sleep(300);
      const { res: rstRes, elapsedMs } = await restartAgent(member, `c8refuse_${harness}`);
      const errMsg = String(rstRes.error?.message || '');
      const hasReason = Boolean(rstRes.error) && /draft|typing|composer/i.test(errMsg);
      recordResult(
        caseName,
        `${harness}-headed:refusal-carries-reason`,
        warm.ok && ready.ok && hasReason,
        elapsedMs,
        hasReason
          ? `refusal carries clear reason: ${errMsg.slice(0, 140)}`
          : `warm=${warm.ok} ready=${ready.ok} err=${JSON.stringify(rstRes.error || null)}`,
      );

      await stopAgent(member, `c8refuse_clean_${harness}`).catch(() => null);
      await waitMemberStopped(name, 8_000);
    }
  }

  // Across all headed harnesses: verify mux-host swap + incarnation transition, and either
  // live already-open reconnect (includeOpenReconnect=true) or fresh attach to the new
  // incarnation (includeOpenReconnect=false, default automatic CI gate).
  for (const harness of HARNESSES) {
    const name = `c8-term-${harness}`;
    const tag = `${harness}-headed`;
    const launchRes = runCmd(nexusBin(), launchArgsFor(harness, 'headed', name), { timeoutMs: 30_000 });
    const member = (await waitMemberPresence(name, 'online', 8_000)).member;
    if (launchRes.status !== 0 || !member?.sessionId) {
      recordResult(
        caseName,
        includeOpenReconnect ? `${tag}:open-terminal-reconnects` : `${tag}:fresh-attach-new-incarnation`,
        false,
        launchRes.elapsedMs,
        'launch failed',
      );
      continue;
    }

    const prePrompt = await verifyPromptRoundTrip(member, harness, 'headed', `c8pre-${harness}`);
    if (!prePrompt.ok) {
      recordResult(
        caseName,
        includeOpenReconnect ? `${tag}:open-terminal-reconnects` : `${tag}:fresh-attach-new-incarnation`,
        false,
        prePrompt.elapsedMs,
        `pre-prompt failed: ${prePrompt.detail}`,
      );
      await stopAgent(member, `c8pre_clean_${harness}`).catch(() => null);
      await waitMemberStopped(name, 8_000);
      continue;
    }

    const t0 = Date.now();
    const pidsBefore = findLiveStandinPids(harness, 'headed');
    const sharedBefore = harness === 'codex' ? findPooledCodexAppServerPids(nexusHome) : [];
    const muxBefore = findLiveMuxHosts().map((m) => m.pid);

    let openClient = null;
    let openClientOut = '';
    let openClientExit = null;
    let sawOldIncarnation = false;
    let openOutLenBeforeRestart = 0;

    if (includeOpenReconnect) {
      openClient = spawn(
        'script',
        ['-q', '-e', '-c', `${nexusBin()} attach ${member.sessionId}`, '/dev/null'],
        { env: { ...process.env, NEXUS_HOME: nexusHome }, stdio: ['pipe', 'pipe', 'pipe'] },
      );
      openClient.stdout.on('data', (chunk) => { openClientOut += chunk.toString('utf8'); });
      openClient.stderr.on('data', (chunk) => { openClientOut += chunk.toString('utf8'); });
      openClient.on('exit', (code, sig) => { openClientExit = { code, sig }; });

      const oldAttachDeadline = Date.now() + 4_000;
      while (Date.now() < oldAttachDeadline && openClientExit === null) {
        if (openClientOut.includes('mux terminal') || openClientOut.includes(`standin-${harness}`) || openClientOut.includes(prePrompt.token)) {
          break;
        }
        await sleep(100);
      }
      sawOldIncarnation =
        openClientOut.includes(`standin-${harness}`) ||
        openClientOut.includes(prePrompt.token) ||
        openClientOut.includes('mux terminal');
      openOutLenBeforeRestart = openClientOut.length;
    }

    const tRst = Date.now();
    const { res: rstOk } = await restartAgent(member, `c8reattach_${harness}`);
    const after = (await waitMemberPresence(name, 'online', 8_000)).member;
    const rstMs = Date.now() - tRst;
    const nonSharedOld = pidsBefore.filter((pid) => !sharedBefore.includes(pid));
    await waitPidsGone(nonSharedOld, 4_000);
    const pidsAfter = findLiveStandinPids(harness, 'headed');
    const oldMuxGone = await waitPidsGone(muxBefore, 4_000);
    const muxAfter = findLiveMuxHosts().map((m) => m.pid);
    const newMuxSpawned = muxAfter.length === 1 && !muxBefore.includes(muxAfter[0]);
    const incCheck = evaluateIncarnationTransition({
      beforePids: pidsBefore,
      afterPids: pidsAfter,
      expectedCount: expectedStandinCount(harness, 'headed'),
      elapsedMs: rstMs,
      maxMs: FAST_LIMIT_MS,
      sharedServerPids: sharedBefore,
    });

    const pAfter = after?.presence === 'online'
      ? await verifyPromptRoundTrip(after, harness, 'headed', `c8post-${harness}`)
      : { ok: false, token: '', detail: `skipped(presence=${after?.presence ?? 'missing'})` };

    if (includeOpenReconnect && openClient) {
      await sleep(600);
      const postRestartClientOut = openClientOut.slice(openOutLenBeforeRestart);
      const clientStayedAlive = openClientExit === null;
      try { openClient.kill('SIGTERM'); } catch {}
      await sleep(200);

      const liveReconnectEval = evaluateTerminalAttachOutput({
        output: postRestartClientOut,
        expectedTokens: [pAfter.token].filter(Boolean),
        forbidClosed: true,
      });
      const liveReconnectOk =
        !rstOk.error &&
        oldMuxGone.ok &&
        newMuxSpawned &&
        incCheck.ok &&
        sawOldIncarnation &&
        clientStayedAlive &&
        pAfter.ok &&
        liveReconnectEval.ok;
      recordResult(
        caseName,
        `${tag}:open-terminal-reconnects`,
        liveReconnectOk,
        Date.now() - t0,
        liveReconnectOk
          ? `open attach client stayed connected across mux-host swap (${muxBefore.join(',')}->${muxAfter.join(',')}, ${rstMs}ms) and rendered new incarnation token ${pAfter.token}`
          : `rstErr=${JSON.stringify(rstOk.error || null)} inc=${incCheck.ok ? 'ok' : incCheck.reason} sawOld=${sawOldIncarnation} stayedAlive=${clientStayedAlive} exit=${JSON.stringify(openClientExit)} eval=${liveReconnectEval.ok ? 'ok' : liveReconnectEval.reason} postOut=${JSON.stringify(postRestartClientOut.slice(-180))}`,
      );
    } else {
      const freshStart = Date.now();
      let freshOut = '';
      const freshClient = spawn(
        'script',
        ['-q', '-e', '-c', `${nexusBin()} attach ${member.sessionId}`, '/dev/null'],
        { env: { ...process.env, NEXUS_HOME: nexusHome }, stdio: ['pipe', 'pipe', 'pipe'] },
      );
      freshClient.stdout.on('data', (chunk) => { freshOut += chunk.toString('utf8'); });
      freshClient.stderr.on('data', (chunk) => { freshOut += chunk.toString('utf8'); });
      const freshPrompt = after?.presence === 'online'
        ? await verifyPromptRoundTrip(after, harness, 'headed', `c8fresh-${harness}`)
        : { ok: false, token: '', detail: `skipped(presence=${after?.presence ?? 'missing'})` };
      const newPidMarkers = (incCheck.newlySpawned || []).map((pid) => `pid=${pid}`);
      const freshDeadline = Date.now() + 4_000;
      while (Date.now() < freshDeadline) {
        if (
          (freshPrompt.token && freshOut.includes(freshPrompt.token)) ||
          newPidMarkers.some((marker) => freshOut.includes(marker))
        ) {
          break;
        }
        await sleep(100);
      }
      try { freshClient.kill('SIGTERM'); } catch {}
      await sleep(150);

      const freshEval = evaluateTerminalAttachOutput({
        output: freshOut,
        expectedTokens: [freshPrompt.token, pAfter.token, ...newPidMarkers].filter(Boolean),
        forbidClosed: true,
      });
      const freshOk = !rstOk.error && oldMuxGone.ok && newMuxSpawned && incCheck.ok && freshPrompt.ok && freshEval.ok;
      recordResult(
        caseName,
        `${tag}:fresh-attach-new-incarnation`,
        freshOk,
        Date.now() - freshStart,
        freshOk
          ? `fresh attach rendered new incarnation output (${freshEval.matched}) after mux-host swap (${muxBefore.join(',')}->${muxAfter.join(',')}, ${rstMs}ms)`
          : `rstErr=${JSON.stringify(rstOk.error || null)} oldMuxAlive=[${oldMuxGone.alive.join(',')}] muxAfter=[${muxAfter.join(',')}] inc=${incCheck.ok ? 'ok' : incCheck.reason} freshPrompt=${freshPrompt.detail} eval=${freshEval.ok ? 'ok' : freshEval.reason} out=${JSON.stringify(freshOut.slice(-180))}`,
      );
    }

    await stopAgent(after || member, `c8clean_${harness}`).catch(() => null);
    await waitMemberStopped(name, 8_000);
  }
}

export async function runLifecycleCase8OpenTerminalReconnect(ctx) {
  return runLifecycleCase8RefusalAndTerminal(ctx, { includeOpenReconnect: true });
}

// ---------------------------------------------------------------------------
// Case 9: Lifecycle with Gateway OFF and ALL security enforcement switches ON
// ---------------------------------------------------------------------------
function shellQuote(arg) {
  return `'${String(arg).replace(/'/g, `'\\''`)}'`;
}

function runInOperatorPty(cmdLine, env, timeoutMs = 35_000) {
  const started = Date.now();
  const res = spawnSync('script', ['-q', '-e', '-c', 'bash -i', '/dev/null'], {
    input: `${cmdLine}\nprintf '__PTY_RC=%s__\\n' "$?"\nexit\n`,
    encoding: 'utf8',
    timeout: timeoutMs,
    env: { ...process.env, ...env },
    cwd: '/work',
  });
  const out = `${res.stdout || ''}\n${res.stderr || ''}`;
  const m = out.match(/__PTY_RC=(\d+)__/);
  return {
    status: m ? Number(m[1]) : (res.status ?? 1),
    stdout: out,
    elapsedMs: Date.now() - started,
  };
}

function runIpcInOperatorPty(callObj, env, timeoutMs = 30_000) {
  const rpcPath = path.join(path.dirname(new URL(import.meta.url).pathname), 'rpc.mjs');
  const script = `import { rpc } from ${JSON.stringify(rpcPath)}; const r = await rpc(${JSON.stringify(callObj)}, { timeoutMs: ${timeoutMs - 3000} }); process.stdout.write('__RPC_JSON=' + JSON.stringify(r) + '__\\n');`;
  const r = runInOperatorPty(`node --input-type=module -e ${shellQuote(script)}`, env, timeoutMs);
  const m = r.stdout.match(/__RPC_JSON=(\{[^\r\n]*\})__/);
  if (m) {
    try {
      return { res: JSON.parse(m[1]), elapsedMs: r.elapsedMs };
    } catch {}
  }
  return { res: { error: { code: -1, message: `pty rpc failed (rc=${r.status}): ${r.stdout.slice(-260)}` } }, elapsedMs: r.elapsedMs };
}

export async function runLifecycleCase9GatewayOffEnforced(ctx) {
  const caseName = 'lifecycle-case9-gateway-off';
  const {
    resetHome,
    nexusBin,
    launchArgsFor,
    recordResult,
    nexusHome,
  } = ctx;

  resetHome();
  const enforcedEnv = {
    NEXUS_HOME: nexusHome,
    NEXUS_GATEWAY_BIN: '',
    NEXUS_GATEWAY_ENABLED: '0',
    NEXUS_ENFORCE_PROCESS_ANCESTRY: '1',
    NEXUS_ENFORCE_SESSION_KEY_PROOF: '1',
    NEXUS_ENFORCE_OPERATOR_TTY: '1',
    NEXUS_ENFORCE_PROVENANCE_KIND: '1',
    NEXUS_ENFORCE_SCRIPT_IDENTITY: '1',
    NEXUS_ENFORCE_SCRIPT_ENVELOPE: '1',
    NEXUS_ENFORCE_SESSION_MINT: '1',
    NEXUS_ENFORCE_SESSION_SUCCESSION: '1',
    NEXUS_ENFORCE_FORK_ISOLATION: '1',
    NEXUS_ENFORCE_WORKSPACE_CWD: '1',
  };

  // Start daemon directly in background so non-TTY start wrapper cannot fail on its own status poll.
  const dlogPath = path.join(nexusHome, 'daemon.log');
  const dlogFd = fs.openSync(dlogPath, 'a');
  const daemonChild = spawn(nexusBin(), ['daemon', 'run'], {
    env: { ...process.env, ...enforcedEnv },
    stdio: ['ignore', dlogFd, dlogFd],
    detached: true,
  });
  fs.closeSync(dlogFd);
  daemonChild.unref();

  try {
    const tBoot = Date.now();
    const epPath = path.join(nexusHome, 'daemon-ipc-endpoint.json');
    const sockPath = path.join(nexusHome, 'daemon-ipc.sock');
    let ready = false;
    while (Date.now() - tBoot < 15_000) {
      if (fs.existsSync(epPath) && fs.existsSync(sockPath)) {
        const statusPty = runInOperatorPty(`${shellQuote(nexusBin())} daemon status`, enforcedEnv, 10_000);
        if (statusPty.status === 0 && !/operator authority refused/i.test(statusPty.stdout) && /daemon:\s+running/i.test(statusPty.stdout)) {
          ready = true;
          break;
        }
      }
      await sleep(250);
    }
    if (!ready) {
      const tail = fs.existsSync(dlogPath) ? fs.readFileSync(dlogPath, 'utf8').slice(-400) : '';
      recordResult(caseName, 'daemon-start-enforced', false, Date.now() - tBoot, `daemon not ready under all 10 NEXUS_ENFORCE_*: ${tail}`);
      return;
    }

    // Verify negative security gate: non-TTY local-operator IPC MUST be refused when NEXUS_ENFORCE_OPERATOR_TTY=1.
    const nonTtyProbe = await rpc({ mode: 'query', method: 'members', params: {} }, { timeoutMs: 4_000 }).catch((e) => ({ error: { message: String(e) } }));
    const nonTtyRefused = Boolean(nonTtyProbe?.error) && /operator authority refused|no_controlling_tty/i.test(String(nonTtyProbe.error.message || ''));
    recordResult(
      caseName,
      'enforce-non-tty-refused',
      nonTtyRefused,
      0,
      nonTtyRefused
        ? `non-TTY local-operator call properly refused: ${String(nonTtyProbe.error.message).slice(0, 140)}`
        : `expected refusal for non-TTY caller under NEXUS_ENFORCE_OPERATOR_TTY=1, got: ${JSON.stringify(nonTtyProbe).slice(0, 180)}`,
    );

    // Verify Gateway is truly OFF (no process, no gateway.json, port 4100 closed).
    {
      const gwProc = spawnSync('pgrep', ['-f', 'nexus-gateway'], { encoding: 'utf8' });
      const gwRunning = gwProc.status === 0 && (gwProc.stdout || '').trim().length > 0;
      const gwFile = fs.existsSync(path.join(nexusHome, 'gateway.json'));
      let portClosed = false;
      try {
        await fetch('http://127.0.0.1:4100/api/v1/health', { signal: AbortSignal.timeout(800) });
      } catch {
        portClosed = true;
      }
      const gwOffOk = !gwRunning && !gwFile && portClosed;
      recordResult(
        caseName,
        'verify-gateway-off',
        gwOffOk,
        0,
        gwOffOk
          ? 'Gateway confirmed OFF (0 processes, no gateway.json, :4100 closed) with all 10 NEXUS_ENFORCE_* switches ON'
          : `gwRunning=${gwRunning} gwFile=${gwFile} portClosed=${portClosed}`,
      );
      if (!gwOffOk) return;
    }

    const ptyFindMember = (name) => {
      const { res } = runIpcInOperatorPty({ mode: 'query', method: 'members', params: {} }, enforcedEnv, 10_000);
      const list = Array.isArray(res?.result) ? res.result : Array.isArray(res?.result?.members) ? res.result.members : [];
      return list.find((m) => m.name === name) || null;
    };
    const ptyWaitOnline = async (name, timeoutMs = 8_000) => {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        const m = ptyFindMember(name);
        if (m && m.presence === 'online') return m;
        await sleep(250);
      }
      return ptyFindMember(name);
    };
    const ptyWaitStopped = async (name, timeoutMs = 8_000) => {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        const m = ptyFindMember(name);
        if (!m || m.presence !== 'online') return true;
        await sleep(250);
      }
      return false;
    };
    const ackPrefixFor = (harness, mode) => {
      if (mode === 'headless') return 'standin-ack:';
      if (harness === 'codex') return 'standin-codex-ack:';
      if (harness === 'opencode') return 'standin-opencode-ack:';
      return 'standin-tui-ack:';
    };
    const ptyPrompt = async (member, harness, mode, tag) => {
      const tok = `tok_${tag}_${crypto.randomBytes(3).toString('hex')}`;
      const waitP = waitForSessionReply(member.sessionId, ackPrefixFor(harness, mode), tok, { nexusHome, timeoutMs: 12_000 });
      const { res } = runIpcInOperatorPty(
        {
          mode: 'command',
          commandId: `cmd_${tag}_${Date.now()}`,
          kind: 'harness.prompt',
          params: {
            name: member.name,
            agentId: member.agentId,
            expectedSessionId: member.sessionId,
            text: `Reply with ${tok}`,
            clientMessageId: `cm_${tag}_${crypto.randomBytes(3).toString('hex')}`,
          },
        },
        enforcedEnv,
        15_000,
      );
      if (res?.error) return { ok: false, detail: `prompt err=${res.error.message}` };
      const r = await waitP;
      return r.ok ? { ok: true, detail: `replied(${tok})` } : { ok: false, detail: 'reply timeout' };
    };

    for (const harness of HARNESSES) {
      for (const mode of MODES) {
        const name = `c9-${harness}-${mode}`;
        const tag = `${harness}-${mode}`;
        const t0 = Date.now();
        const launchCmd = [nexusBin(), ...launchArgsFor(harness, mode, name)].map(shellQuote).join(' ');
        const launchRes = runInOperatorPty(launchCmd, enforcedEnv, 30_000);
        const m = await ptyWaitOnline(name, 8_000);
        if (launchRes.status !== 0 || !m?.sessionId) {
          recordResult(
            caseName,
            `${tag}:gw-off-enforced`,
            false,
            Date.now() - t0,
            `launch failed under gateway-off+enforced (rc=${launchRes.status}): ${launchRes.stdout.slice(-220)}`,
          );
          continue;
        }

        const wantCount = expectedStandinCount(harness, mode);
        const p1 = await ptyPrompt(m, harness, mode, `c9p1_${tag}`);
        const pidsBeforeRestart = findLiveStandinPids(harness, mode);
        const sharedBeforeRestart = harness === 'codex' && mode === 'headed' ? findPooledCodexAppServerPids(nexusHome) : [];
        const tRestart = Date.now();
        const { res: rstRes } = runIpcInOperatorPty(
          {
            mode: 'command',
            commandId: `cmd_c9rst_${tag}_${Date.now()}`,
            kind: 'harness.restart',
            params: { sessionId: m.sessionId },
          },
          enforcedEnv,
          25_000,
        );
        const mRst = await ptyWaitOnline(name, 8_000);
        const restartMs = Date.now() - tRestart;
        await waitPidsGone(pidsBeforeRestart.filter((p) => !sharedBeforeRestart.includes(p)), 4_000);
        const pidsAfterRestart = findLiveStandinPids(harness, mode);
        const restartInc = evaluateIncarnationTransition({
          beforePids: pidsBeforeRestart,
          afterPids: pidsAfterRestart,
          expectedCount: wantCount,
          elapsedMs: restartMs,
          maxMs: FAST_LIMIT_MS,
          sharedServerPids: sharedBeforeRestart,
        });
        const sameIdAfterRestart = Boolean(mRst?.agentId === m.agentId && mRst?.sessionId === m.sessionId);
        const p2 = mRst?.presence === 'online' ? await ptyPrompt(mRst, harness, mode, `c9p2_${tag}`) : { ok: false, detail: 'offline after restart' };

        const pidsBeforeStop = findLiveStandinPids(harness, mode);
        const sharedBeforeStop = harness === 'codex' && mode === 'headed' ? findPooledCodexAppServerPids(nexusHome) : [];
        const { res: stopRes } = runIpcInOperatorPty(
          {
            mode: 'command',
            commandId: `cmd_c9stop_${tag}_${Date.now()}`,
            kind: 'harness.stop',
            params: { sessionId: (mRst || m).sessionId },
          },
          enforcedEnv,
          20_000,
        );
        const offOk = await ptyWaitStopped(name, 8_000);
        await waitPidsGone(pidsBeforeStop.filter((p) => !sharedBeforeStop.includes(p)), 4_000);
        const tResume = Date.now();
        const resCmd = runInOperatorPty(`${shellQuote(nexusBin())} resume --json ${shellQuote(name)}`, enforcedEnv, 25_000);
        const mRes = await ptyWaitOnline(name, 8_000);
        const resumeMs = Date.now() - tResume;
        const pidsAfterResume = findLiveStandinPids(harness, mode);
        const resumeInc = evaluateIncarnationTransition({
          beforePids: pidsBeforeStop,
          afterPids: pidsAfterResume,
          expectedCount: wantCount,
          elapsedMs: resumeMs,
          maxMs: FAST_LIMIT_MS,
          sharedServerPids: sharedBeforeStop,
        });
        const sameIdAfterResume = Boolean(mRes?.agentId === m.agentId && mRes?.sessionId === m.sessionId);
        const p3 = mRes?.presence === 'online' ? await ptyPrompt(mRes, harness, mode, `c9p3_${tag}`) : { ok: false, detail: 'offline after resume' };

        const ok =
          p1.ok &&
          !rstRes?.error &&
          restartInc.ok &&
          sameIdAfterRestart &&
          p2.ok &&
          !stopRes?.error &&
          offOk &&
          resCmd.status === 0 &&
          resumeInc.ok &&
          sameIdAfterResume &&
          p3.ok;

        recordResult(
          caseName,
          `${tag}:gw-off-enforced`,
          ok,
          Date.now() - t0,
          ok
            ? `launch -> prompt -> restart(${restartMs}ms, pids [${pidsBeforeRestart.join(',')}]->[${pidsAfterRestart.join(',')}]) -> stop -> resume(${resumeMs}ms, pids [${pidsBeforeStop.join(',')}]->[${pidsAfterResume.join(',')}]) passed with Gateway OFF + all 10 NEXUS_ENFORCE_* ON`
            : `p1=${p1.detail} rstErr=${JSON.stringify(rstRes?.error || null)} rstInc=${restartInc.ok ? `${restartMs}ms` : restartInc.reason} sameIdRst=${sameIdAfterRestart} p2=${p2.detail} stopErr=${JSON.stringify(stopRes?.error || null)} offOk=${offOk} resumeRc=${resCmd.status} resInc=${resumeInc.ok ? `${resumeMs}ms` : resumeInc.reason} sameIdRes=${sameIdAfterResume} p3=${p3.detail}`,
        );

        runIpcInOperatorPty(
          {
            mode: 'command',
            commandId: `cmd_c9clean_${tag}_${Date.now()}`,
            kind: 'harness.stop',
            params: { sessionId: (mRes || mRst || m).sessionId },
          },
          enforcedEnv,
          15_000,
        );
        await ptyWaitStopped(name, 6_000);
      }
    }
  } finally {
    try {
      process.kill(daemonChild.pid, 'SIGTERM');
    } catch {}
    await sleep(600);
  }
}
