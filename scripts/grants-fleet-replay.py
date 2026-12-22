#!/usr/bin/env python3
"""T-1923 Slice 3 real-fleet read-only replay gate.

Reads a live `$NEXUS_HOME/nexus.db` strictly in read-only mode (`mode=ro`) to extract
identity IDs only (NEVER reads or prints secrets, tokens, or transcripts), copies
`$NEXUS_HOME/mcp-hub/grants.json` (if present) into a private temporary directory, and
replays the exact `nexus-mcp-hub --plugin-rpc mcp.hub.control` migration + grant
evaluation against that temp copy.

Asserts:
1. 100% identical effective access for EVERY real identity across EVERY provider/tool for
   both `local` and `remote` origins before vs after migration.
2. ZERO `would_deny` for EVERY real identity on the fleet after migration.
3. ZERO remote escalation (`remote` stays denied unless explicitly allowed pre-migration).
4. Idempotent 2nd migration (`migrated: false`, identical revision).
5. Brand-new post-migration identity logs `would_deny` in Log-Only mode (`enforceDenyAll: false`)
   and is refused (`default_deny_all`) once per-gap / global enforcement is enabled.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

PROVIDERS = [
    ("nexus_bus", ["send", "inbox", "members", "threads"]),
    ("memory", ["search", "get"]),
    ("inbox", ["list", "search", "read"]),
    ("playwright", ["browser_snapshot", "browser_click"]),
    ("chrome_devtools", ["list_pages", "evaluate_script"]),
]


def collect_readonly_identity_ids(nexus_home: Path) -> list[str]:
    db_path = nexus_home / "nexus.db"
    if not db_path.is_file():
        raise RuntimeError(f"nexus.db not found at {db_path}")
    ids: set[str] = set()
    uri = db_path.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    try:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
            )
        }
        if "agents" in tables:
            for (aid,) in conn.execute(
                "SELECT DISTINCT agent_id FROM agents WHERE agent_id IS NOT NULL AND agent_id != ''"
            ):
                ids.add(str(aid).strip())
        if "identities_agents" in tables:
            for (aid,) in conn.execute(
                "SELECT DISTINCT agent_id FROM identities_agents WHERE agent_id IS NOT NULL AND agent_id != ''"
            ):
                ids.add(str(aid).strip())
        if "identities_directory_v1" in tables:
            for (aid,) in conn.execute(
                "SELECT DISTINCT agent_id FROM identities_directory_v1 WHERE agent_id IS NOT NULL AND agent_id != ''"
            ):
                ids.add(str(aid).strip())
    finally:
        conn.close()
    return sorted(i for i in ids if i)


def call_hub_rpc(hub_bin: Path, state_dir: Path, op: str, payload: dict) -> dict:
    req = {
        "jsonrpc": "2.0",
        "id": f"replay-{op}",
        "method": "mcp.hub.control",
        "params": {"op": op, "payload": payload},
    }
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in (
            "NEXUS_CLIENT_KEY",
            "NEXUS_AGENT_ID",
            "NEXUS_SESSION_ID",
            "NEXUS_RUNTIME_ID",
            "NEXUS_MCP_HUB_ENFORCE_DENY_ALL",
        )
    }
    proc = subprocess.run(
        [
            str(hub_bin),
            "--state-dir",
            str(state_dir),
            "--plugin-rpc",
            "mcp.hub.control",
        ],
        input=json.dumps(req) + "\n",
        text=True,
        capture_output=True,
        env=env,
        timeout=15,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"hub RPC {op} failed (rc={proc.returncode}): {proc.stderr.strip()}"
        )
    resp = json.loads(proc.stdout.strip())
    if "error" in resp and resp["error"] is not None:
        raise RuntimeError(f"hub RPC {op} returned error: {resp['error']}")
    return resp["result"]


def eval_grants_doc(doc: dict, agent_id: str, origin: str, provider: str, tool: str) -> tuple[bool, bool, str]:
    grants = doc.get("grants", [])
    def resolve_tier(target: str):
        matches = [
            g for g in grants
            if g.get("agentId") == agent_id
            and g.get("target") == target
            and (g.get("originScope") is None or g.get("originScope") == origin)
        ]
        if not matches:
            return None
        if any(g.get("effect") == "deny" for g in matches):
            return "deny"
        return "allow"

    for target, label in [(f"{provider}/{tool}", "tool"), (provider, "provider"), ("*", "wildcard")]:
        eff = resolve_tier(target)
        if eff is not None:
            return (eff == "allow", False, f"explicit_{label}_{eff}")

    if origin == "remote":
        return (False, False, "remote_default_deny")

    policy = doc.get("defaultPolicy", "allow_local")
    if policy == "allow_local":
        return (True, False, "default_allow_local")

    enforced = bool(doc.get("enforceDenyAll", False)) or (
        provider in (doc.get("enforceDenyAllProviders") or [])
    )
    if enforced:
        return (False, False, "default_deny_all")
    return (True, True, "would_deny_default_deny_all")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nexus-home", default=os.path.expanduser("~/.nexus"))
    parser.add_argument("--hub-bin", required=True, help="Path to compiled nexus-mcp-hub binary")
    args = parser.parse_args()

    nexus_home = Path(args.nexus_home)
    hub_bin = Path(args.hub_bin)
    if not hub_bin.is_file():
        raise RuntimeError(f"nexus-mcp-hub binary not found at {hub_bin}")

    identity_ids = collect_readonly_identity_ids(nexus_home)
    if not identity_ids:
        raise RuntimeError("no identities found in nexus.db")

    with tempfile.TemporaryDirectory(prefix="t1923-s3-fleet-replay-") as tmpdir:
        state_dir = Path(tmpdir) / "mcp-hub"
        state_dir.mkdir(mode=0o700)
        src_grants = nexus_home / "mcp-hub" / "grants.json"
        if src_grants.is_file():
            shutil.copy2(src_grants, state_dir / "grants.json")

        before_doc = call_hub_rpc(hub_bin, state_dir, "grants.list", {})
        before_matrix = {
            (aid, origin, prov, tool): eval_grants_doc(before_doc, aid, origin, prov, tool)
            for aid in identity_ids
            for origin in ("local", "remote")
            for prov, tools in PROVIDERS
            for tool in tools
        }

        mig1 = call_hub_rpc(
            hub_bin,
            state_dir,
            "grants.migrate_deny_all",
            {"identityIds": identity_ids, "actor": "replay:t1923-slice3"},
        )
        assert mig1["migrated"] is True, f"expected migrated=true: {mig1}"
        assert mig1["defaultPolicy"] == "deny_all", f"expected deny_all: {mig1}"
        assert mig1["enforceDenyAll"] is False, f"enforcement must stay OFF by default: {mig1}"
        assert mig1["migrationVersion"] == 1

        after_doc = call_hub_rpc(hub_bin, state_dir, "grants.list", {})
        would_deny_hits = 0
        mismatches = 0
        for key, (before_allowed, _, _) in before_matrix.items():
            after_allowed, after_would_deny, after_reason = eval_grants_doc(after_doc, *key)
            if after_allowed != before_allowed:
                mismatches += 1
            if after_would_deny:
                would_deny_hits += 1
            if key[1] == "remote" and not before_allowed and after_allowed:
                raise AssertionError(f"remote escalation detected for {key}: {after_reason}")
        assert mismatches == 0, f"access parity mismatches: {mismatches}"
        assert would_deny_hits == 0, f"migrated live identities must have ZERO would_deny: {would_deny_hits}"

        # Idempotent 2nd run.
        mig2 = call_hub_rpc(
            hub_bin,
            state_dir,
            "grants.migrate_deny_all",
            {"identityIds": identity_ids, "actor": "replay:t1923-slice3"},
        )
        assert mig2["migrated"] is False and mig2["revision"] == mig1["revision"]

        # Brand-new post-migration identity -> would_deny in Log-Only, denied when Enforce flipped on.
        new_id = "a_post_migration_probe"
        lo_allowed, lo_would_deny, lo_reason = eval_grants_doc(after_doc, new_id, "local", "memory", "search")
        assert lo_allowed is True and lo_would_deny is True and lo_reason == "would_deny_default_deny_all"

        call_hub_rpc(
            hub_bin,
            state_dir,
            "grants.enforcement",
            {"enforceDenyAll": True, "actor": "replay:t1923-slice3"},
        )
        enf_doc = call_hub_rpc(hub_bin, state_dir, "grants.list", {})
        enf_allowed, _, enf_reason = eval_grants_doc(enf_doc, new_id, "local", "memory", "search")
        assert enf_allowed is False and enf_reason == "default_deny_all"

        # Every migrated live identity STILL matches 100% even under enforced DenyAll!
        for key, (before_allowed, _, _) in before_matrix.items():
            enf_live_allowed, enf_live_wd, _ = eval_grants_doc(enf_doc, *key)
            assert enf_live_allowed == before_allowed and not enf_live_wd, f"enforced mismatch for {key}"

    total_checks = len(before_matrix)
    print(
        json.dumps(
            {
                "ok": True,
                "identitiesChecked": len(identity_ids),
                "matrixChecks": total_checks,
                "mismatches": 0,
                "wouldDenyOnFleet": 0,
                "idempotent": True,
                "enforceDenyAllDefault": False,
                "newIdentityLogOnlyWouldDeny": True,
                "newIdentityEnforcedDenied": True,
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
