import { describe, expect, it } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { canonicalKind, dottedEntityKind, isSystemKind, parseEntityKind } from "@shared/entityKind";
import { authorize, isHumanOperator, isOperatorControlCaller } from "./authorize";
import { historyRowsToPaneMessages } from "../../modules/pane/messageHistory";
import type { GatewayCallerIdentity } from "../api/http";

describe("Kind (agent | human | system) + ACL + legacy read-compat", () => {
  it("parses canonical system alongside legacy notification/app and normalizes canonically", () => {
    expect(parseEntityKind("system")).toEqual({ kind: Kind.System, locality: Locality.Local });
    expect(parseEntityKind("local.system")).toEqual({ kind: Kind.System, locality: Locality.Local });
    expect(dottedEntityKind(Locality.Local, Kind.System)).toBe("local.system");

    expect(canonicalKind(Kind.System)).toBe(Kind.System);
    expect(canonicalKind(Kind.Notification)).toBe(Kind.System);
    expect(canonicalKind(Kind.Human)).toBe(Kind.Human);
    expect(canonicalKind(Kind.App)).toBe(Kind.Human);
    expect(canonicalKind(Kind.Agent)).toBe(Kind.Agent);

    expect(isSystemKind(Kind.System)).toBe(true);
    expect(isSystemKind(Kind.Notification)).toBe(true);
    expect(isSystemKind(Kind.Human)).toBe(false);
  });

  it("caps Kind.System and legacy Kind.Notification in the ONE ACL module even if tier is Admin", () => {
    const systemPrincipal: GatewayCallerIdentity = {
      name: "install-notifier",
      project: "default",
      agentId: "a_script",
      kind: Kind.System,
      locality: Locality.Local,
      tier: Tier.Admin,
      credentialFacet: "machine",
      scopes: ["admin:*"],
    };

    expect(authorize(systemPrincipal, "message.send").allow).toBe(true);
    expect(authorize(systemPrincipal, "message.reach").allow).toBe(true);
    expect(authorize(systemPrincipal, "thread.write").allow).toBe(true);
    expect(authorize(systemPrincipal, "admin").allow).toBe(false);
    expect(authorize(systemPrincipal, "agent.admin").allow).toBe(false);
    expect(authorize(systemPrincipal, "agent.lifecycle").allow).toBe(false);
    expect(isHumanOperator(systemPrincipal)).toBe(false);
    expect(isOperatorControlCaller(systemPrincipal)).toBe(false);
  });

  it("renders Kind.System history rows as system rows and never as 'you'", () => {
    const rows = historyRowsToPaneMessages(
      [
        {
          messageId: "m_sys",
          from: "Operator User",
          fromKind: "system",
          fromSelf: true,
          body: "install finished",
          when: 1000,
        },
      ],
      { who: "Operator User", glyph: "O" },
    );
    expect(rows).toHaveLength(1);
    expect(rows[0]?.isYou).toBeUndefined();
    expect(rows[0]?.system?.kind).toBe("notification");
  });
});
