//! T-1234 2(b): the daemon's evaluator runs the shared agent-access case table
//! (gateway/src/server/permissions/agentAccessCases.json); agentAccess.test.ts runs the same table.

use nexus_contracts::enums::Tier;
use nexus_identity::agent_access::{
    decide_agent_access, AgentAccessCaller, AgentAccessDecision, AgentAccessGrant, AgentAccessMode,
    AgentAccessTarget,
};
use serde_json::Value;

const CASES: &str =
    include_str!("../../../../gateway/src/server/permissions/agentAccessCases.json");

fn merged(defaults: &Value, over: Option<&Value>) -> Value {
    let mut out = defaults.clone();
    if let (Some(base), Some(Value::Object(extra))) = (out.as_object_mut(), over) {
        for (k, v) in extra {
            base.insert(k.clone(), v.clone());
        }
    }
    out
}

fn s<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

#[test]
fn t1234_agent_access_case_table() {
    let table: Value = serde_json::from_str(CASES).unwrap();
    let cases = table["cases"].as_array().unwrap();
    assert!(cases.len() >= 30);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let c = merged(&table["defaults"]["caller"], case.get("caller"));
        let t = merged(&table["defaults"]["target"], case.get("target"));
        let caller = AgentAccessCaller {
            human: c["human"].as_bool().unwrap(),
            device: c["device"].as_bool().unwrap(),
            tier: s(&c, "tier").and_then(Tier::from_token),
            agent_id: s(&c, "agentId"),
            session_id: s(&c, "sessionId"),
            project: s(&c, "project").unwrap(),
            name: s(&c, "name").unwrap(),
        };
        let target = AgentAccessTarget {
            agent_id: s(&t, "agentId"),
            session_id: s(&t, "sessionId"),
            owner_agent_id: s(&t, "ownerAgentId"),
            owner_session_id: s(&t, "ownerSessionId"),
            owner_name: s(&t, "ownerName"),
            owner_project: s(&t, "ownerProject"),
            agent_tier: s(&t, "agentTier"),
            session_kind: s(&t, "sessionKind"),
            session_tier: s(&t, "sessionTier"),
            role: s(&t, "role"),
        };
        let raw_grants = case
            .get("grants")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let grants: Vec<AgentAccessGrant<'_>> = raw_grants
            .iter()
            .map(|g| AgentAccessGrant {
                role: s(g, "role").unwrap(),
                principal_project: s(g, "principalProject").unwrap(),
                principal_name: s(g, "principalName").unwrap(),
                principal_agent_id: s(g, "principalAgentId"),
                principal_session_id: s(g, "principalSessionId"),
            })
            .collect();
        let mode = match case["mode"].as_str().unwrap() {
            "observe" => AgentAccessMode::Observe,
            "read" => AgentAccessMode::Read,
            "control" => AgentAccessMode::Control,
            other => panic!("{name}: unknown mode {other}"),
        };
        let got = decide_agent_access(&caller, &target, &grants, mode);
        let want = match case["expect"].as_str().unwrap() {
            "self" => AgentAccessDecision::SelfTarget,
            "reach" => AgentAccessDecision::Reach,
            "owner" => AgentAccessDecision::Owner,
            "grant" => {
                AgentAccessDecision::Grant(case["grantIndex"].as_u64().unwrap_or(0) as usize)
            }
            "unowned" => AgentAccessDecision::Unowned,
            "deny" => AgentAccessDecision::Deny,
            other => panic!("{name}: unknown expectation {other}"),
        };
        assert_eq!(got, want, "{name}");
    }
}
