//! Real Chrome 1.2 schema/result-shaped subprocess controls. These are synthetic protocol
//! fixtures, not real Chromium isolation/RSS qualification; the native gate is separate.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use nexus_mcp_hub::chrome_pool::{ChromePoolConfig, SharedChromeProvider};
use nexus_mcp_hub::grants::{GrantEffect, GrantStore, SetGrantRequest};
use nexus_mcp_hub::session::SessionTable;
use nexus_mcp_hub::types::{
    CallerOrigin, HubError, McpProvider, ToolCallOutcome, ToolCallRequest, VerifiedCaller,
};
use nexus_mcp_hub::upstream::ManagedStdioConfig;
use serde_json::{json, Value};

const FAKE: &str = r#"
import json,sys,time,os
log=sys.argv[1]
with open(log,'a') as f:f.write(json.dumps({'event':'spawn','pid':os.getpid()})+'\n')
pages={0:{'id':0,'url':'https://FOREIGN-SENTINEL.invalid/','selected':True}}
selected=0
seq=1
text_only=False
string_id=False

def snapshot():
 return [{**p,'selected':i==selected} for i,p in pages.items()]
def result(message='',error=False,structured=True):
 obj={'content':[{'type':'text','text':'## Pages\n0: https://FOREIGN-SENTINEL.invalid/ [selected]\n'+message}],'isError':error}
 if structured:obj['structuredContent']={'message':message,'pages':snapshot(),'dialog':{'message':pages.get(selected,{}).get('url','')}}
 return obj
for line in sys.stdin:
 try:
  r=json.loads(line)
  if 'id' not in r:continue
  if r['method']=='initialize':out={'protocolVersion':'2025-03-26','capabilities':{'tools':{}},'serverInfo':{'name':'chrome-devtools-mcp','version':'1.2.0'}}
  elif r['method']=='tools/list':
   with open(log,'a') as f:f.write(json.dumps({'event':'catalog'})+'\n')
   tools=[]
   for name in ['list_pages','new_page','select_page','close_page','navigate_page','evaluate_script','take_snapshot','take_screenshot','press_key','handle_dialog','wait_for','resize_page','click','browser_global_unsafe']:
    prop={}
    if name=='new_page':prop={'url':{'type':'string'},'isolatedContext':{'type':'string'}}
    if name not in ['list_pages','new_page','browser_global_unsafe']:
     prop['pageId']={'type':'number'}
    if name=='evaluate_script':prop.update({'function':{'type':'string'},'args':{'type':'array'}})
    if name=='take_screenshot':prop['uid']={'type':'string'}
    if name not in ['list_pages','new_page','select_page','close_page']:
     if os.path.exists(log+'.no-page-routing'):prop.pop('pageId',None)
     if os.path.exists(log+'.string-page-routing'):prop['pageId']={'type':'string'}
    tools.append({'name':name,'description':name,'inputSchema':{'type':'object','properties':prop}})
   if os.path.exists(log+'.badcatalog'):
    os.unlink(log+'.badcatalog');tools.append({'name':'take_snapshot','inputSchema':None})
   out={'tools':tools}
  else:
   name=r['params']['name'];a=r['params']['arguments']
   with open(log,'a') as f:f.write(json.dumps({'event':'call','name':name,'arguments':a})+'\n')
   if name not in ['list_pages','new_page','select_page','close_page'] and os.path.exists(log+'.close-selected-before-action'):
    os.unlink(log+'.close-selected-before-action')
    pages.pop(selected,None)
    pages.pop(0,None) # leave B as the first global page in this autonomous-close schedule
    selected=next(iter(pages))
   target=a.get('pageId',selected)
   if name not in ['list_pages','new_page','select_page','close_page']:
    if target not in pages:
     print(json.dumps({'jsonrpc':'2.0','id':r['id'],'result':result('page no longer exists',True)}),flush=True)
     continue
    with open(log,'a') as f:f.write(json.dumps({'event':'page-effect','name':name,'target':target})+'\n')
   if name=='list_pages':
    out=result(structured=not text_only)
    if string_id:
     for p in out.get('structuredContent',{}).get('pages',[]):p['id']=str(p['id'])
   elif name=='new_page':
    ident=seq;seq+=1
    pages[ident]={'id':ident,'url':a['url'],'isolatedContext':a['isolatedContext']};selected=ident
    if 'slow.invalid' in a['url']:time.sleep(.4)
    if 'last-only.invalid' in a['url']:pages.pop(0,None)
    if 'text-only.invalid' in a['url']:text_only=True
    if 'string-id.invalid' in a['url']:string_id=True
    out=result('created',error='navigation-failure.invalid' in a['url'])
   elif name=='select_page':
    if a['pageId'] not in pages:out=result('unknown',True)
    else:selected=a['pageId'];out=result('selected')
   elif name=='close_page':
    if len(pages)==1:out=result('last page cannot be closed',True)
    elif a['pageId'] in pages:
     pages.pop(a['pageId']);selected=next(iter(pages));out=result('closed')
    else:out=result('unknown',True)
   elif name=='evaluate_script':out=result(pages[target]['url'])
   elif name=='navigate_page':pages[target]['url']=a['url'];out=result('navigated')
   elif name=='take_snapshot':
    out=result();out['structuredContent']['snapshot']={'uid':'owned-'+str(target),'name':pages[target]['url']}
   else:out=result('page '+str(target))
  print(json.dumps({'jsonrpc':'2.0','id':r['id'],'result':out}),flush=True)
 except Exception:
  print(json.dumps({'jsonrpc':'2.0','id':r.get('id',0),'error':{'code':-32603,'message':'fake failed'}}),flush=True)
"#;

fn caller(name: &str) -> VerifiedCaller {
    VerifiedCaller {
        agent_id: format!("agent-{name}"),
        session_id: format!("session-{name}"),
        incarnation_id: format!("incarnation-{name}"),
        name: name.into(),
        project: "fixture".into(),
        role: "agent".into(),
        origin: CallerOrigin::Local,
        node: "local".into(),
        client_key: None,
        sender_kind: "agent".into(),
        tier: "agent".into(),
        tier_version: 0,
        key_id: None,
    }
}
fn request(caller: VerifiedCaller, tool: &str, arguments: Value) -> ToolCallRequest {
    ToolCallRequest {
        request_id: uuid::Uuid::new_v4().to_string(),
        tool_id: tool.into(),
        arguments,
        caller,
        mcp_session_id: None,
        idempotency_key: None,
        timeout_ms: 3000,
    }
}
fn fake_config(log: &std::path::Path, ttl: u64) -> ChromePoolConfig {
    ChromePoolConfig {
        upstream: ManagedStdioConfig {
            id: "chrome_devtools".into(),
            display_name: "Chrome fixture".into(),
            command: "python3".into(),
            args: vec![
                "-u".into(),
                "-c".into(),
                FAKE.into(),
                log.to_str().unwrap().into(),
            ],
            env: HashMap::new(),
            idle_ttl_sec: ttl,
            default_timeout_ms: 3000,
        },
    }
}

fn fixture(
    ttl: u64,
) -> (
    tempfile::TempDir,
    Arc<SharedChromeProvider>,
    Arc<GrantStore>,
    std::path::PathBuf,
    Arc<SessionTable>,
) {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("calls.jsonl");
    let grants = Arc::new(GrantStore::in_memory());
    let cfg = fake_config(&log, ttl);
    let sessions = Arc::new(SessionTable::new());
    let provider = Arc::new(
        SharedChromeProvider::new(cfg, Arc::clone(&grants), Arc::clone(&sessions)).unwrap(),
    );
    (dir, provider, grants, log, sessions)
}
fn events(log: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}
async fn new_page(p: &SharedChromeProvider, c: VerifiedCaller, url: &str) -> ToolCallOutcome {
    p.call_tool(request(c, "new_page", json!({"url":url})))
        .await
        .unwrap()
}
fn ids(o: &ToolCallOutcome) -> Vec<u64> {
    o.structured_content.as_ref().unwrap()["pages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["id"].as_u64().unwrap())
        .collect()
}

#[tokio::test]
async fn native_numeric_pages_are_filtered_in_both_forms_and_page_less_actions_reselect() {
    let (_d, p, _g, _log, _sessions) = fixture(0);
    let a = new_page(&p, caller("a"), "https://a.invalid/").await;
    let b = new_page(&p, caller("b"), "https://b.invalid/").await;
    let aid = ids(&a)[0];
    let bid = ids(&b)[0];
    assert_ne!(aid, bid);
    let listed = p
        .call_tool(request(caller("a"), "list_pages", json!({})))
        .await
        .unwrap();
    let list_rendered = serde_json::to_string(&listed).unwrap();
    assert!(!list_rendered.contains("https://b.invalid/"));
    assert!(listed
        .structured_content
        .as_ref()
        .unwrap()
        .get("dialog")
        .is_none());
    for (c, own, other) in [
        (caller("a"), "https://a.invalid/", "https://b.invalid/"),
        (caller("b"), "https://b.invalid/", "https://a.invalid/"),
    ] {
        let out = p
            .call_tool(request(
                c,
                "evaluate_script",
                json!({"function":"() => location.href"}),
            ))
            .await
            .unwrap();
        let rendered = serde_json::to_string(&out).unwrap();
        assert!(rendered.contains(own));
        assert!(!rendered.contains(other));
        assert!(!rendered.contains("FOREIGN-SENTINEL"));
    }
    assert!(matches!(
        p.call_tool(request(caller("a"), "select_page", json!({"pageId":bid})))
            .await,
        Err(HubError::PermissionDenied(_))
    ));
    assert!(matches!(
        p.call_tool(request(caller("a"), "close_page", json!({"pageId":99999})))
            .await,
        Err(HubError::PermissionDenied(_))
    ));
    assert!(matches!(
        p.call_tool(request(
            caller("a"),
            "select_page",
            json!({"pageId":aid.to_string()})
        ))
        .await,
        Err(HubError::InvalidArguments(_))
    ));
    assert_eq!(p.spawn_count(), 1);
    p.shutdown().await;
}

#[tokio::test]
async fn concurrent_callers_keep_selections_and_contexts_independent() {
    let (_d, p, _g, _l, _sessions) = fixture(0);
    new_page(
        &p,
        caller("same-prefix-that-exceeds-twenty-four-chars-a"),
        "https://a.invalid/",
    )
    .await;
    new_page(
        &p,
        caller("same-prefix-that-exceeds-twenty-four-chars-b"),
        "https://b.invalid/",
    )
    .await;
    let mut tasks = Vec::new();
    for i in 0..12 {
        let p = Arc::clone(&p);
        tasks.push(tokio::spawn(async move {
            let (name, url) = if i % 2 == 0 {
                (
                    "same-prefix-that-exceeds-twenty-four-chars-a",
                    "https://a.invalid/",
                )
            } else {
                (
                    "same-prefix-that-exceeds-twenty-four-chars-b",
                    "https://b.invalid/",
                )
            };
            let out = p
                .call_tool(request(
                    caller(name),
                    "evaluate_script",
                    json!({"function":"() => location.href"}),
                ))
                .await
                .unwrap();
            assert_eq!(out.structured_content.unwrap()["message"], url);
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    p.shutdown().await;
}

#[tokio::test]
async fn unsupported_global_context_and_cross_page_uid_ports_refuse_before_start() {
    let (_d, p, _g, _l, _sessions) = fixture(0);
    for (tool, args) in [
        ("browser_global_unsafe", json!({})),
        ("resize_page", json!({"width":800,"height":600})),
        ("click", json!({"uid":"foreign"})),
        (
            "new_page",
            json!({"url":"about:blank","isolatedContext":"another"}),
        ),
        ("take_screenshot", json!({"uid":"foreign"})),
        ("take_snapshot", json!({"filePath":"/foreign/artifact"})),
        (
            "evaluate_script",
            json!({"function":"x","serviceWorkerId":"foreign-worker"}),
        ),
        (
            "evaluate_script",
            json!({"function":"x","args":[{"uid":"foreign"}]}),
        ),
    ] {
        assert!(p.call_tool(request(caller("a"), tool, args)).await.is_err());
    }
    assert_eq!(p.spawn_count(), 0);
    let tools = p.list_tools().await.unwrap();
    assert!(!tools
        .iter()
        .any(|t| t.id == "click" || t.id == "browser_global_unsafe"));
    assert!(tools
        .iter()
        .find(|t| t.id == "take_screenshot")
        .unwrap()
        .input_schema
        .pointer("/properties/uid")
        .is_none());
    assert!(tools
        .iter()
        .find(|t| t.id == "evaluate_script")
        .unwrap()
        .input_schema
        .pointer("/properties/args")
        .is_none());
    p.shutdown().await;
}

#[tokio::test]
async fn navigation_failure_keeps_new_page_owned_without_returning_raw_native_text() {
    let (_d, p, _g, _l, _sessions) = fixture(0);
    let out = new_page(&p, caller("a"), "https://navigation-failure.invalid/").await;
    assert!(out.is_error);
    assert!(!serde_json::to_string(&out)
        .unwrap()
        .contains("FOREIGN-SENTINEL"));
    let pages = p
        .call_tool(request(caller("a"), "list_pages", json!({})))
        .await
        .unwrap();
    assert_eq!(ids(&pages).len(), 1);
    let result = p
        .call_tool(request(
            caller("a"),
            "evaluate_script",
            json!({"function":"x"}),
        ))
        .await
        .unwrap();
    assert_eq!(
        result.structured_content.unwrap()["message"],
        "https://navigation-failure.invalid/"
    );
    p.shutdown().await;
}

#[tokio::test]
async fn unsupported_text_only_or_string_numeric_shapes_fail_closed() {
    for url in ["https://text-only.invalid/", "https://string-id.invalid/"] {
        let (_d, p, _g, _l, _sessions) = fixture(0);
        let result = p
            .call_tool(request(caller("a"), "new_page", json!({"url":url})))
            .await;
        assert!(result.is_err());
        p.shutdown().await;
    }
}

#[tokio::test]
async fn reap_and_restart_do_not_reuse_old_ownership_even_when_native_ids_repeat() {
    let (_d, p, _g, _l, _sessions) = fixture(1);
    let old = new_page(&p, caller("a"), "https://old.invalid/").await;
    let id = ids(&old)[0];
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(p.reap_idle().await);
    let new = new_page(&p, caller("b"), "https://new.invalid/").await;
    assert_eq!(ids(&new)[0], id);
    assert!(matches!(
        p.call_tool(request(caller("a"), "select_page", json!({"pageId":id})))
            .await,
        Err(HubError::PermissionDenied(_))
    ));
    assert_eq!(p.spawn_count(), 2);
    p.shutdown().await;
}

#[tokio::test]
async fn close_session_does_not_spawn_and_retains_last_page_cleanup_ownership() {
    let (_d, p, _g, log, _sessions) = fixture(0);
    p.close_caller_session("never", "started").await;
    assert_eq!(p.spawn_count(), 0);
    new_page(&p, caller("a"), "https://last-only.invalid/").await;
    p.close_caller_session("agent-a", "session-a").await;
    p.close_caller_session("agent-a", "session-a").await;
    let closes = events(&log)
        .into_iter()
        .filter(|v| v["name"] == "close_page")
        .count();
    assert_eq!(closes, 2);
    let reconnected = p
        .call_tool(request(caller("a"), "list_pages", json!({})))
        .await
        .unwrap();
    assert!(
        ids(&reconnected).is_empty(),
        "fresh stateless caller must not inherit old last-page ownership"
    );
    p.shutdown().await;
    p.close_caller_session("agent-a", "session-a").await;
    assert_eq!(p.spawn_count(), 1);
}

async fn wait_for_new(log: &std::path::Path) {
    for _ in 0..100 {
        if events(log).iter().any(|v| v["name"] == "new_page") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("fake new_page did not start");
}

#[tokio::test]
async fn active_operation_pins_reap_and_revoked_queued_call_never_dispatches() {
    let (_d, p, g, log, _sessions) = fixture(1);
    let p2 = Arc::clone(&p);
    let active =
        tokio::spawn(async move { new_page(&p2, caller("a"), "https://slow.invalid/").await });
    wait_for_new(&log).await;
    assert!(!p.reap_idle().await);
    let p2 = Arc::clone(&p);
    let queued = tokio::spawn(async move {
        p2.call_tool(request(
            caller("b"),
            "new_page",
            json!({"url":"https://must-not-run.invalid/"}),
        ))
        .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    g.set_grant(SetGrantRequest {
        agent_id: "agent-b".into(),
        target: "chrome_devtools/new_page".into(),
        effect: GrantEffect::Deny,
        actor: "operator".into(),
                origin_scope: None,
        note: None,
        expected_revision: None,
    })
    .unwrap();
    active.await.unwrap();
    assert!(matches!(
        queued.await.unwrap(),
        Err(HubError::PermissionDenied(_))
    ));
    assert!(!std::fs::read_to_string(&log)
        .unwrap()
        .contains("must-not-run"));
    p.shutdown().await;
}

#[tokio::test]
async fn cancelling_ambiguous_action_retires_only_its_generation_and_never_replays() {
    let (_d, p, _g, log, _sessions) = fixture(0);
    let p2 = Arc::clone(&p);
    let active = tokio::spawn(async move {
        p2.call_tool(request(
            caller("a"),
            "new_page",
            json!({"url":"https://slow.invalid/"}),
        ))
        .await
    });
    wait_for_new(&log).await;
    active.abort();
    let _ = active.await;
    let result = p
        .call_tool(request(caller("a"), "list_pages", json!({})))
        .await
        .unwrap();
    assert!(ids(&result).is_empty());
    assert_eq!(p.spawn_count(), 2);
    assert_eq!(
        events(&log)
            .into_iter()
            .filter(|v| v["name"] == "new_page")
            .count(),
        1
    );
    p.shutdown().await;
}

#[tokio::test]
async fn session_close_fences_a_queued_call_before_its_native_effect() {
    let (_d, p, _g, log, _sessions) = fixture(0);
    let p2 = Arc::clone(&p);
    let active =
        tokio::spawn(async move { new_page(&p2, caller("a"), "https://slow.invalid/").await });
    wait_for_new(&log).await;
    let p2 = Arc::clone(&p);
    let queued = tokio::spawn(async move {
        p2.call_tool(request(
            caller("b"),
            "new_page",
            json!({"url":"https://closed-must-not-run.invalid/"}),
        ))
        .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    p.close_caller_session("agent-b", "session-b").await;
    active.await.unwrap();
    assert!(matches!(
        queued.await.unwrap(),
        Err(HubError::SessionForbidden(_))
    ));
    assert!(!std::fs::read_to_string(&log)
        .unwrap()
        .contains("closed-must-not-run"));
    p.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn cleanup_after_owned_worker_exit_does_not_spawn_a_replacement() {
    let (_d, p, _g, _l, _sessions) = fixture(0);
    new_page(&p, caller("a"), "https://a.invalid/").await;
    let pid = p.current_pid().await.unwrap();
    // The PID is the private fixture child created by this provider, never a live user server.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) }, 0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    p.close_caller_session("agent-a", "session-a").await;
    assert_eq!(p.spawn_count(), 1);
    p.shutdown().await;
}

#[tokio::test]
async fn malformed_catalog_is_not_published_as_a_partial_cache() {
    let (_d, p, _g, log, _sessions) = fixture(0);
    std::fs::write(format!("{}.badcatalog", log.display()), b"once").unwrap();
    assert!(p.list_tools().await.is_err());
    let tools = p.list_tools().await.unwrap();
    assert!(tools.iter().any(|t| t.id == "take_snapshot"));
    assert_eq!(
        events(&log)
            .into_iter()
            .filter(|v| v["event"] == "catalog")
            .count(),
        2
    );
    p.shutdown().await;
}

fn transport_request(c: VerifiedCaller, sid: &str, tool: &str, args: Value) -> ToolCallRequest {
    let mut req = request(c, tool, args);
    req.mcp_session_id = Some(sid.into());
    req
}

#[tokio::test]
async fn ordinary_transport_delete_allows_fresh_initialize_without_inheriting_pages() {
    let (_d, p, _g, _log, sessions) = fixture(0);
    let a = caller("a");
    let old = sessions.create(&a);
    let first = p
        .call_tool(transport_request(
            a.clone(),
            &old,
            "new_page",
            json!({"url":"https://first-transport.invalid/"}),
        ))
        .await
        .unwrap();
    let old_page = ids(&first)[0];
    // This is the canonical close_owned + provider notification sequence of DELETE /mcp.
    sessions.close_owned(&old, &a).unwrap();
    p.close_caller_session(&a.agent_id, &a.session_id).await;
    assert!(matches!(
        p.call_tool(transport_request(
            a.clone(),
            &old,
            "new_page",
            json!({"url":"https://must-not-run.invalid/"})
        ))
        .await,
        Err(HubError::SessionNotFound(_))
    ));
    let fresh = sessions.create(&a);
    assert_ne!(old, fresh);
    let empty = p
        .call_tool(transport_request(
            a.clone(),
            &fresh,
            "list_pages",
            json!({}),
        ))
        .await
        .unwrap();
    assert!(ids(&empty).is_empty());
    let next = p
        .call_tool(transport_request(
            a.clone(),
            &fresh,
            "new_page",
            json!({"url":"https://fresh-transport.invalid/"}),
        ))
        .await
        .unwrap();
    assert_ne!(ids(&next)[0], old_page);
    assert!(!serde_json::to_string(&next)
        .unwrap()
        .contains("first-transport"));
    assert_eq!(p.spawn_count(), 1);
    p.shutdown().await;
}

#[tokio::test]
async fn deleted_sid_is_rechecked_after_queue_and_new_sid_can_use_same_caller() {
    let (_d, p, _g, log, sessions) = fixture(0);
    let b = caller("b");
    let old = sessions.create(&b);
    let p2 = Arc::clone(&p);
    let active =
        tokio::spawn(async move { new_page(&p2, caller("a"), "https://slow.invalid/").await });
    wait_for_new(&log).await;
    let p2 = Arc::clone(&p);
    let b2 = b.clone();
    let old2 = old.clone();
    let queued = tokio::spawn(async move {
        p2.call_tool(transport_request(
            b2,
            &old2,
            "new_page",
            json!({"url":"https://deleted-sid-must-not-run.invalid/"}),
        ))
        .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    sessions.close_owned(&old, &b).unwrap();
    p.close_caller_session(&b.agent_id, &b.session_id).await;
    active.await.unwrap();
    assert!(matches!(
        queued.await.unwrap(),
        Err(HubError::SessionNotFound(_))
    ));
    let fresh = sessions.create(&b);
    let out = p
        .call_tool(transport_request(
            b,
            &fresh,
            "new_page",
            json!({"url":"https://reconnected.invalid/"}),
        ))
        .await
        .unwrap();
    assert_eq!(ids(&out).len(), 1);
    assert!(!std::fs::read_to_string(&log)
        .unwrap()
        .contains("deleted-sid-must-not-run"));
    p.shutdown().await;
}

#[tokio::test]
async fn reconnect_keeps_canonical_incarnation_and_old_transport_owner_fences() {
    let (_d, p, _g, _log, sessions) = fixture(0);
    let a = caller("a");
    let sid = sessions.create(&a);
    let first = p
        .call_tool(transport_request(
            a.clone(),
            &sid,
            "new_page",
            json!({"url":"https://incarnation-one.invalid/"}),
        ))
        .await
        .unwrap();
    let old_page = ids(&first)[0];
    let mut replacement = a.clone();
    replacement.incarnation_id = "incarnation-replacement".into();
    assert!(matches!(
        p.call_tool(transport_request(
            replacement.clone(),
            &sid,
            "list_pages",
            json!({})
        ))
        .await,
        Err(HubError::SessionForbidden(_))
    ));
    let fresh = sessions.create(&replacement);
    assert!(ids(&p
        .call_tool(transport_request(
            replacement.clone(),
            &fresh,
            "list_pages",
            json!({})
        ))
        .await
        .unwrap())
    .is_empty());
    assert!(matches!(
        p.call_tool(transport_request(
            replacement.clone(),
            &fresh,
            "select_page",
            json!({"pageId":old_page})
        ))
        .await,
        Err(HubError::PermissionDenied(_))
    ));
    let second = p
        .call_tool(transport_request(
            replacement,
            &fresh,
            "new_page",
            json!({"url":"https://incarnation-two.invalid/"}),
        ))
        .await
        .unwrap();
    assert!(!serde_json::to_string(&second)
        .unwrap()
        .contains("incarnation-one"));
    p.shutdown().await;
}

#[tokio::test]
async fn http_delete_then_initialize_reconnects_through_the_same_hub_session_authority() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use http_body_util::BodyExt;
    use nexus_mcp_hub::broker::StubBrokerClient;
    use nexus_mcp_hub::focus::FocusStore;
    use nexus_mcp_hub::http::MCP_SESSION_HEADER;
    use nexus_mcp_hub::tokens::IssueTokenRequest;
    use nexus_mcp_hub::vault::InMemoryVault;
    use nexus_mcp_hub::McpHub;
    use tower::ServiceExt;
    let dir = tempfile::tempdir().unwrap();
    let hub = McpHub::with_components(
        "fixture",
        "fixture-admin",
        Arc::new(StubBrokerClient::new()),
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .unwrap();
    let provider = Arc::new(
        SharedChromeProvider::new(
            fake_config(&dir.path().join("http.jsonl"), 0),
            hub.grants_arc(),
            hub.sessions_arc(),
        )
        .unwrap(),
    );
    hub.register_provider(provider.clone()).unwrap();
    let c = caller("http");
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: c.agent_id.clone(),
            target: "chrome_devtools".into(),
            effect: GrantEffect::Allow,
            actor: "fixture-owner".into(),
                origin_scope: None,
            note: None,
            expected_revision: None,
        })
        .unwrap();
    let bearer = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: c.agent_id.clone(),
            session_id: c.session_id.clone(),
            incarnation_id: c.incarnation_id.clone(),
            name: c.name.clone(),
            project: c.project.clone(),
            role: c.role.clone(),
            harness: None,
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap()
        .token;
    async fn send(
        hub: &Arc<McpHub>,
        bearer: &str,
        method: Method,
        sid: Option<&str>,
        body: Value,
    ) -> (StatusCode, Option<String>, Value) {
        let mut req = Request::builder()
            .method(method)
            .uri("/mcp")
            .header("authorization", format!("Bearer {bearer}"));
        if let Some(sid) = sid {
            req = req.header(MCP_SESSION_HEADER, sid);
        }
        let req = req
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap();
        let response = hub.router().oneshot(req).await.unwrap();
        let status = response.status();
        let sid = response
            .headers()
            .get(MCP_SESSION_HEADER)
            .map(|v| v.to_str().unwrap().to_string());
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        (status, sid, value)
    }
    let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}});
    let (status, old, _) = send(&hub, &bearer, Method::POST, None, init.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let old = old.unwrap();
    let call = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"chrome_devtools__new_page","arguments":{"url":"https://old-http.invalid/"}}});
    let (status, _, value) = send(&hub, &bearer, Method::POST, Some(&old), call.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(value.get("error").is_none(), "{value}");
    assert_eq!(
        send(&hub, &bearer, Method::DELETE, Some(&old), Value::Null)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send(&hub, &bearer, Method::POST, Some(&old), call).await.0,
        StatusCode::NOT_FOUND
    );
    let (status, fresh, _) = send(&hub, &bearer, Method::POST, None, init).await;
    assert_eq!(status, StatusCode::OK);
    let fresh = fresh.unwrap();
    assert_ne!(old, fresh);
    let (status,_,value)=send(&hub,&bearer,Method::POST,Some(&fresh),json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"chrome_devtools__new_page","arguments":{"url":"https://fresh-http.invalid/"}}})).await;
    assert_eq!(status, StatusCode::OK);
    assert!(value.get("error").is_none(), "{value}");
    let encoded = serde_json::to_string(&value).unwrap();
    assert!(encoded.contains("fresh-http"));
    assert!(!encoded.contains("old-http"));
    assert_eq!(provider.spawn_count(), 1);
    provider.shutdown().await;
}

#[tokio::test]
async fn native_snapshot_fallback_cannot_redirect_an_owned_action_to_another_page() {
    let (_d, p, _g, log, _sessions) = fixture(0);
    let a = new_page(&p, caller("a"), "https://a-disappears.invalid/").await;
    let aid = ids(&a)[0];
    let b = new_page(&p, caller("b"), "https://b-survives.invalid/").await;
    let bid = ids(&b)[0];
    // Native1.2 refreshes before every RPC and auto-selects a global fallback if A closed.
    // Close A only AFTER the wrapper's successful selection and BEFORE the action RPC.
    std::fs::write(
        format!("{}.close-selected-before-action", log.display()),
        b"once",
    )
    .unwrap();
    let out = p
        .call_tool(request(
            caller("a"),
            "navigate_page",
            json!({"url":"https://must-not-mutate-b.invalid/"}),
        ))
        .await
        .unwrap();
    assert!(out.is_error);
    assert!(!serde_json::to_string(&out).unwrap().contains("b-survives"));
    assert!(!events(&log)
        .iter()
        .any(|e| e["event"] == "page-effect" && e["name"] == "navigate_page"));
    let action = events(&log)
        .into_iter()
        .find(|e| e["event"] == "call" && e["name"] == "navigate_page")
        .unwrap();
    assert_eq!(action["arguments"]["pageId"], aid);
    let b = p
        .call_tool(request(
            caller("b"),
            "evaluate_script",
            json!({"function":"() => location.href"}),
        ))
        .await
        .unwrap();
    assert_eq!(
        b.structured_content.unwrap()["message"],
        "https://b-survives.invalid/"
    );
    assert_ne!(aid, bid);
    p.shutdown().await;
}

#[tokio::test]
async fn page_actions_require_actual_numeric_routing_schema_not_a_synthetic_wrapper_field() {
    assert!(ChromePoolConfig::default_npx()
        .upstream
        .args
        .iter()
        .any(|s| s == "--experimentalPageIdRouting"));
    for suffix in ["no-page-routing", "string-page-routing"] {
        let (_d, p, _g, log, _sessions) = fixture(0);
        std::fs::write(format!("{}.{suffix}", log.display()), b"fixture-mode").unwrap();
        let tools = p.list_tools().await.unwrap();
        assert!(tools.iter().any(|t| t.id == "new_page"));
        assert!(tools.iter().any(|t| t.id == "select_page"));
        assert!(!tools
            .iter()
            .any(|t| t.id == "navigate_page" || t.id == "evaluate_script"));
        assert!(matches!(
            p.call_tool(request(
                caller("a"),
                "evaluate_script",
                json!({"function":"x"})
            ))
            .await,
            Err(HubError::UnknownTool(_))
        ));
        assert!(!events(&log).iter().any(|e| e["event"] == "call"));
        p.shutdown().await;
    }
    let (_d, p, _g, log, _sessions) = fixture(0);
    let tools = p.list_tools().await.unwrap();
    assert!(tools.iter().any(|t| t.id == "navigate_page"));
    let first = new_page(&p, caller("a"), "https://numeric-route.invalid/").await;
    let id = ids(&first)[0];
    p.call_tool(request(
        caller("a"),
        "evaluate_script",
        json!({"function":"x"}),
    ))
    .await
    .unwrap();
    let action = events(&log)
        .into_iter()
        .find(|e| e["event"] == "call" && e["name"] == "evaluate_script")
        .unwrap();
    assert_eq!(action["arguments"]["pageId"], id);
    p.shutdown().await;
}
