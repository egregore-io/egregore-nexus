use nexus_bus::name_resolver::{list, resolve};
use nexus_common::NexusError;
use nexus_contracts::{
    AgentId, Caller, LocalIdentityListRequest, LocalNameMatches, NameKind, ResolveRequest,
    ResolveSubject, SessionId, ThreadId, Tier,
};
use nexus_store::repos::{AgentGroups, Agents, NewAgent, Threads, Topics};
use nexus_store::Store;

const OWNER: &str = "h_0123456789abcdef0123456789abcdef";

async fn store() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

async fn identity(store: &Store, id: &str, name: Option<&str>, role: Option<&str>) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: id.into(),
            project: "default".into(),
            name: name.map(str::to_string),
            default_harness: None,
            role: role.map(str::to_string),
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
}

async fn thread(store: &Store, name: &str) -> String {
    let id = format!("t_{name}_id");
    Threads::new(store)
        .create(&ThreadId(id.clone()), name, "default", "test")
        .await
        .unwrap();
    id
}

fn caller(session: &str, agent_id: Option<&str>, access: Option<&str>) -> Caller {
    Caller {
        agent_id: agent_id.map(|id| AgentId(id.into())),
        session: SessionId(session.into()),
        name: "claimed-name".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: access.map(str::to_string),
        principal_id: None,
    }
}

async fn ask(store: &Store, name: &str, kind: Option<NameKind>) -> LocalNameMatches {
    let request = ResolveRequest {
        name: Some(name.into()),
        kind,
        ..Default::default()
    };
    resolve(store, &caller("s_any", Some("a_any"), None), request)
        .await
        .unwrap()
}

async fn who(
    store: &Store,
    caller: &Caller,
    subject: ResolveSubject,
) -> Result<LocalNameMatches, NexusError> {
    let request = ResolveRequest {
        subject: Some(subject),
        ..Default::default()
    };
    resolve(store, caller, request).await
}

fn ids(found: &LocalNameMatches) -> Vec<(NameKind, &str)> {
    found
        .matches
        .iter()
        .map(|m| (m.kind, m.id.as_str()))
        .collect()
}

#[tokio::test]
async fn every_kind_with_the_name_is_reported_and_a_kind_narrows() {
    let store = store().await;
    identity(&store, "a_design", Some("design"), None).await;
    let thread_id = thread(&store, "design").await;
    AgentGroups::new(&store)
        .assign("default", "design", &AgentId("a_design".into()), "design")
        .await
        .unwrap();
    Topics::new(&store)
        .ensure("design", "default")
        .await
        .unwrap();

    let found = ask(&store, "design", None).await;
    assert_eq!(
        ids(&found),
        vec![
            (NameKind::Agent, "a_design"),
            (NameKind::Thread, thread_id.as_str()),
            (NameKind::Group, "design"),
            (NameKind::Topic, "design"),
        ]
    );
    assert!(!found.exact_id);
    let me = caller("s_any", Some("a_any"), None);
    let all = LocalIdentityListRequest::default();
    let listed = list(&store, &me, all).await.unwrap();
    assert_eq!(
        listed.identities, found.matches,
        "list and resolve show the same identities"
    );
    let threads = LocalIdentityListRequest {
        kind: Some(NameKind::Thread),
    };
    assert_eq!(
        list(&store, &me, threads).await.unwrap().identities.len(),
        1
    );
    let narrowed = ask(&store, "design", Some(NameKind::Thread)).await;
    assert_eq!(ids(&narrowed), vec![(NameKind::Thread, thread_id.as_str())]);
    assert!(ask(&store, "nobody", None).await.matches.is_empty());
}

#[tokio::test]
async fn operator_is_the_owner_and_a_thread_of_that_name_does_not_replace_it() {
    let store = store().await;
    identity(&store, OWNER, Some("morgan"), Some("owner")).await;
    assert_eq!(
        ids(&ask(&store, "operator", None).await),
        vec![(NameKind::Person, OWNER)]
    );

    let thread_id = thread(&store, "operator").await;
    assert_eq!(
        ids(&ask(&store, "operator", None).await),
        vec![
            (NameKind::Person, OWNER),
            (NameKind::Thread, thread_id.as_str())
        ]
    );
    let operator = who(
        &store,
        &caller("s_any", Some("a_any"), None),
        ResolveSubject::Operator,
    )
    .await
    .unwrap();
    assert_eq!(ids(&operator), vec![(NameKind::Person, OWNER)]);
}

#[tokio::test]
async fn an_id_stands_for_itself_across_a_rename_and_against_a_name_of_that_spelling() {
    let store = store().await;
    identity(&store, "a_ben", Some("ben"), None).await;
    identity(&store, "a_other", Some("a_ben"), None).await;
    assert_eq!(
        ids(&ask(&store, "ben", None).await),
        vec![(NameKind::Agent, "a_ben")]
    );

    Agents::new(&store)
        .rename("a_ben", "benjamin")
        .await
        .unwrap();
    assert!(ask(&store, "ben", None).await.matches.is_empty());
    let by_id = ask(&store, "a_ben", None).await;
    assert!(by_id.exact_id);
    assert_eq!(ids(&by_id), vec![(NameKind::Agent, "a_ben")]);
    assert_eq!(by_id.matches[0].name, "benjamin");

    let thread_id = thread(&store, "plans").await;
    assert_eq!(
        ids(&ask(&store, &thread_id, None).await),
        vec![(NameKind::Thread, thread_id.as_str())]
    );
    assert!(ask(&store, &thread_id, Some(NameKind::Agent))
        .await
        .matches
        .is_empty());
}

#[tokio::test]
async fn an_id_lookup_never_falls_back_to_a_name() {
    let store = store().await;
    identity(&store, "a_ben", Some("ben"), None).await;
    identity(&store, "a_other", Some("a_gone"), None).await;
    Topics::new(&store)
        .ensure("a_gone", "default")
        .await
        .unwrap();
    let by_id = |id: &str, kind| {
        let request = ResolveRequest {
            id: Some(id.into()),
            kind,
            ..Default::default()
        };
        let store = &store;
        async move {
            resolve(store, &caller("s_any", Some("a_any"), None), request)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        ids(&by_id("a_ben", None).await),
        vec![(NameKind::Agent, "a_ben")]
    );
    assert!(by_id("ben", None).await.matches.is_empty());
    assert!(by_id("a_gone", None).await.matches.is_empty());
    assert_eq!(
        ids(&by_id("a_gone", Some(NameKind::Topic)).await),
        vec![(NameKind::Topic, "a_gone")]
    );
}

#[tokio::test]
async fn dead_holders_are_not_matches_but_stopped_ones_are() {
    let store = store().await;
    identity(&store, "a_dead", Some("ben"), None).await;
    let agents = Agents::new(&store);
    assert_eq!(
        ids(&ask(&store, "ben", None).await),
        vec![(NameKind::Agent, "a_dead")]
    );
    agents
        .mark_dead("a_dead", "revive_exhausted")
        .await
        .unwrap();
    assert!(ask(&store, "ben", None).await.matches.is_empty());
    assert!(ask(&store, "a_dead", None).await.matches.is_empty());

    identity(&store, "a_disabled", Some("erin"), None).await;
    agents.disable("a_disabled").await.unwrap();
    assert!(ask(&store, "erin", None).await.matches.is_empty());
    let me = caller("s_any", Some("a_any"), None);
    assert!(list(&store, &me, Default::default())
        .await
        .unwrap()
        .identities
        .is_empty());
}

#[tokio::test]
async fn the_caller_is_its_verified_identity_never_its_name() {
    let store = store().await;
    identity(&store, OWNER, Some("morgan"), Some("owner")).await;
    identity(&store, "a_real", Some("real"), None).await;
    identity(&store, "a_victim", Some("claimed-name"), None).await;

    let agent = who(
        &store,
        &caller("s_1", Some("a_real"), None),
        ResolveSubject::Caller,
    )
    .await;
    assert_eq!(ids(&agent.unwrap()), vec![(NameKind::Agent, "a_real")]);
    let person = who(
        &store,
        &caller("local-operator", None, None),
        ResolveSubject::Caller,
    )
    .await;
    assert_eq!(ids(&person.unwrap()), vec![(NameKind::Person, OWNER)]);
    // The session carries only the name "claimed-name": that is no proof of a_victim.
    let unproven = who(&store, &caller("s_2", None, None), ResolveSubject::Caller).await;
    assert!(matches!(unproven, Err(NexusError::NotFound(_))));
}

#[tokio::test]
async fn a_missing_or_second_owner_is_an_error() {
    let store = store().await;
    let me = caller("local-operator", None, None);
    let missing = who(&store, &me, ResolveSubject::Operator).await;
    assert!(matches!(missing, Err(NexusError::NotFound(_))));
    identity(&store, OWNER, Some("morgan"), Some("owner")).await;
    identity(&store, "h_second", Some("robin"), Some("owner")).await;
    let several = who(&store, &me, ResolveSubject::Operator).await;
    assert!(matches!(several, Err(NexusError::Conflict(_))));
}

#[tokio::test]
async fn devices_linked_computers_and_guests_are_refused() {
    let store = store().await;
    for access in ["device", "peer", "peer:owner", "guest"] {
        let request = ResolveRequest {
            name: Some("anything".into()),
            ..Default::default()
        };
        let refused = resolve(&store, &caller("s_x", None, Some(access)), request).await;
        assert!(matches!(refused, Err(NexusError::Forbidden(_))), "{access}");
        let listed = list(
            &store,
            &caller("s_x", None, Some(access)),
            Default::default(),
        )
        .await;
        assert!(matches!(listed, Err(NexusError::Forbidden(_))), "{access}");
    }
}

#[tokio::test]
async fn a_request_names_exactly_one_thing() {
    let store = store().await;
    let me = caller("s_any", Some("a_any"), None);
    let both = ResolveRequest {
        name: Some("x".into()),
        subject: Some(ResolveSubject::Caller),
        ..Default::default()
    };
    for request in [ResolveRequest::default(), both] {
        assert!(matches!(
            resolve(&store, &me, request).await,
            Err(NexusError::Invalid(_))
        ));
    }
}
