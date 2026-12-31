//! A bounded ephemeral protocol bridge. Reader, dispatcher, and single writer are independent;
//! a partially written output frame never prevents ingress of a native callback answer.
use super::services::acp_channel::{
    handle_session_queue_request, is_session_queue_method, Authority, PromptClaim, FRAME_BYTES,
    INFLIGHT, QUEUE_BYTES, QUEUE_FRAMES, QUEUE_SNAPSHOT_METHOD,
};
use futures::{stream::FuturesUnordered, FutureExt, StreamExt};
use nexus_contracts::{
    acp::{AcpMessage, AcpMessageKind},
    acp_ports::{is_internal_method, AcpContextDescriptor, ACP_CONTEXT_DESCRIPTOR_METHOD},
    AcpAttachment, AcpBootstrapPromotionGuard, AcpInboundEvent, AcpInboundMessage, AcpPortError,
    AcpPortResult, AcpRequestTicket,
};
use serde_json::value::RawValue;
use std::{
    collections::{BTreeMap, HashMap},
    io,
    sync::Arc,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{mpsc, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
};

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid or uncorrelated ACP frame",
    )
}
fn raw_id(message: &AcpMessage) -> io::Result<Box<RawValue>> {
    let mut fields: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(message.raw_json()).map_err(|_| invalid())?;
    fields.remove("id").ok_or_else(invalid)
}
/// Rewrite only the top-level ID token; never roundtrip a native payload through Value.
fn with_id(message: &AcpMessage, id: Box<RawValue>) -> io::Result<AcpMessage> {
    let mut fields: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(message.raw_json()).map_err(|_| invalid())?;
    fields.insert("id".into(), id);
    let raw = serde_json::to_string(&fields).map_err(|_| invalid())?;
    AcpMessage::parse(1, &raw).map_err(|_| invalid())
}
fn id_token(id: &str) -> Box<RawValue> {
    RawValue::from_string(serde_json::to_string(id).expect("local string"))
        .expect("local string token")
}
fn rejection(message: &AcpMessage, code: i32) -> io::Result<AcpMessage> {
    AcpMessage::parse(1,&format!(r#"{{"jsonrpc":"2.0","id":{},"error":{{"code":{code},"message":"ACP request rejected"}}}}"#,raw_id(message)?.get())).map_err(|_|invalid())
}
async fn read<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<AcpMessage> {
    let n = reader.read_u32().await? as usize;
    if n == 0 || n > FRAME_BYTES {
        return Err(invalid());
    }
    let mut raw = vec![0; n];
    reader.read_exact(&mut raw).await?;
    AcpMessage::parse(1, std::str::from_utf8(&raw).map_err(|_| invalid())?).map_err(|_| invalid())
}
async fn write<W: AsyncWrite + Unpin>(writer: &mut W, message: &AcpMessage) -> io::Result<()> {
    let raw = message.raw_json().as_bytes();
    if raw.len() > FRAME_BYTES {
        return Err(invalid());
    }
    writer.write_u32(raw.len() as u32).await?;
    writer.write_all(raw).await?;
    writer.flush().await
}
struct Pending {
    original: Arc<Original>,
    promoting: bool,
    keyed: bool,
}
struct Original {
    message: AcpMessage,
    _bytes: OwnedSemaphorePermit,
}
impl std::ops::Deref for Original {
    type Target = AcpMessage;
    fn deref(&self) -> &Self::Target {
        &self.message
    }
}
/// One attachment turn, not a queue. Shared original ownership keeps its exact
/// identity/context and existing byte charge alive through dependent cancellation.
struct PromptOwner {
    key: String,
    original: Arc<Original>,
    admission: tokio::sync::watch::Sender<Option<bool>>,
    finished: bool,
    dependents: usize,
}
type IncomingValidation =
    futures::future::BoxFuture<'static, io::Result<(AcpInboundMessage, OwnedSemaphorePermit)>>;
fn release_finished(owner: &mut Option<PromptOwner>) {
    if owner
        .as_ref()
        .is_some_and(|p| p.finished && p.dependents == 0 && p.admission.borrow().is_some())
    {
        *owner = None;
    }
}
struct Callback {
    original: AcpMessage,
    ticket: AcpRequestTicket,
    _bytes: OwnedSemaphorePermit,
}
struct Queued {
    message: AcpMessage,
    _bytes: OwnedSemaphorePermit,
    settlement: Option<String>,
}
fn charge(budget: &Arc<Semaphore>, message: &AcpMessage) -> io::Result<OwnedSemaphorePermit> {
    let len = message.raw_json().len();
    if len > FRAME_BYTES {
        return Err(invalid());
    }
    budget
        .clone()
        .try_acquire_many_owned(len as u32)
        .map_err(|_| invalid())
}
fn enqueue(
    queue: &mpsc::Sender<Queued>,
    budget: &Arc<Semaphore>,
    message: AcpMessage,
) -> io::Result<()> {
    enqueue_settlement(queue, budget, message, None)
}
fn enqueue_settlement(
    queue: &mpsc::Sender<Queued>,
    budget: &Arc<Semaphore>,
    message: AcpMessage,
    settlement: Option<String>,
) -> io::Result<()> {
    let bytes = charge(budget, &message)?;
    queue
        .try_send(Queued {
            message,
            _bytes: bytes,
            settlement,
        })
        .map_err(|_| invalid())
}
fn uncertain(request: &AcpMessage) -> io::Result<AcpMessage> {
    let reply = serde_json::json!({"jsonrpc":"2.0","id":request.id(),
        "error":{"code":-32009,"message":"Native prompt write outcome unknown","data":{"reason":"unknown"}}});
    AcpMessage::parse(1, &reply.to_string()).map_err(|_| invalid())
}

fn written(request: &AcpMessage) -> io::Result<AcpMessage> {
    let receipt = serde_json::json!({
        "jsonrpc":"2.0","method":"_nexus/session/reception",
        "params":{"sessionId":request.value()["params"]["sessionId"],
                  "requestId":request.id(),"stage":"terminal_received","admission":"written"}
    });
    AcpMessage::parse(1, &receipt.to_string()).map_err(|_| invalid())
}

enum Done {
    Replay(String, Option<bool>),
    Send(String, AcpPortResult<()>),
    Local(String, io::Result<AcpMessage>),
    Answer(AcpPortResult<()>),
    Promote(String, AcpPortResult<()>),
    CancelReady(
        String,
        AcpMessage,
        io::Result<super::services::acp_channel::Boundary>,
        OwnedSemaphorePermit,
        OwnedSemaphorePermit,
    ),
    Cancel(String, AcpPortResult<()>),
}
struct Retire(tokio_util::sync::CancellationToken);
impl Drop for Retire {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
struct PromotionGuard {
    authority: Arc<Authority>,
    retired: tokio_util::sync::CancellationToken,
}
/// A selected validation branch must still retire on a known local reader/writer exit.
/// Only acquisition/read-only validation is cancellable here, never acquired cleanup.
async fn live_boundary(
    authority: &Authority,
    retired: &tokio_util::sync::CancellationToken,
    write: bool,
) -> io::Result<super::services::acp_channel::Boundary> {
    tokio::select! {biased;
        _=retired.cancelled()=>Err(invalid()),
        result=authority.boundary(write)=>result.map_err(|_|invalid()),
    }
}
#[async_trait::async_trait]
impl AcpBootstrapPromotionGuard for PromotionGuard {
    async fn validate_current_admin_control(&self) -> AcpPortResult<()> {
        if self.is_retired() {
            return Err(AcpPortError::StaleBinding);
        }
        let gate = live_boundary(&self.authority, &self.retired, true)
            .await
            .map_err(|_| AcpPortError::StaleBinding)?;
        drop(gate);
        if self.is_retired() {
            Err(AcpPortError::StaleBinding)
        } else {
            Ok(())
        }
    }
    fn is_retired(&self) -> bool {
        self.retired.is_cancelled() || self.authority.state.acp_channel_shutdown.is_cancelled()
    }
}
/// The only writer of the server-only descriptor. responseId is the client's own id token.
fn context_descriptor(descriptor: &AcpContextDescriptor, id: &RawValue) -> io::Result<AcpMessage> {
    let text = |value: &str| serde_json::to_string(value).map_err(|_| invalid());
    let raw = format!(
        r#"{{"jsonrpc":"2.0","method":"{ACP_CONTEXT_DESCRIPTOR_METHOD}","params":{{"version":1,"publicSessionId":{},"nativeContextId":{},"nativeConnection":{},"backendId":{},"provenance":{},"responseId":{}}}}}"#,
        text(descriptor.public_session_id())?,
        text(descriptor.native_context_id())?,
        text(descriptor.native_connection())?,
        text(descriptor.backend_id())?,
        text(descriptor.provenance())?,
        id.get()
    );
    AcpMessage::parse(1, &raw).map_err(|_| invalid())
}
fn promoted(original: &AcpMessage) -> io::Result<AcpMessage> {
    AcpMessage::parse(1,&format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"nativeSessionCreated":true,"agentPromoted":true}}}}"#,raw_id(original)?.get())).map_err(|_|invalid())
}

pub async fn run<S>(
    stream: S,
    authority: Arc<Authority>,
    mut attachment: AcpAttachment,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (ingress, mut received) = mpsc::channel(QUEUE_FRAMES);
    let (egress, mut outgoing) = mpsc::channel::<Queued>(QUEUE_FRAMES);
    // At most one settlement per retained pending entry. This queue cannot grow
    // beyond the existing INFLIGHT admission bound and never blocks socket ingress.
    let (settled, mut settlements) = mpsc::channel::<String>(INFLIGHT);
    let ingress_bytes = Arc::new(Semaphore::new(QUEUE_BYTES));
    let egress_bytes = Arc::new(Semaphore::new(QUEUE_BYTES));
    let outbound_bytes = Arc::new(Semaphore::new(QUEUE_BYTES));
    let callback_bytes = Arc::new(Semaphore::new(QUEUE_BYTES));
    let admission_bytes = Arc::new(Semaphore::new(QUEUE_BYTES));
    let cancel_slots = Arc::new(Semaphore::new(2));
    // One active native frame may await authority, never an additional receive
    // queue. Its wait must not prevent polling an earlier lifecycle-gate waiter.
    let validation_bytes = Arc::new(Semaphore::new(FRAME_BYTES));
    let mut validating: Option<IncomingValidation> = None;
    let mut tasks = JoinSet::new();
    let retired = tokio_util::sync::CancellationToken::new();
    let reader_retired = retired.clone();
    tasks.spawn(async move {
        let _retire = Retire(reader_retired);
        loop {
            let message = read(&mut reader).await?;
            enqueue(&ingress, &ingress_bytes, message)?;
        }
        #[allow(unreachable_code)]
        Ok::<(), io::Error>(())
    });
    let disclose = authority.clone();
    let writer_retired = retired.clone();
    tasks.spawn(async move {
        let _retire = Retire(writer_retired.clone());
        while let Some(queued) = outgoing.recv().await {
            let message = &queued.message;
            // The guard protects a disclosure boundary, never a potentially blocked socket write.
            let gate = live_boundary(
                &disclose,
                &writer_retired,
                disclose.bootstrap || message.kind() == AcpMessageKind::Request,
            )
            .await?;
            drop(gate);
            if writer_retired.is_cancelled() {
                return Err(invalid());
            }
            write(&mut writer, &message).await?;
            if let Some(key) = queued.settlement {
                settled.try_send(key).map_err(|_| invalid())?;
            }
        }
        Ok(())
    });
    let sender = attachment.sender();
    let mut pending: HashMap<String, Pending> = HashMap::new();
    let mut callbacks: HashMap<String, Callback> = HashMap::new();
    let mut operations = FuturesUnordered::new();
    let admissions = tokio_util::task::TaskTracker::new();
    let mut prompt_owner: Option<PromptOwner> = None;
    let epoch = uuid::Uuid::new_v4().to_string();
    let mut sequence = 0u64;
    let result=async {
        loop {
            tokio::select! {
                biased;
                _=authority.state.acp_channel_shutdown.cancelled()=>break,
                _=retired.cancelled()=>break,
                _=tasks.join_next()=>break,
                key=settlements.recv()=>{
                    let key=key.ok_or_else(invalid)?;
                    let origin=pending.remove(&key).ok_or_else(invalid)?;
                    if !origin.promoting {return Err(invalid());}
                    // Only the exact server-owned correlation key can retire this
                    // public ID and its retained bytes after physical write+flush.
                }
                done=operations.next(),if !operations.is_empty()=>{
                    match done.expect("nonempty operations") {
                        Done::Replay(key,accepted)=>{
                            // A retry never owns the original turn or its cancellation.
                            let owner=prompt_owner.take().filter(|owner|owner.key==key).ok_or_else(invalid)?;
                            owner.admission.send_replace(Some(false));
                            let origin=pending.remove(&key).ok_or_else(invalid)?;
                            let reply=match accepted {
                                Some(true)=>written(&origin.original)?,
                                Some(false)=>rejection(&origin.original,-32602)?,
                                None=>uncertain(&origin.original)?,
                            };
                            enqueue(&egress,&egress_bytes,reply)?;
                        }
                        Done::Send(key,result)=>{
                            if let Some(owner)=prompt_owner.as_mut().filter(|owner|owner.key==key) {
                                owner.admission.send_replace(Some(result.is_ok()));
                                if result.is_err() {owner.finished=true;}
                            }
                            release_finished(&mut prompt_owner);
                            if let Some(origin)=pending.get_mut(&key) {
                                if result.is_ok() && origin.keyed {
                                    enqueue(&egress,&egress_bytes,written(&origin.original)?)?;
                                } else if result.is_err() {
                                    if origin.promoting {return Err(invalid());}
                                    if authority.bootstrap && origin.original.method()==Some("_nexus/resume_initial_launch") {
                                        origin.promoting=true;
                                        enqueue_settlement(&egress,&egress_bytes,rejection(&origin.original,-32603)?,Some(key))?;
                                    } else {
                                        let origin=pending.remove(&key).expect("looked up");
                                        enqueue(&egress,&egress_bytes,rejection(&origin.original,-32603)?)?;
                                    }
                                }
                            } else if result.is_err() {return Err(invalid());}
                        }
                        Done::Answer(result)=>if result.is_err() {return Err(invalid());},
                        Done::Local(key,result)=>{
                            let origin=pending.remove(&key).ok_or_else(invalid)?;
                            let response=result?;
                            response.validate_response_to(&origin.original).map_err(|_|invalid())?;
                            enqueue(&egress,&egress_bytes,response)?;
                        }
                        Done::CancelReady(key,message,gate,bytes,slot)=>{
                            let gate=gate?;
                            if !prompt_owner.as_ref().is_some_and(|owner|owner.key==key && !owner.finished && *owner.admission.borrow()==Some(true)) || retired.is_cancelled() || authority.state.acp_channel_shutdown.is_cancelled() {return Err(invalid());}
                            // No await between the exact dispatcher-owned check and first
                            // poll. Native captures its pending key/turn fence in that poll.
                            let sender=sender.clone();
                            let mut operation=Box::pin(async move {
                                let (_bytes,_slot)=(bytes,slot);
                                let mut send=Box::pin(sender.send(message));
                                let first=futures::poll!(send.as_mut());
                                drop(gate);
                                let result=match first {std::task::Poll::Ready(result)=>result,std::task::Poll::Pending=>send.await};
                                Done::Cancel(key,result)
                            });
                            match futures::poll!(operation.as_mut()) {
                                std::task::Poll::Ready(done)=>operations.push(futures::future::ready(done).boxed()),
                                std::task::Poll::Pending=>operations.push(operation.boxed()),
                            }
                        }
                        Done::Cancel(key,result)=>{
                            let owner=prompt_owner.as_mut().filter(|owner|owner.key==key).ok_or_else(invalid)?;
                            owner.dependents=owner.dependents.checked_sub(1).ok_or_else(invalid)?;
                            release_finished(&mut prompt_owner);
                            if result.is_err() {return Err(invalid());}
                        }
                        Done::Promote(key,result)=>{
                            let origin=pending.get(&key).ok_or_else(invalid)?;
                            let gate=live_boundary(&authority,&retired,true).await?;
                            drop(gate);
                            if retired.is_cancelled() {return Err(invalid());}
                            let response=if result.is_ok() {
                                promoted(&origin.original)?
                            } else {rejection(&origin.original,-32603)?};
                            enqueue_settlement(&egress,&egress_bytes,response,Some(key))?;
                        }
                    }
                }
                message=received.recv()=>{
                    let Some(queued)=message else {break;};
                    let message=queued.message;
                    if message.kind()==AcpMessageKind::Response {
                        let key=message.id().and_then(|v|v.as_str()).ok_or_else(invalid)?;
                        // Claim before validation/answer. Failed or uncertain attempts never rearm.
                        let callback=callbacks.remove(key).ok_or_else(invalid)?;
                        let response=with_id(&message,raw_id(&callback.original)?)?;
                        response.validate_response_to(&callback.original).map_err(|_|invalid())?;
                        if operations.len()>=INFLIGHT {return Err(invalid());}
                        let bytes=charge(&admission_bytes,&response)?;
                        let authority=authority.clone();let sender=sender.clone();
                        operations.push(async move {
                            let _bytes=bytes;
                            let Ok(gate)=authority.boundary(true).await else {return Done::Answer(Err(nexus_contracts::AcpPortError::StaleBinding));};
                            let mut answer=Box::pin(sender.answer(callback.ticket,response));
                            let first=futures::poll!(answer.as_mut());
                            drop(gate);
                            let result=match first {std::task::Poll::Ready(result)=>result,std::task::Poll::Pending=>answer.await};
                            Done::Answer(result)
                        }.boxed());
                        continue;
                    }
                    let write=!matches!(message.method(),Some("initialize" | QUEUE_SNAPSHOT_METHOD));
                    let local_queue=!authority.bootstrap && message.kind()==AcpMessageKind::Request && is_session_queue_method(message.method());
                    // The reserved server-only namespace is refused whatever a profile offers.
                    let allowed=authority.permits(message.kind(),message.method()) && (local_queue || attachment.profile().send_methods.contains(message.method().expect("method"))) && !is_internal_method(message.method().expect("method"));
                    let control=message.method()==Some("session/cancel");
                    let prompt=message.method()==Some("session/prompt");
                    let own_prompt=prompt_owner.as_ref().is_some_and(|owner|!owner.finished && owner.original.value()["params"]["sessionId"]==message.value()["params"]["sessionId"]);
                    // T-1214: ACP `session/cancel` is a notification. With no live prompt on this channel
                    // (idle, or the turn already ended: Stop racing the turn end) it is a no-op. It is
                    // never forwarded (zero native effect), never answered, and the channel stays open.
                    // Malformed, unpermitted, or wrong-context cancels during a live prompt still
                    // fail-close below.
                    let idle=prompt_owner.as_ref().is_none_or(|owner|owner.finished);
                    if allowed && control && idle && message.kind()==AcpMessageKind::Notification
                        && message.value()["params"]["sessionId"].as_str().is_some_and(|id|!id.is_empty()) {
                        continue;
                    }
                    if !allowed || (control && !own_prompt) {
                        if message.kind()==AcpMessageKind::Request {enqueue(&egress,&egress_bytes,rejection(&message,-32601)?)?;}
                        else {return Err(invalid());} // Notifications fail-close, never receive replies.
                        continue;
                    }
                    // Two operation slots and one frame of admission bytes are reserved for
                    // callback answers/cancel; prompt ingress cannot consume the control lane.
                    if operations.len()>=if control {INFLIGHT} else {INFLIGHT-2} || pending.len()>=INFLIGHT {return Err(invalid());}
                    // Reject ambiguous numeric IDs as well as identical string/null IDs. ACP's
                    // exact const semantics cover -0/0e0 without floating-point conversion.
                    if message.kind()==AcpMessageKind::Request {
                        let response=rejection(&message,-32600)?;
                        if pending.values().any(|p|response.validate_response_to(&p.original).is_ok()) {return Err(invalid());}
                    }
                    if prompt && prompt_owner.is_some() {
                        enqueue(&egress,&egress_bytes,rejection(&message,-32000)?)?;
                        continue;
                    }
                    sequence=sequence.checked_add(1).ok_or_else(invalid)?;
                    let key=format!("request:{epoch}:{sequence}");
                    if local_queue {
                        let method=message.method().expect("queue method").to_owned();
                        let params=message.value()["params"].clone();
                        let id_lexeme=raw_id(&message)?.get().to_owned();
                        if admission_bytes.available_permits()<message.raw_json().len()+FRAME_BYTES {return Err(invalid());}
                        let bytes=charge(&admission_bytes,&message)?;
                        let retained=charge(&outbound_bytes,&message)?;
                        let original=Arc::new(Original {message,_bytes:retained});
                        pending.insert(key.clone(),Pending {original,promoting:false,keyed:false});
                        let authority=authority.clone();
                        operations.push(async move {
                            let _bytes=bytes;
                            let Ok(gate)=authority.boundary(write).await else {return Done::Local(key,Err(invalid()));};
                            let (lifecycle, _identity) = gate;
                            drop(lifecycle);
                            let res=handle_session_queue_request(&authority,&method,&params,&id_lexeme).await.map_err(|_|invalid());
                            Done::Local(key,res)
                        }.boxed());
                        continue;
                    }
                    let forwarded=if message.kind()==AcpMessageKind::Request {with_id(&message,id_token(&key))?} else {message.clone()};
                    if !control && admission_bytes.available_permits()<forwarded.raw_json().len()+FRAME_BYTES {return Err(invalid());}
                    let bytes=charge(&admission_bytes,&forwarded)?;
                    if control {
                        let slot=cancel_slots.clone().try_acquire_owned().map_err(|_|invalid())?;
                        let owner=prompt_owner.as_mut().ok_or_else(invalid)?;
                        owner.dependents+=1;
                        let owner_key=owner.key.clone();
                        let mut admission=owner.admission.subscribe();
                        let authority=authority.clone();let retired=retired.clone();
                        operations.push(async move {
                            let admitted=loop {
                                if let Some(value)=*admission.borrow() {break value;}
                                if admission.changed().await.is_err() {break false;}
                            };
                            let gate=if admitted {live_boundary(&authority,&retired,true).await} else {Err(invalid())};
                            Done::CancelReady(owner_key,forwarded,gate,bytes,slot)
                        }.boxed());
                        continue;
                    }
                    let keyed=prompt && attachment.profile().backend==nexus_contracts::AcpSessionBackend::NativeAcp
                        && forwarded.value().pointer("/params/_meta/nexus/clientMessageId").is_some();
                    if message.kind()==AcpMessageKind::Request {
                        let retained=charge(&outbound_bytes,&message)?;
                        let original=Arc::new(Original {message,_bytes:retained});
                        if prompt {
                            let (admission,_)=tokio::sync::watch::channel(None);
                            prompt_owner=Some(PromptOwner {key:key.clone(),original:original.clone(),admission,finished:false,dependents:0});
                        }
                        pending.insert(key.clone(),Pending {original,promoting:false,keyed});
                    }
                    let authority=authority.clone();let sender=sender.clone();
                    let admissions=admissions.clone();
                    operations.push(async move {
                        let _bytes=bytes;
                        let Ok(gate)=authority.boundary(write).await else {return Done::Send(key,Err(nexus_contracts::AcpPortError::StaleBinding));};
                        // Claim under the same authorization as dispatch. Never block the
                        // dispatcher behind another operation waiting on this lifecycle gate.
                        let receipt=if keyed {
                            let params=&forwarded.value()["params"];
                            let id=params["_meta"]["nexus"]["clientMessageId"].as_str().unwrap_or_default();
                            match authority.claim_prompt(id,params) {
                                PromptClaim::Refuse=>return Done::Replay(key,Some(false)),
                                PromptClaim::Replay(mut rx)=>{
                                    drop(gate);
                                    let accepted=rx.wait_for(Option::is_some).await.ok().and_then(|v|*v);
                                    return Done::Replay(key,accepted);
                                }
                                PromptClaim::First(tx)=>Some(tx),
                            }
                        } else {None};
                        let mut send=Box::pin(async move {sender.send(forwarded).await});
                        let first=futures::poll!(send.as_mut());
                        drop(gate);
                        // Only an already-started keyed admission can outlive dispatch.
                        // Revocation still fences queued writes. The driver joins the
                        // bounded stdin write independently of the model's answer.
                        let result=match (first,receipt) {
                            (std::task::Poll::Ready(result),tx)=>{
                                if let Some(tx)=tx {tx.send_replace(Some(result.is_ok()));}
                                result
                            }
                            (std::task::Poll::Pending,None)=>send.await,
                            (std::task::Poll::Pending,Some(tx))=>{
                                let admitted=admissions.spawn(async move {
                                    let _bytes=_bytes;
                                    if send.await.is_ok() {
                                        tx.send_replace(Some(true));
                                        true
                                    } else {
                                        // A partial write cannot be retried safely. Leave
                                        // the receiver closed without a definite verdict.
                                        false
                                    }
                                });
                                if !matches!(admitted.await,Ok(true)) {return Done::Replay(key,None);}
                                Ok(())
                            }
                        };
                        Done::Send(key,result)
                    }.boxed());
                }
                incoming=async {validating.as_mut().expect("enabled validation").await},if validating.is_some()=>{
                    let (incoming,_bytes)=incoming?;
                    validating=None;
                    let (message,ticket)=incoming.into_parts();
                    let forwarded=match message.kind() {
                        AcpMessageKind::Request=>{
                            if callbacks.len()>=INFLIGHT {return Err(invalid());}
                            sequence=sequence.checked_add(1).ok_or_else(invalid)?;
                            let key=format!("callback:{epoch}:{sequence}");
                            let forwarded=with_id(&message,id_token(&key))?;
                            let bytes=charge(&callback_bytes,&message)?;
                            callbacks.insert(key,Callback {original:message,ticket:ticket.ok_or_else(invalid)?,_bytes:bytes});
                            forwarded
                        }
                        AcpMessageKind::Response=>{
                            let key=message.id().and_then(|v|v.as_str()).ok_or_else(invalid)?;
                            let mut origin=pending.remove(key).ok_or_else(invalid)?;
                            if origin.promoting {return Err(invalid());}
                            let response=with_id(&message,raw_id(&origin.original)?)?;
                            response.validate_response_to(&origin.original).map_err(|_|invalid())?;
                            if let Some(owner)=prompt_owner.as_mut().filter(|owner|owner.key==key) {owner.finished=true;}
                            release_finished(&mut prompt_owner);
                            if authority.bootstrap && origin.original.method()==Some("_nexus/resume_initial_launch") && response.value().get("result").is_some() {
                                if response.value()["result"] != serde_json::json!({"nativeSessionCreated":true,"promotionRequired":true}) || operations.len()>=INFLIGHT {return Err(invalid());}
                                let promotion=authority.promotion.clone().ok_or_else(invalid)?;
                                let guard=PromotionGuard {authority:authority.clone(),retired:retired.clone()};
                                origin.promoting=true;
                                let key=key.to_owned();
                                pending.insert(key.clone(),origin);
                                operations.push(async move {
                                    let result=promotion.promote(&guard).await;
                                    if result.is_ok() && !guard.is_retired() {
                                        guard.authority.state.wake_after_initial_launch(&guard.authority.target.session_id).await;
                                    }
                                    Done::Promote(key,result)
                                }.boxed());
                                continue;
                            }
                            if authority.bootstrap && origin.original.method()==Some("_nexus/resume_initial_launch") {
                                origin.promoting=true;
                                let key=key.to_owned();
                                pending.insert(key.clone(),origin);
                                enqueue_settlement(&egress,&egress_bytes,response,Some(key))?;
                                continue;
                            }
                            response
                        }
                        AcpMessageKind::Notification=>message,
                    };
                    enqueue(&egress,&egress_bytes,forwarded)?;
                }
                incoming=attachment.recv_event(),if validating.is_none()=>{
                    let incoming=match incoming.map_err(|_|invalid())? {
                        None=>break,
                        Some(AcpInboundEvent::Message(incoming))=>incoming,
                        Some(AcpInboundEvent::ContextDescriptor(descriptor))=>{
                            // Opted-in channel only, ahead of its outstanding session/new; the
                            // writer still rechecks disclosure. Anything else is a protocol failure.
                            let key:String=serde_json::from_str(descriptor.response_id()).map_err(|_|invalid())?;
                            let origin=pending.get(&key).filter(|origin|authority.context_descriptors && !origin.promoting && origin.original.method()==Some("session/new")).ok_or_else(invalid)?;
                            enqueue(&egress,&egress_bytes,context_descriptor(&descriptor,&raw_id(&origin.original)?)?)?;
                            continue;
                        }
                    };
                    // A raw driver frame in the reserved namespace is a protocol failure, never written.
                    if incoming.message().method().is_some_and(is_internal_method) {return Err(invalid());}
                    let bytes=charge(&validation_bytes,incoming.message())?;
                    let write=incoming.message().kind()==AcpMessageKind::Request;
                    let authority=authority.clone();let retired=retired.clone();
                    validating=Some(async move {
                        let gate=live_boundary(&authority,&retired,write).await?;
                        drop(gate);
                        Ok((incoming,bytes))
                    }.boxed());
                }
            }
        }
        Ok(())
    }.await;
    // Revoke first, then retire maps and futures; no cancel, replay, or native turn drain.
    retired.cancel();
    attachment.revoke();
    drop(operations);
    drop(validating);
    drop(callbacks);
    drop(pending);
    drop(prompt_owner);
    drop(egress);
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    let closed = attachment.close().await;
    admissions.close();
    admissions.wait().await;
    // Invalid peer input is a channel close, not an error response to an unknown response.
    if result.is_err() || closed.is_err() {
        tracing::debug!("ACP channel closed: protocol, authority, or attachment boundary refused");
    }
    Ok(())
}
