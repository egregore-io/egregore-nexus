//! Benchmark and live interop check for `nexus-transport` against a real running Nexus daemon.
//! Usage: bench_daemon <nexus_home> [seq_count] [conc_count]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nexus_transport::signing::{
    live_command_status_target_digest, validate_attestation, OperatorKeyAttestation,
    OperatorSigner,
};
use nexus_transport::{NexusTransport, TransportErrorState, MAX_FRAME_LEN};
use serde_json::{json, Value};
use uuid::Uuid;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

async fn send_correlated(
    tx: &NexusTransport,
    call: Value,
) -> Result<Value, String> {
    let request_id = Uuid::new_v4().to_string();
    let frame = json!({
        "version": 1,
        "token": tx.endpoint().token,
        "requestId": request_id,
        "call": call,
    });
    let bytes = serde_json::to_vec(&frame).map_err(|e| e.to_string())?;
    let reply_bytes = tx
        .write_raw(&bytes, || true)
        .await
        .map_err(|e| format!("{:?}: {}", e.state, e.message))?;
    let reply: Value = serde_json::from_slice(&reply_bytes).map_err(|e| e.to_string())?;
    if reply.get("version").and_then(Value::as_u64) != Some(1)
        || reply.get("requestId").and_then(Value::as_str) != Some(request_id.as_str())
    {
        return Err(format!("uncorrelated reply: {reply}"));
    }
    if let Some(err) = reply.get("error").filter(|v| !v.is_null()) {
        return Err(format!("refused: {err}"));
    }
    reply
        .get("result")
        .cloned()
        .ok_or_else(|| "missing result".to_string())
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let home = PathBuf::from(args.next().expect("usage: bench_daemon <nexus_home> [seq] [conc]"));
    let seq_count: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(100);
    let conc_count: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(50);

    let tx = Arc::new(NexusTransport::connect(home, Duration::from_secs(10)).unwrap());
    let signer = Arc::new(OperatorSigner::generate());

    // 1. Register ephemeral Ed25519 operator key and validate attestation.
    let reg = send_correlated(
        &tx,
        json!({
            "mode": "query",
            "method": "local.operator.proof.register",
            "params": { "pubkey": signer.pubkey_b64() }
        }),
    )
    .await
    .expect("local.operator.proof.register failed");
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.get("attestation").cloned().expect("missing attestation"))
            .expect("invalid attestation");
    validate_attestation(
        &att,
        tx.daemon_boot_id(),
        signer.pubkey_b64(),
        std::process::id(),
        now_ms(),
        5_000,
    )
    .expect("attestation validation failed");
    println!(
        "REGISTERED boot={} pid={} ok=true",
        tx.daemon_boot_id(),
        std::process::id()
    );

    // 2. Oversized boundary check (> 24 MiB) -> NotReached before write.
    let oversized = vec![b'x'; MAX_FRAME_LEN + 1];
    let err = tx.write_raw(&oversized, || true).await.unwrap_err();
    assert_eq!(err.state, TransportErrorState::NotReached);
    println!("BOUNDARY_FRAME_24MIB_PLUS_1 state={:?}", err.state);

    // 3. One signed status lookup with tampered digest -> explicitly refused.
    let bad_proof = signer
        .sign_proof(
            tx.daemon_boot_id(),
            "live.command.status",
            live_command_status_target_digest("wrong_call"),
            att.clone(),
        )
        .unwrap();
    let tampered = send_correlated(
        &tx,
        json!({
            "mode": "query",
            "method": "live.command.status",
            "params": {
                "callId": "real_call",
                "operatorProof": bad_proof
            }
        }),
    )
    .await;
    assert!(
        tampered.is_err() && tampered.as_ref().unwrap_err().starts_with("refused:"),
        "expected tampered proof refusal, got {tampered:?}"
    );
    println!("TAMPERED_PROOF_REFUSED ok=true ({})", tampered.unwrap_err());

    // 4. Sequential signed orders against real daemon (with per-stage microsecond breakdown).
    let mut seq_us = Vec::with_capacity(seq_count);
    let mut sign_us = Vec::with_capacity(seq_count);
    let mut wire_us = Vec::with_capacity(seq_count);
    let mut disk_us = Vec::with_capacity(seq_count);
    for i in 0..seq_count {
        let call_id = format!("bench_seq_{i}_{}", Uuid::new_v4());
        let t0 = Instant::now();
        let proof = signer
            .sign_proof(
                tx.daemon_boot_id(),
                "live.command.status",
                live_command_status_target_digest(&call_id),
                att.clone(),
            )
            .unwrap();
        let t_sign = t0.elapsed();
        let request_id = Uuid::new_v4().to_string();
        let frame = json!({
            "version": 1,
            "token": tx.endpoint().token,
            "requestId": request_id,
            "call": {
                "mode": "query",
                "method": "live.command.status",
                "params": {
                    "callId": call_id,
                    "operatorProof": proof
                }
            }
        });
        let bytes = serde_json::to_vec(&frame).unwrap();
        let t_d0 = Instant::now();
        let _ = nexus_transport::read_daemon_ipc_endpoint(tx.nexus_home());
        let t_disk = t_d0.elapsed();
        let t_w0 = Instant::now();
        let reply_bytes = tx.write_raw(&bytes, || true).await.expect("write_raw failed");
        let t_wire = t_w0.elapsed();
        let reply: Value = serde_json::from_slice(&reply_bytes).unwrap();
        assert_eq!(reply["result"]["ok"].as_bool(), Some(true));
        seq_us.push(t0.elapsed().as_micros());
        sign_us.push(t_sign.as_micros());
        disk_us.push(t_disk.as_micros());
        wire_us.push(t_wire.as_micros());
    }
    seq_us.sort_unstable();
    sign_us.sort_unstable();
    disk_us.sort_unstable();
    wire_us.sort_unstable();
    println!(
        "SEQ_SIGNED n={} p50={:.3}ms p95={:.3}ms max={:.3}ms (sign_p50={:.3}ms single_manifest_p50={:.3}ms write_raw_p50={:.3}ms)",
        seq_count,
        seq_us[seq_count / 2] as f64 / 1000.0,
        seq_us[(seq_count * 95) / 100] as f64 / 1000.0,
        seq_us[seq_count - 1] as f64 / 1000.0,
        sign_us[seq_count / 2] as f64 / 1000.0,
        disk_us[seq_count / 2] as f64 / 1000.0,
        wire_us[seq_count / 2] as f64 / 1000.0,
    );

    // 5. Concurrent signed orders (default 50 at once) against real daemon.
    let t_conc = Instant::now();
    let mut handles = Vec::with_capacity(conc_count);
    for i in 0..conc_count {
        let tx = tx.clone();
        let signer = signer.clone();
        let att = att.clone();
        handles.push(tokio::spawn(async move {
            let call_id = format!("bench_conc_{i}_{}", Uuid::new_v4());
            let t0 = Instant::now();
            let proof = signer
                .sign_proof(
                    tx.daemon_boot_id(),
                    "live.command.status",
                    live_command_status_target_digest(&call_id),
                    att,
                )
                .unwrap();
            let res = send_correlated(
                &tx,
                json!({
                    "mode": "query",
                    "method": "live.command.status",
                    "params": {
                        "callId": call_id,
                        "operatorProof": proof
                    }
                }),
            )
            .await
            .expect("signed concurrent live.command.status failed");
            assert_eq!(res.get("ok").and_then(Value::as_bool), Some(true));
            t0.elapsed().as_micros()
        }));
    }
    let mut conc_us = Vec::with_capacity(conc_count);
    for h in handles {
        conc_us.push(h.await.unwrap());
    }
    let conc_total_ms = t_conc.elapsed().as_secs_f64() * 1000.0;
    conc_us.sort_unstable();
    println!(
        "CONC_SIGNED n={} wall={:.3}ms p50={:.3}ms p95={:.3}ms max={:.3}ms",
        conc_count,
        conc_total_ms,
        conc_us[conc_count / 2] as f64 / 1000.0,
        conc_us[(conc_count * 95) / 100] as f64 / 1000.0,
        conc_us[conc_count - 1] as f64 / 1000.0
    );

    // 6. Stage-by-stage breakdown (connect vs manifest vs write vs read) on 100 calls.
    #[cfg(unix)]
    {
        let (mut c_us, mut m_us, mut wr_us, mut rd_us) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for i in 0..100 {
            let call_id = format!("bench_bd_{i}_{}", Uuid::new_v4());
            let proof = signer
                .sign_proof(
                    tx.daemon_boot_id(),
                    "live.command.status",
                    live_command_status_target_digest(&call_id),
                    att.clone(),
                )
                .unwrap();
            let frame = json!({
                "version": 1,
                "token": tx.endpoint().token,
                "requestId": Uuid::new_v4().to_string(),
                "call": {
                    "mode": "query",
                    "method": "live.command.status",
                    "params": { "callId": call_id, "operatorProof": proof }
                }
            });
            let bytes = serde_json::to_vec(&frame).unwrap();
            let t0 = Instant::now();
            let mut s = tokio::net::UnixStream::connect(&tx.endpoint().path).await.unwrap();
            let tc = t0.elapsed();
            let t1 = Instant::now();
            let _ = nexus_transport::read_daemon_ipc_endpoint(tx.nexus_home());
            let tm = t1.elapsed();
            let t2 = Instant::now();
            nexus_transport::write_raw_frame(&mut s, &bytes).await.unwrap();
            let tw = t2.elapsed();
            let t3 = Instant::now();
            let _ = nexus_transport::read_raw_frame(&mut s).await.unwrap();
            let tr = t3.elapsed();
            c_us.push(tc.as_micros());
            m_us.push(tm.as_micros());
            wr_us.push(tw.as_micros());
            rd_us.push(tr.as_micros());
        }
        c_us.sort_unstable();
        m_us.sort_unstable();
        wr_us.sort_unstable();
        rd_us.sort_unstable();
        println!(
            "BREAKDOWN_100 p50: connect={:.3}ms manifest={:.3}ms write={:.3}ms read={:.3}ms",
            c_us[50] as f64 / 1000.0,
            m_us[50] as f64 / 1000.0,
            wr_us[50] as f64 / 1000.0,
            rd_us[50] as f64 / 1000.0,
        );
    }
}
