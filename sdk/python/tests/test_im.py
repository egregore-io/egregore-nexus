import io
import json
import pytest

from egregore.nexus.im import (
    TRANSPORT_PROTOCOL_VERSION,
    ImAdapter,
    receipt,
    reject,
    retry,
    uncertain,
)


@pytest.mark.asyncio
async def test_im_adapter_roundtrip_and_redaction():
    seen_creds_repr = ""
    seen_token = ""
    closed = False

    def on_connect(ctx):
        nonlocal seen_creds_repr, seen_token
        seen_creds_repr = repr(ctx.credentials)
        seen_token = ctx.credentials["botToken"]
        ctx.emit_message(
            ingress_id="m_py_1",
            external_user_id="U1",
            display_name="Owner",
            chat_id="C1",
            text="hello from py im",
            room_kind="channel",
            sent_at=2000,
            mentions_self=True,
        )

        def cleanup():
            nonlocal closed
            closed = True

        return cleanup

    def on_send(delivery, _ctx):
        oid = delivery["obligationId"]
        if oid == "ob_ok":
            return receipt("ext_200")
        if oid == "ob_retry":
            return retry("ratelimited", retry_after_ms=3000)
        if oid == "ob_reject":
            return reject("channel_not_found")
        if oid == "ob_throw":
            raise RuntimeError("network dropped mid-post")
        return uncertain("unknown")

    inbound = [
        {
            "t": "transport/init",
            "protocolVersions": [1, 2],
            "config": {"mirrorThreads": True},
            "generation": 1,
            "account": {"accountId": "slack", "provider": "slack", "workspace": "T1", "mode": "relay"},
            "credentials": {"botToken": "xoxb-secret-py"},
            "since": 1000,
        },
        {"t": "transport/deliver", "obligationId": "ob_ok", "externalChatId": "C1", "lane": {"kind": "thread", "name": "design"}, "text": "hi"},
        {"t": "transport/deliver", "obligationId": "ob_retry", "externalChatId": "C1", "lane": {"kind": "thread", "name": "design"}, "text": "hi"},
        {"t": "transport/deliver", "obligationId": "ob_reject", "externalChatId": "C1", "lane": {"kind": "thread", "name": "design"}, "text": "hi"},
        {"t": "transport/deliver", "obligationId": "ob_throw", "externalChatId": "C1", "lane": {"kind": "thread", "name": "design"}, "text": "hi"},
        {"t": "transport/query", "id": "q1", "op": "rooms"},
        {"t": "transport/query", "id": "q2", "op": "members", "room": "C1"},
        {"t": "transport/query", "id": "q3", "op": "ensureRoom", "threadName": "ops"},
        {"t": "transport/shutdown"},
    ]
    in_buf = io.StringIO("\n".join(json.dumps(f) for f in inbound) + "\n")
    out_buf = io.StringIO()

    adapter = ImAdapter(
        connect=on_connect,
        send=on_send,
        rooms=lambda _ctx: [{"id": "C1", "name": "general"}],
        members=lambda room, _ctx: [{"id": "U1", "room": room}],
        ensure_room=lambda name, _ctx: f"C_{name}",
        input_stream=in_buf,
        output_stream=out_buf,
    )
    await adapter.run()

    frames = [json.loads(line) for line in out_buf.getvalue().splitlines() if line.strip()]
    assert seen_token == "xoxb-secret-py"
    assert "xoxb-secret-py" not in seen_creds_repr
    assert "xoxb-secret-py" not in out_buf.getvalue()
    assert closed is True
    assert frames[0] == {"t": "transport/hello", "protocolVersion": TRANSPORT_PROTOCOL_VERSION}
    assert any(f.get("t") == "transport/ingress" and f.get("ingressId") == "m_py_1" for f in frames)
    assert any(f.get("t") == "transport/receipt" and f.get("externalMessageId") == "ext_200" for f in frames)
    assert any(f.get("t") == "transport/retry" and f.get("retryAfterMs") == 3000 for f in frames)
    assert any(f.get("t") == "transport/reject" and f.get("reason") == "channel_not_found" for f in frames)
    assert any(f.get("t") == "transport/uncertain" and f.get("reason") == "send_threw" for f in frames)
    assert any(f.get("t") == "transport/result" and f.get("id") == "q1" and f.get("ok") is True for f in frames)
    assert any(f.get("t") == "transport/result" and f.get("id") == "q2" and f.get("rows") == [{"id": "U1", "room": "C1"}] for f in frames)
    assert any(f.get("t") == "transport/result" and f.get("id") == "q3" and f.get("roomId") == "C_ops" for f in frames)
    assert any(f.get("t") == "transport/health" and f.get("state") == "stopped" for f in frames)


def test_im_adapter_validation():
    with pytest.raises(TypeError):
        ImAdapter(send="not-callable")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        receipt("")
    with pytest.raises(TypeError):
        retry("x", retry_after_ms=-1)
