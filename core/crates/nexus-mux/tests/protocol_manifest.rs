use nexus_mux::{
    list_manifests, mux_socket_path, read_client_frame, read_host_frame, read_legacy_host_frame,
    read_manifest, remove_manifest, safe_session_id, write_client_frame, write_host_frame,
    write_legacy_host_frame, write_manifest, ClientFrame, ClientRole, HostFrame, MuxError, MuxManifest,
    ScreenState, LEGACY_PROTOCOL_VERSION, PROTOCOL_VERSION,
};
use tempfile::TempDir;

#[tokio::test]
async fn client_frame_roundtrip_all_variants() {
    let (mut client, mut server) = tokio::io::duplex(64 * 1024);
    let frames = vec![
        ClientFrame::Auth {
            token: "tok-123".into(),
            role: ClientRole::Driver,
            protocol_version: PROTOCOL_VERSION,
        },
        ClientFrame::Auth {
            token: "tok-obs".into(),
            role: ClientRole::Observer,
            protocol_version: LEGACY_PROTOCOL_VERSION,
        },
        ClientFrame::Auth {
            token: "tok-daemon".into(),
            role: ClientRole::Daemon,
            protocol_version: PROTOCOL_VERSION,
        },
        ClientFrame::Input(b"\x1b[200~hello world\x1b[201~\r".to_vec()),
        ClientFrame::FencedInput {
            request_id: 77,
            expected_viewer_seq: 12,
            data: b"\r".to_vec(),
        },
        ClientFrame::Resize {
            cols: 140,
            rows: 48,
        },
        ClientFrame::QueryScreen,
        ClientFrame::Signal(2),
        ClientFrame::Kill,
        ClientFrame::Ping,
    ];

    for f in &frames {
        write_client_frame(&mut client, f).await.unwrap();
    }
    drop(client);

    for expected in &frames {
        let actual = read_client_frame(&mut server).await.unwrap();
        assert_eq!(&actual, expected);
    }
    assert!(matches!(
        read_client_frame(&mut server).await,
        Err(MuxError::Closed)
    ));
}

#[tokio::test]
async fn host_frame_roundtrip_all_variants() {
    let (mut host, mut client) = tokio::io::duplex(64 * 1024);
    let state = ScreenState {
        full: "> prompt".into(),
        non_dim: "> ".into(),
        physical_rows: vec!["> prompt".into(), "".into()],
        row_wrapped: vec![false, false],
        cols: 120,
        rows: 40,
        cursor_row: 0,
        cursor_col: 2,
        cursor_visible: true,
        alt_screen: false,
        child_alive: true,
        child_pid: Some(4242),
    };
    let frames = vec![
        HostFrame::Hello {
            session_id: "s_test_1".into(),
            protocol_version: PROTOCOL_VERSION,
            cols: 120,
            rows: 40,
            child_pid: Some(4242),
            child_alive: true,
        },
        HostFrame::Snapshot {
            seq: 99,
            viewer_input_seq: 7,
            viewer_key_seq: 3,
            cols: 120,
            rows: 40,
            bytes: b"\x1b[Hhello".to_vec(),
        },
        HostFrame::Output {
            seq: 100,
            bytes: b" world".to_vec(),
        },
        HostFrame::Resize {
            cols: 100,
            rows: 30,
        },
        HostFrame::ScreenState(state),
        HostFrame::Exit { exit_code: Some(0) },
        HostFrame::Pong,
        HostFrame::ViewerInput {
            seq: 8,
            key_seq: 4,
            key_bearing: true,
        },
        HostFrame::ViewerInput {
            seq: 9,
            key_seq: 4,
            key_bearing: false,
        },
        HostFrame::FencedInputResult {
            request_id: 77,
            applied: true,
            viewer_input_seq: 12,
            viewer_key_seq: 5,
        },
        HostFrame::FencedInputResult {
            request_id: 78,
            applied: false,
            viewer_input_seq: 13,
            viewer_key_seq: 6,
        },
        HostFrame::Error("unauthorized".into()),
    ];

    for f in &frames {
        write_host_frame(&mut host, f).await.unwrap();
    }
    drop(host);

    for expected in &frames {
        let actual = read_host_frame(&mut client).await.unwrap();
        assert_eq!(&actual, expected);
    }
    assert!(matches!(
        read_host_frame(&mut client).await,
        Err(MuxError::Closed)
    ));
}

#[test]
fn manifest_atomic_write_read_list_remove_and_socket_bounds() {
    let tmp = TempDir::new().unwrap();
    let tmp_other = TempDir::new().unwrap();
    let manifest = MuxManifest {
        session_id: "s_abc123:weird/name.with.dots".into(),
        pid: 12345,
        child_pid: Some(12346),
        scope_unit: Some("nexus-mux-s_abc123.scope".into()),
        socket_path: mux_socket_path(tmp.path(), "s_abc123:weird/name.with.dots"),
        token: "secret-token".into(),
        protocol_version: PROTOCOL_VERSION,
        cols: 120,
        rows: 40,
        created_at_ms: 1_700_000_000_000,
        host_exe: None,
        host_version: None,
    };

    // Different NEXUS_HOME directories with the exact same session_id must never collide.
    assert_ne!(
        mux_socket_path(tmp.path(), "s_same"),
        mux_socket_path(tmp_other.path(), "s_same")
    );

    #[cfg(unix)]
    assert!(
        manifest.socket_path.len() < 100,
        "unix socket path must stay safely under sun_path limit: {}",
        manifest.socket_path
    );

    let path = write_manifest(tmp.path(), &manifest).unwrap();
    assert!(path.exists());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "manifest must be 0600 on unix");
    }

    let loaded = read_manifest(tmp.path(), &manifest.session_id)
        .unwrap()
        .expect("manifest should exist");
    assert_eq!(loaded, manifest);

    let listed = list_manifests(tmp.path()).unwrap();
    assert_eq!(listed, vec![manifest.clone()]);

    remove_manifest(tmp.path(), &manifest.session_id).unwrap();
    assert!(read_manifest(tmp.path(), &manifest.session_id)
        .unwrap()
        .is_none());
    // Second remove is idempotent.
    remove_manifest(tmp.path(), &manifest.session_id).unwrap();

    // Distinct weird IDs must not collide.
    assert_ne!(safe_session_id("a/b"), safe_session_id("a:b"));
}

#[tokio::test]
async fn legacy_auth_omitting_protocol_version_and_legacy_frames_decode_explicitly() {
    use tokio::io::AsyncWriteExt;

    // 1. Legacy v1 Auth JSON omitting `protocol_version` decodes as protocol_version == 1.
    let (mut client, mut server) = tokio::io::duplex(4096);
    let legacy_auth = br#"{"token":"legacy-tok","role":"daemon"}"#;
    let mut header = [0u8; 5];
    header[0] = 0x01;
    header[1..5].copy_from_slice(&(legacy_auth.len() as u32).to_be_bytes());
    client.write_all(&header).await.unwrap();
    client.write_all(legacy_auth).await.unwrap();
    client.flush().await.unwrap();
    drop(client);

    let decoded = read_client_frame(&mut server).await.unwrap();
    assert_eq!(
        decoded,
        ClientFrame::Auth {
            token: "legacy-tok".into(),
            role: ClientRole::Daemon,
            protocol_version: LEGACY_PROTOCOL_VERSION,
        }
    );

    // 2. Legacy v1 12-byte Snapshot with >28 VT bytes and 1-byte ViewerInput preserve every VT byte.
    let (mut host, mut v1_client) = tokio::io::duplex(4096);
    let long_vt_seed = b"\x1b[2J\x1b[HLEGACY_V1_VT_SEED_LONGER_THAN_28_BYTES_INTACT".to_vec();
    assert!(long_vt_seed.len() > 28);
    let snap = HostFrame::Snapshot {
        seq: 42,
        viewer_input_seq: 99,
        viewer_key_seq: 88,
        cols: 100,
        rows: 30,
        bytes: long_vt_seed.clone(),
    };
    write_legacy_host_frame(&mut host, &snap).await.unwrap();
    write_legacy_host_frame(
        &mut host,
        &HostFrame::ViewerInput {
            seq: 10,
            key_seq: 5,
            key_bearing: true,
        },
    )
    .await
    .unwrap();
    // FencedInputResult must be refused on v1 encoder.
    assert!(write_legacy_host_frame(
        &mut host,
        &HostFrame::FencedInputResult {
            request_id: 1,
            applied: true,
            viewer_input_seq: 0,
            viewer_key_seq: 0,
        },
    )
    .await
    .is_err());
    drop(host);

    assert_eq!(
        read_legacy_host_frame(&mut v1_client).await.unwrap(),
        HostFrame::Snapshot {
            seq: 42,
            viewer_input_seq: 0,
            viewer_key_seq: 0,
            cols: 100,
            rows: 30,
            bytes: long_vt_seed,
        }
    );
    assert_eq!(
        read_legacy_host_frame(&mut v1_client).await.unwrap(),
        HostFrame::ViewerInput {
            seq: 0,
            key_seq: 0,
            key_bearing: true,
        }
    );
}
