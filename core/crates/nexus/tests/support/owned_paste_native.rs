// Real native TUI, synthetic loopback provider, isolated credentials-free HOME. This is not
// authenticated/provider-model validation. Production hook receipt correlation has separate tests.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires explicit native executable and empty disposable artifact directory"]
async fn t464_native_claude_owned_paste_recovers_once_after_thirty_seconds() {
    use nexus_pty::command::apply_headed_terminal_environment;
    use nexus_pty::PtySession;
    use portable_pty::CommandBuilder;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    let program = std::env::var("NEXUS_T464_NATIVE_PROGRAM").expect("explicit executable");
    let dir = PathBuf::from(std::env::var("NEXUS_T464_NATIVE_DIR").expect("artifact dir"));
    assert!(dir.is_absolute() && dir.read_dir().unwrap().next().is_none());
    let home = dir.join("home");
    std::fs::create_dir_all(home.join("config")).unwrap();
    let cwd = dir.join("workspace");
    std::fs::create_dir(&cwd).unwrap();
    // The fixture's own disposable workspace/key only. --bare disables keychain reads, user hooks,
    // plugins and CLAUDE.md discovery; no operator settings or credentials are read or copied.
    std::fs::write(home.join(".claude.json"), serde_json::to_vec(&serde_json::json!({
        "hasCompletedOnboarding":true,"theme":"dark",
        "projects":{cwd.to_str().unwrap():{"hasTrustDialogAccepted":true}},
        "customApiKeyResponses":{"approved":["t464-loopback-only"],"rejected":[]}
    })).unwrap()).unwrap();
    let receipt = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let stopped = Arc::new(AtomicBool::new(false));
    let stop = stopped.clone();
    let accepted = receipt.clone();
    let requests = dir.join("requests.jsonl");
    let server = std::thread::spawn(move || {
        while !stop.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(10)); continue;
            };
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut bytes = Vec::new();
            let mut buffer = [0; 8192];
            let (header, length) = loop {
                let n = stream.read(&mut buffer).unwrap_or(0);
                if n == 0 { break (0, 0); }
                bytes.extend_from_slice(&buffer[..n]);
                if let Some(i) = bytes.windows(4).position(|v| v == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&bytes[..i]);
                    let length = header.lines().find_map(|l|
                        l.to_ascii_lowercase().strip_prefix("content-length:")
                            .and_then(|n| n.trim().parse::<usize>().ok())).unwrap_or(0);
                    break (i + 4, length);
                }
                assert!(bytes.len() < 128 * 1024);
            };
            if header == 0 { continue; }
            while bytes.len() < header + length {
                let n = stream.read(&mut buffer).unwrap_or(0);
                if n == 0 { break; }
                bytes.extend_from_slice(&buffer[..n]);
                assert!(bytes.len() < 2 * 1024 * 1024);
            }
            let body: serde_json::Value = serde_json::from_slice(&bytes[header..]).unwrap_or_default();
            if native_fixture_has_exact_bus_input(&body) {
                use std::fs::OpenOptions;
                let mut log = OpenOptions::new().create(true).append(true).open(&requests).unwrap();
                writeln!(log, "{}", body).unwrap();
                accepted.store(true, Ordering::SeqCst);
            }
            let response = if String::from_utf8_lossy(&bytes[..header]).contains("count_tokens") {
                "{\"input_tokens\":10}".to_string()
            } else {
                let events = [
                    ("message_start", serde_json::json!({"type":"message_start","message":{"id":"msg_t464_fixture","type":"message","role":"assistant","model":"claude-sonnet-4-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":0}}})),
                    ("content_block_start", serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}})),
                    ("content_block_delta", serde_json::json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"FIXTURE_OK"}})),
                    ("content_block_stop", serde_json::json!({"type":"content_block_stop","index":0})),
                    ("message_delta", serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":3}})),
                    ("message_stop", serde_json::json!({"type":"message_stop"})),
                ];
                events.iter().map(|(kind, data)| format!("event: {kind}\ndata: {data}\n\n")).collect()
            };
            let content_type = if response.starts_with('{') { "application/json" } else { "text/event-stream" };
            let _ = write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len());
        }
    });
    struct ServerCleanup(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);
    impl Drop for ServerCleanup { fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        if let Some(thread) = self.1.take() { let _ = thread.join(); }
    }}
    let _server = ServerCleanup(stopped, Some(server));
    let mut command = CommandBuilder::new(&program);
    command.env_clear();
    for (key, value) in [
        ("PATH", format!("{}:/usr/bin:/bin", Path::new(&program).parent().unwrap().display())),
        ("HOME", home.display().to_string()),
        ("CLAUDE_CONFIG_DIR", home.display().to_string()),
        ("XDG_CONFIG_HOME", home.join("config").display().to_string()),
        ("XDG_DATA_HOME", home.join("data").display().to_string()),
        ("NEXUS_HOME", home.join("nexus").display().to_string()),
        ("ANTHROPIC_API_KEY", "t464-loopback-only".into()),
        ("ANTHROPIC_BASE_URL", format!("http://{address}")),
        ("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1".into()),
        ("DISABLE_AUTOUPDATER", "1".into()),
        ("LANG", "C.UTF-8".into()),
    ] { command.env(key, value); }
    command.cwd(&cwd);
    for arg in ["--bare", "--settings", "{}", "--setting-sources", "", "--strict-mcp-config", "--mcp-config", "{\"mcpServers\":{}}", "--tools", "", "--permission-mode", "dontAsk", "--model", "claude-sonnet-4-5"] { command.arg(arg); }
    apply_headed_terminal_environment(&mut command);
    let pty = Arc::new(PtySession::spawn(command, PtySize { cols:120, rows:38, pixel_width:0,pixel_height:0 }).unwrap());
    struct NativeCleanup(Arc<PtySession>);
    impl Drop for NativeCleanup { fn drop(&mut self) { let _ = self.0.kill(); }}
    let _child = NativeCleanup(pty.clone());
    let claimed = Arc::new(AtomicBool::new(false));
    struct DropFirstEnter { pty:Arc<PtySession>, enters:Arc<AtomicUsize>, claimed:Arc<AtomicBool>, times:Arc<Mutex<Vec<Instant>>> }
    impl nexus_pty::TerminalWriter for DropFirstEnter {
        fn write_bytes(&self, bytes:&[u8]) -> Result<(),String> {
            if bytes == b"\r" {
                let n = self.enters.fetch_add(1, Ordering::SeqCst) + 1;
                self.times.lock().unwrap().push(Instant::now());
                if n == 1 { return Ok(()); }
                assert_eq!(n, 2); assert!(self.claimed.load(Ordering::SeqCst));
            }
            self.pty.write(bytes).map_err(|e| e.to_string())
        }
    }
    struct NativeTerminal { pty:Arc<PtySession>, writer:Arc<DropFirstEnter> }
    impl TerminalBackend for NativeTerminal {
        fn attach(&self)->nexus_pty::TerminalAttachment { nexus_pty::TerminalAttachment { reader:self.pty.subscribe(),writer:self.writer.clone() } }
        fn resize(&self, cols:u16,rows:u16)->Result<(),String> { TerminalBackend::resize(self.pty.as_ref(),cols,rows) }
        fn current_size(&self)->Option<(u16,u16)> {Some((120,38))}
    }
    let enters = Arc::new(AtomicUsize::new(0));
    let times = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::new(DropFirstEnter {pty:pty.clone(),enters:enters.clone(),claimed:claimed.clone(),times:times.clone()});
    let terminal = ScreenModelBackend::wrap(Arc::new(NativeTerminal { pty:pty.clone(),writer }));
    let deadline = Instant::now()+Duration::from_secs(40);
    loop {
        let screen = terminal.contents();
        std::fs::write(dir.join("startup.txt"), &screen).unwrap();
        if TuiSubmitStrategy::Claude.prompt_rendered(&screen)
            && TuiSubmitStrategy::Claude.inspect_composer_draft(&screen,&terminal.draft_panes_for(TuiSubmitStrategy::Claude).1) == nexus_pty::ComposerDraftState::Empty { break; }
        assert!(Instant::now()<deadline,"native startup unavailable: inspect startup.txt");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let owner = RecoveryOwner { lane:Mutex::new(()),current:AtomicBool::new(true),counter:Arc::new(AtomicU64::new(0)),idle:AtomicBool::new(true) };
    let audit = Arc::new(RecoveryAudit { claimed,outcomes:Mutex::new(Vec::new()),during_claim:None,refuse_claim:false });
    let context = BusTurnContext::new(SessionId("s_owned".into()), vec![nexus_contracts::MessageId("m_owned".into())],Some(audit.clone()))
        .with_receipt("pty_fixture_owner".into(), Arc::new(move || receipt.load(Ordering::SeqCst)));
    let watcher_terminal = terminal.clone(); let screens=dir.clone();
    let watcher = tokio::spawn(async move {
        for second in 1..=36 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let view = watcher_terminal.paste_view(TuiSubmitStrategy::Claude);
            std::fs::write(screens.join(format!("screen-{second:02}.txt")), &view.full).unwrap();
            std::fs::write(screens.join(format!("screen-{second:02}.json")),serde_json::to_vec_pretty(&serde_json::json!({
                "outputCoherent":view.output_coherent,"full":view.full,"nonDim":view.non_dim,
                "cols":view.cols,"rows":view.rows,"cursorRow":view.cursor_row,"cursorCol":view.cursor_col
            })).unwrap()).unwrap();
            std::fs::write(screens.join(format!("screen-{second:02}.ansi")),watcher_terminal.snapshot().unwrap().bytes).unwrap();
        }
    });
    struct WatchCleanup(tokio::task::JoinHandle<()>);
    impl Drop for WatchCleanup {fn drop(&mut self){self.0.abort();}}
    let _watch = WatchCleanup(watcher);
    let started=Instant::now();
    let result = write_headed_raw_prompt_with_recovery(pty.as_ref(),&terminal,&owner,
        HeadedComposerProfile {strategy:TuiSubmitStrategy::Claude,append_trailing_newline:true,paste_settle:CLAUDE_RAW_PASTE_SETTLE,label:"native fixture"},
        "<nexus-batch>\n<nexus id=\"m_owned\">Reply FIXTURE_OK.</nexus>\n</nexus-batch>", false,
        HeadedDeliveryConfig::default(),None,Some(&context),BusRecoveryTiming::default()).await;
    std::fs::write(dir.join("final.txt"),terminal.contents()).unwrap();
    std::fs::write(dir.join("result.json"),serde_json::to_vec_pretty(&serde_json::json!({"result":format!("{result:?}"),"elapsedMs":started.elapsed().as_millis(),"enters":enters.load(Ordering::SeqCst),"outcomes":format!("{:?}",audit.outcomes.lock().unwrap()),"receiptSource":"real native API request to synthetic loopback provider; not production hook or paid model validation"})).unwrap()).unwrap();
    assert!(result.is_ok(),"{result:?}");
    assert_eq!(enters.load(Ordering::SeqCst),2);
    let times=times.lock().unwrap();
    assert!(times[1].duration_since(times[0])>=Duration::from_secs(29));
    assert!(context.was_accepted());
    assert_eq!(*audit.outcomes.lock().unwrap(),vec![BusPasteOutcome::EnterSent,BusPasteOutcome::Accepted]);
}


fn native_fixture_has_exact_bus_input(body: &serde_json::Value) -> bool {
    const EXPECTED: &str = "<nexus-batch>\n<nexus id=\"m_owned\">Reply FIXTURE_OK.</nexus>\n</nexus-batch>";
    body["stream"] == true && body["messages"].as_array().is_some_and(|messages|
        messages.iter().filter(|m| m["role"] == "user").any(|m|
            m["content"].as_array().is_some_and(|parts| parts.iter().any(|part|
                part["type"] == "text" && part["text"].as_str().is_some_and(|text| text.contains(EXPECTED))
            ))
        )
    )
}

#[test]
fn t464_native_fixture_receipt_requires_the_complete_owned_user_input() {
    let text = "\n\n<pasted_content id=\"c286\">\n<nexus-batch>\n<nexus id=\"m_owned\">Reply FIXTURE_OK.</nexus>\n</nexus-batch>\n</pasted_content id=\"c286\">\n";
    let body=serde_json::json!({"stream":true,"messages":[{"role":"user","content":[{"type":"text","text":text}]}]});
    assert!(native_fixture_has_exact_bus_input(&body));
    let mut bad=body.clone(); bad["messages"][0]["role"]="assistant".into();
    assert!(!native_fixture_has_exact_bus_input(&bad));
    let mut bad=body.clone(); bad["stream"]=false.into();
    assert!(!native_fixture_has_exact_bus_input(&bad));
    let mut bad=body; bad["messages"][0]["content"][0]["text"]=text.replace("Reply FIXTURE_OK.","different content").into();
    assert!(!native_fixture_has_exact_bus_input(&bad));
}
