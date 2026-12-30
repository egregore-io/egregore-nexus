fn main() {
    let commands = nexus::daemon::routing::Thread::commands();
    println!("{}", serde_json::to_string_pretty(commands).unwrap());
}
