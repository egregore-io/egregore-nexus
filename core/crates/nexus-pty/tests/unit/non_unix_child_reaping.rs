use super::*;
use portable_pty::{ChildKiller, ExitStatus};
use std::sync::atomic::AtomicUsize;

#[derive(Debug, Default)]
struct Observations {
    waits: AtomicUsize,
    kills: AtomicUsize,
    drops: AtomicUsize,
    kill_fails: AtomicBool,
}

#[derive(Debug)]
struct FakeChild(Arc<Observations>);

#[derive(Debug)]
struct FakeKiller(Arc<Observations>);

impl ChildKiller for FakeKiller {
    fn kill(&mut self) -> std::io::Result<()> {
        self.0.kills.fetch_add(1, Ordering::SeqCst);
        if self.0.kill_fails.load(Ordering::SeqCst) {
            Err(std::io::Error::other("injected kill failure"))
        } else {
            Ok(())
        }
    }

    fn clone_killer(&self) -> Box<dyn ChildKiller + Send + Sync> {
        Box::new(Self(self.0.clone()))
    }
}

impl ChildKiller for FakeChild {
    fn kill(&mut self) -> std::io::Result<()> {
        FakeKiller(self.0.clone()).kill()
    }

    fn clone_killer(&self) -> Box<dyn ChildKiller + Send + Sync> {
        Box::new(FakeKiller(self.0.clone()))
    }
}

impl Child for FakeChild {
    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        Ok(None)
    }

    fn wait(&mut self) -> std::io::Result<ExitStatus> {
        self.0.waits.fetch_add(1, Ordering::SeqCst);
        Ok(ExitStatus::with_exit_code(0))
    }

    fn process_id(&self) -> Option<u32> {
        None
    }

    #[cfg(windows)]
    fn as_raw_handle(&self) -> Option<std::os::windows::io::RawHandle> {
        None
    }
}

impl Drop for FakeChild {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn non_unix_failed_thread_start_refuses_live_handle_without_waiting() {
    for kill_fails in [false, true] {
        let observations = Arc::new(Observations::default());
        observations.kill_fails.store(kill_fails, Ordering::SeqCst);
        let result =
            NonUnixReapingChild::spawn_with(Box::new(FakeChild(observations.clone())), |_job| {
                Err(std::io::Error::other("injected thread start failure"))
            });
        assert!(
            matches!(result, Err(PtyError::Spawn(ref message)) if message.contains("reaper")),
            "a failed reaper must fail PTY creation, never return an indefinitely-live handle"
        );
        assert_eq!(observations.waits.load(Ordering::SeqCst), 0);
        assert_eq!(observations.kills.load(Ordering::SeqCst), 1);
        assert_eq!(observations.drops.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn non_unix_successful_start_stays_alive_until_wait_finishes() {
    let observations = Arc::new(Observations::default());
    let mut deferred = None;
    let reaping =
        NonUnixReapingChild::spawn_with(Box::new(FakeChild(observations.clone())), |job| {
            deferred = Some(job);
            Ok(())
        })
        .unwrap();
    assert!(reaping.is_alive());
    assert_eq!(observations.kills.load(Ordering::SeqCst), 0);
    deferred.unwrap()();
    assert!(!reaping.is_alive());
    assert!(reaping.killer.lock().unwrap().is_none());
    reaping.kill_and_reap().unwrap();
    assert_eq!(observations.waits.load(Ordering::SeqCst), 1);
    assert_eq!(observations.kills.load(Ordering::SeqCst), 0);
    assert_eq!(observations.drops.load(Ordering::SeqCst), 1);
}

#[test]
fn non_unix_normal_thread_reaps_and_retires_the_handle() {
    let observations = Arc::new(Observations::default());
    let reaping = NonUnixReapingChild::spawn(Box::new(FakeChild(observations.clone()))).unwrap();
    let guard = reaping.killer.lock().unwrap();
    let (guard, timeout) = reaping
        .exit_cvar
        .wait_timeout_while(guard, Duration::from_secs(2), |slot| slot.is_some())
        .unwrap();
    assert!(!timeout.timed_out());
    assert!(guard.is_none());
    assert!(!reaping.is_alive());
    assert_eq!(observations.waits.load(Ordering::SeqCst), 1);
    assert_eq!(observations.kills.load(Ordering::SeqCst), 0);
}
