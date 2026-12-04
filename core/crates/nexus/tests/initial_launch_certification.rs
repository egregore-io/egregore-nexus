//! Controlled evidence-future boundary, not a forced libSQL scheduler interleaving.
#[path = "../src/daemon/app/pending_certification.rs"]
mod pending_certification;
use nexus_contracts::ContractError;
use pending_certification::PendingCertification;
use std::sync::atomic::{AtomicBool, Ordering};

fn invalid(message: &str) -> ContractError {
    ContractError {
        code: nexus_contracts::codes::INVALID_PARAMS,
        message: message.into(),
    }
}

#[tokio::test]
async fn postwrite_readback_blocks_certification_and_cancellation_never_publishes() {
    for action in ["cancel", "failure", "success", "replaced"] {
        let certificate = PendingCertification::default();
        let wrote = AtomicBool::new(false);
        let readback = tokio::sync::Semaphore::new(0);
        let mut certification = Box::pin(certificate.complete(
            async {
                wrote.store(true, Ordering::Release);
                readback.acquire().await.unwrap().forget();
                if action == "failure" {
                    Err(invalid("controlled readback failure"))
                } else {
                    Ok(())
                }
            },
            |ready| {
                if action == "replaced" {
                    return Err(invalid("controlled replaced registration"));
                }
                // Production performs exactly this inert store under Agent's
                // exact pending-registration exclusion, not this test closure.
                ready.store(true, Ordering::Release);
                Ok(())
            },
        ));
        assert!(futures::poll!(certification.as_mut()).is_pending());
        assert!(wrote.load(Ordering::Acquire));
        assert!(
            !certificate.available(),
            "concurrent attach cannot pass readback"
        );
        if action == "cancel" {
            drop(certification);
            readback.add_permits(1);
            assert!(
                !certificate.available(),
                "cancelled evidence cannot later publish"
            );
            continue;
        }
        readback.add_permits(1);
        assert_eq!(certification.await.is_ok(), action == "success");
        assert_eq!(certificate.available(), action == "success");
        certificate.revoke();
        assert!(!certificate.available());
    }
}
