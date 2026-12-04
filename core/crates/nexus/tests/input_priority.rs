use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::input_priority::{as_operator_prompt, is_operator_prompt, OperatorFirstLane};

#[tokio::test]
async fn operator_prompt_takes_the_lane_before_waiting_bus_input() {
    let lane = Arc::new(OperatorFirstLane::default());
    let order = Arc::new(std::sync::Mutex::new(Vec::new()));
    let held = lane.lock_bus().await;
    let bus = {
        let (lane, order) = (lane.clone(), order.clone());
        tokio::spawn(async move {
            let _guard = lane.lock().await;
            order.lock().unwrap().push("bus");
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let operator = {
        let (lane, order) = (lane.clone(), order.clone());
        tokio::spawn(as_operator_prompt(async move {
            assert!(is_operator_prompt());
            let _guard = lane.lock().await;
            order.lock().unwrap().push("operator");
        }))
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(held);
    operator.await.unwrap();
    bus.await.unwrap();
    assert_eq!(*order.lock().unwrap(), vec!["operator", "bus"]);
    assert!(!is_operator_prompt());
}
