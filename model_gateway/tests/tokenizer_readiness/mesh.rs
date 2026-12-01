use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_prepares_its_own_tokenizer_before_importing_a_ready_worker() {
    let _serial = GATEWAYS.lock().await;
    let owner = Gateway::start(Some(("owner", None)), true).await;
    let peer = Gateway::start(Some(("peer", Some(owner.mesh_port))), true).await;
    seed_a(&owner).await;
    let started = Instant::now();
    while peer.json("/readiness").await.0 != StatusCode::OK {
        assert!(
            started.elapsed() < WAIT,
            "mesh did not import A: {}",
            peer.logs()
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let (url, gate) = worker("model-b", &[2]).await;
    let id = owner.create(&url, "model-b").await;
    owner.ready_worker(&id).await;
    gate.wait_for_calls(2).await;
    assert_eq!(
        peer.json(&format!("/workers/{id}")).await.0,
        StatusCode::NOT_FOUND
    );
    owner.stays_ready().await;
    peer.stays_ready().await;
    assert_ne!(peer.infer("model-b").await, StatusCode::OK);
    gate.release();
    peer.ready_worker(&id).await;
    assert_eq!(peer.infer("model-b").await, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mesh_tombstone_cancels_preparation_without_resurrecting_the_import() {
    let _serial = GATEWAYS.lock().await;
    let owner = Gateway::start(Some(("owner", None)), true).await;
    let peer = Gateway::start(Some(("peer", Some(owner.mesh_port))), true).await;
    seed_a(&owner).await;
    peer.wait_ready().await;
    let (url, gate) = worker("model-b", &[2]).await;
    let id = owner.create(&url, "model-b").await;
    owner.ready_worker(&id).await;
    gate.wait_for_calls(2).await;
    let response = owner
        .client
        .delete(format!("{}/workers/{id}", owner.http))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let started = Instant::now();
    while owner.json(&format!("/workers/{id}")).await.0 != StatusCode::NOT_FOUND {
        assert!(started.elapsed() < WAIT, "owner did not remove B");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    gateway_launch::log_with_line(
        &peer.process.log,
        &format!("Ended mesh tokenizer preparation worker_id=\"{id}\""),
        WAIT,
    )
    .unwrap();
    gate.release();
    peer.stays_ready().await;
    for _ in 0..20 {
        assert_eq!(
            peer.json(&format!("/workers/{id}")).await.0,
            StatusCode::NOT_FOUND,
            "{}",
            peer.logs()
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_newer_mesh_generation_wins_over_a_held_older_tokenizer_load() {
    let _serial = GATEWAYS.lock().await;
    let owner = Gateway::start(Some(("owner", None)), true).await;
    let peer = Gateway::start(Some(("peer", Some(owner.mesh_port))), true).await;
    seed_a(&owner).await;
    peer.wait_ready().await;
    let (url, gate) = worker("model-b", &[2]).await;
    let id = owner.create(&url, "model-b").await;
    owner.ready_worker(&id).await;
    gate.wait_for_calls(2).await;
    let response = owner
        .client
        .put(format!("{}/workers/{id}", owner.http))
        .json(&spec(&url, "model-c"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let started = Instant::now();
    loop {
        let (_, current) = peer.json(&format!("/workers/{id}")).await;
        if current["models"][0]["id"] == "model-c" && current["status"] == "ready" {
            break;
        }
        assert!(
            started.elapsed() < WAIT,
            "new mesh generation was not imported: {current}; {}",
            peer.logs()
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    gate.release();
    gateway_launch::log_with_line(
        &peer.process.log,
        &format!("Ended mesh tokenizer preparation worker_id=\"{id}\" model_id=\"model-b\""),
        WAIT,
    )
    .unwrap();
    peer.stays_ready().await;
    assert_eq!(
        peer.json(&format!("/workers/{id}")).await.1["models"][0]["id"],
        "model-c"
    );
    assert_eq!(peer.infer("model-c").await, StatusCode::OK);
}
