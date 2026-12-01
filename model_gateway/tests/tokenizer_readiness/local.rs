use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_preparation_keeps_a_ready_and_b_processing_with_one_queue_slot() {
    let _serial = GATEWAYS.lock().await;
    let gateway = Gateway::start(None, true).await;
    seed_a(&gateway).await;
    let (url, gate) = worker("model-b", &[1]).await;
    let id = gateway.create(&url, "model-b").await;
    gate.wait_for_calls(1).await;
    let (_, pending) = gateway.json(&format!("/workers/{id}")).await;
    assert_eq!(pending["status"], "pending");
    assert_eq!(pending["job_status"]["status"], "processing");
    assert_ne!(gateway.infer("model-b").await, StatusCode::OK);
    gateway.stays_ready().await;
    assert_eq!(gateway.hub_calls.load(Ordering::SeqCst), 0);
    gate.release();
    gateway.ready_worker(&id).await;
    assert_eq!(gateway.infer("model-b").await, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_gateway_stays_unready_until_its_first_tokenizer_is_prepared() {
    let _serial = GATEWAYS.lock().await;
    let gateway = Gateway::start(None, true).await;
    let (url, gate) = worker("model-b", &[1]).await;
    let id = gateway.create(&url, "model-b").await;
    gate.wait_for_calls(1).await;
    assert_eq!(
        gateway.json("/readiness").await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        gateway.json(&format!("/workers/{id}")).await.1["status"],
        "pending"
    );
    gate.release();
    gateway.ready_worker(&id).await;
    gateway.wait_ready().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_replicas_deduplicate_and_other_models_do_not_wait_for_their_load() {
    let _serial = GATEWAYS.lock().await;
    let gateway = Gateway::start(None, true).await;
    seed_a(&gateway).await;
    let (url, first) = worker("model-b", &[1]).await;
    let first_id = gateway.create(&url, "model-b").await;
    first.wait_for_calls(1).await;
    let (url, second) = worker("model-b", &[1]).await;
    let second_id = gateway.create(&url, "model-b").await;
    let (url, third) = worker("model-c", &[]).await;
    let third_id = gateway.create(&url, "model-c").await;
    gateway.ready_worker(&third_id).await;
    assert_eq!(third.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        second.calls.load(Ordering::SeqCst),
        0,
        "a replica bypassed the per-model load lock"
    );
    gateway.stays_ready().await;
    first.release();
    gateway.ready_worker(&first_id).await;
    gateway.ready_worker(&second_id).await;
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_cancellation_does_not_publish_a_worker_after_its_bundle_is_released() {
    let _serial = GATEWAYS.lock().await;
    let gateway = Gateway::start(None, true).await;
    seed_a(&gateway).await;
    let (url, gate) = worker("model-b", &[1]).await;
    let id = gateway.create(&url, "model-b").await;
    gate.wait_for_calls(1).await;
    let response = gateway
        .client
        .delete(format!("{}/workers/{id}", gateway.http))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let started = Instant::now();
    while gateway.json(&format!("/workers/{id}")).await.0 != StatusCode::NOT_FOUND {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "cancellation did not interrupt preparation"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    gate.release();
    gateway.stays_ready().await;
    assert_eq!(
        gateway.json(&format!("/workers/{id}")).await.0,
        StatusCode::NOT_FOUND
    );
    // A retry owns a fresh UUID; late cleanup must not remove it.
    let retry = gateway.create(&url, "model-b").await;
    assert_ne!(retry, id);
    gateway.ready_worker(&retry).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_preparation_leaves_a_serving_and_allows_a_clean_same_url_retry() {
    let _serial = GATEWAYS.lock().await;
    let gateway = Gateway::start(None, true).await;
    seed_a(&gateway).await;
    let (url, gate) = worker("model-b", &[1]).await;
    gate.failing.store(true, Ordering::SeqCst);
    let id = gateway.create(&url, "model-b").await;
    gate.wait_for_calls(1).await;
    gateway.stays_ready().await;
    gate.release();
    let started = Instant::now();
    loop {
        let (status, record) = gateway.json(&format!("/workers/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(gateway.json("/readiness").await.0, StatusCode::OK);
        if record["job_status"]["status"] == "failed" {
            assert_eq!(record["is_healthy"], false);
            assert!(
                record["job_status"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("prepare_tokenizer")),
                "{record}"
            );
            break;
        }
        assert!(
            started.elapsed() < WAIT,
            "registration did not report its failure: {record}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    gate.failing.store(false, Ordering::SeqCst);
    let retry = gateway.create(&url, "model-b").await;
    assert_ne!(retry, id);
    gateway.ready_worker(&retry).await;
    assert_eq!(gateway.infer("model-b").await, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_put_keeps_the_old_worker_and_cannot_overwrite_a_newer_put() {
    let _serial = GATEWAYS.lock().await;
    let gateway = Gateway::start(None, true).await;
    let (url, gate) = worker("model-a", &[2]).await;
    let id = gateway.create(&url, "model-a").await;
    gateway.ready_worker(&id).await;
    gateway.wait_ready().await;
    let registration_instance = |log: &str| {
        log.lines()
            .rev()
            .find(|line| {
                line.contains("Workflow started")
                    && line.contains("definition_id=worker_registration")
            })
            .and_then(|line| line.split("instance_id=").nth(1))
            .and_then(|tail| tail.split_whitespace().next())
            .map(str::to_owned)
    };
    gateway_launch::log_with_line(
        &gateway.process.log,
        "definition_id=worker_registration",
        WAIT,
    )
    .unwrap();
    let initial_post = registration_instance(&gateway.logs()).unwrap();
    let response = gateway
        .client
        .put(format!("{}/workers/{id}", gateway.http))
        .json(&spec(&url, "model-b"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    gate.wait_for_calls(2).await;
    // Capture B's workflow before submitting C: URL and job type are shared,
    // while the workflow instance identifies this particular PUT.
    let started = Instant::now();
    let older_put = loop {
        if let Some(instance) =
            registration_instance(&gateway.logs()).filter(|id| id != &initial_post)
        {
            break instance;
        }
        assert!(
            started.elapsed() < WAIT,
            "the older PUT did not log its workflow instance"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    gateway.stays_ready().await;
    let response = gateway
        .client
        .put(format!("{}/workers/{id}", gateway.http))
        .json(&spec(&url, "model-c"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let started = Instant::now();
    loop {
        let (_, current) = gateway.json(&format!("/workers/{id}")).await;
        if current["models"][0]["id"] == "model-c" {
            break;
        }
        assert!(
            started.elapsed() < WAIT,
            "newer replacement did not register: {current}; {}",
            gateway.logs()
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    gate.release();
    let started = Instant::now();
    loop {
        if gateway.logs().lines().any(|line| {
            line.contains("Failed job: type=AddWorker")
                && line.contains(&format!("(instance: {older_put})"))
        }) {
            break;
        }
        assert!(
            started.elapsed() < WAIT,
            "the older PUT did not finish: {}",
            gateway.logs()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (_, current) = gateway.json(&format!("/workers/{id}")).await;
    assert_eq!(current["models"][0]["id"], "model-c");
    assert_eq!(current["status"], "ready");
    assert_eq!(gateway.infer("model-c").await, StatusCode::OK);

    // A replacement that ultimately fails must retain the committed worker.
    gate.failing.store(true, Ordering::SeqCst);
    let response = gateway
        .client
        .put(format!("{}/workers/{id}", gateway.http))
        .json(&spec(&url, "model-d"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let started = Instant::now();
    loop {
        let (_, current) = gateway.json(&format!("/workers/{id}")).await;
        assert_eq!(current["id"], id);
        assert_eq!(current["models"][0]["id"], "model-c");
        assert_eq!(current["status"], "ready");
        assert_eq!(gateway.json("/readiness").await.0, StatusCode::OK);
        assert_eq!(gateway.infer("model-c").await, StatusCode::OK);
        if current["job_status"]["status"] == "failed" {
            break;
        }
        assert!(
            started.elapsed() < WAIT,
            "failed PUT did not terminate: {current}; {}",
            gateway.logs()
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}
