use super::*;
use crate::{
    app_context::testing::app_context_for_tests,
    config::RouterConfig,
    routers::common::snapshot::WorkerRegistry,
    workflow::{steps::create_worker_workflow_data, WorkerRegistrationMode},
};

#[test]
fn only_eligible_registrations_get_the_full_preparation_budget() {
    for wait in [false, true] {
        for disable_autoload in [false, true] {
            let app = app_context_for_tests(
                RouterConfig::builder()
                    .wait_for_tokenizer(wait)
                    .disable_tokenizer_autoload(disable_autoload)
                    .build_unchecked(),
                Arc::new(WorkerRegistry::new()),
                None,
            );
            for kind in [None, Some(WorkerKind::Local), Some(WorkerKind::External)] {
                for wire in [
                    None,
                    Some(ConnectionMode::Http),
                    Some(ConnectionMode::Grpc),
                    Some(ConnectionMode::Zmq),
                ] {
                    let mut data = create_worker_workflow_data(
                        openai_protocol::worker::WorkerSpec::new("bare:8000"),
                        WorkerRegistrationMode::CreateOnly,
                        Arc::clone(&app),
                        smg_worker::jobs::WorkerJobAsker::Api,
                    );
                    data.worker_kind = kind;
                    data.connection_mode = wire;
                    let eligible = wait
                        && !disable_autoload
                        && kind == Some(WorkerKind::Local)
                        && wire.is_some_and(|wire| wire.uses_grpc_pipeline());
                    assert_eq!(
                        PrepareTokenizerStep::budget(&data),
                        if eligible {
                            Duration::from_secs(904)
                        } else {
                            Duration::ZERO
                        }
                    );
                }
            }
        }
    }
}
