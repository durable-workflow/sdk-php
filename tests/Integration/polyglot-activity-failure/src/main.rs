use durable_workflow::{
    json, ActivityError, ActivityOptions, ActivityRetryPolicy, Client, Error, Worker,
};
use std::{env, time::Duration};

#[tokio::main]
async fn main() -> durable_workflow::Result<()> {
    let runtime = env::var("DURABLE_WORKFLOW_RUNTIME_URL").expect("runtime URL");
    let queue = env::var("DURABLE_WORKFLOW_TASK_QUEUE").expect("isolated task queue");
    let token = env::var("DURABLE_WORKFLOW_WORKER_TOKEN").expect("worker token");
    let client = Client::builder(runtime).token(Some(token)).build()?;
    let mut worker = Worker::new(client, queue)
        .worker_id("typed-failure-rust")
        .poll_timeout(Duration::from_secs(1));
    worker.register_activity("typed-failure.rust-activity", |_, _| async move {
        Err(ActivityError::new("ledger.period_closed", "closed from Rust").into())
    });
    worker.register_workflow("typed-failure.rust-workflow", |ctx, _| async move {
        let options = ActivityOptions::new().retry_policy(
            ActivityRetryPolicy::new(3).backoff_intervals([Duration::ZERO]),
        );
        match ctx
            .activity_with_options("typed-failure.php-activity", options, json!([]))
            .await
        {
            Err(Error::ActivityFailed(failure)) => Ok(json!({
                "type": failure.exception_type,
                "non_retryable": failure.non_retryable,
                "attempt": failure.attempt_number,
            })),
            Err(error) => Err(error),
            Ok(_) => Err(Error::WorkerLoop("expected a PHP activity failure".to_owned())),
        }
    });
    let mut shutdown = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");
    worker
        .run_until(async {
            shutdown.recv().await;
        })
        .await
}
