use durable_workflow::{encode_payload, json, Client, Error, Result, Worker, DEFAULT_CODEC};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, env, sync::Arc, time::Duration};

type Map = BTreeMap<String, String>;
type Arguments = (Vec<String>, Map, Option<String>, Map, Nested);
type PhpArguments = (Map, Map, Option<String>, Map, Nested);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Nested {
    list: Vec<String>,
    map: Map,
    none: Option<String>,
}

#[derive(Deserialize)]
struct Fixture {
    arguments: Arguments,
    wire_base64: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    let fixture: Fixture =
        serde_json::from_str(include_str!("../../../fixtures/php-rust-empty-collections-v1.json"))
            .expect("valid shared fixture");
    let expected = Arc::new(fixture.arguments);
    assert_eq!(
        encode_payload(expected.as_ref(), DEFAULT_CODEC)?.blob,
        fixture.wire_base64,
        "Rust must encode the shared activity frame"
    );

    let runtime = env::var("DURABLE_WORKFLOW_RUNTIME_URL").expect("runtime URL");
    let queue = env::var("DURABLE_WORKFLOW_TASK_QUEUE").expect("isolated task queue");
    let token = env::var("DURABLE_WORKFLOW_WORKER_TOKEN").expect("worker token");
    let client = Client::builder(runtime).token(Some(token)).build()?;
    let mut worker = Worker::new(client, queue)
        .worker_id("empty-collections-rust")
        .poll_timeout(Duration::from_secs(1));

    let activity_expected = Arc::clone(&expected);
    worker.register_typed_activity_args(
        "empty-collections.rust-activity",
        move |_, (php_list, map, none, numeric, nested): PhpArguments| {
            let expected = Arc::clone(&activity_expected);
            async move {
                if !php_list.is_empty() {
                    return Err(Error::WorkerLoop(
                        "PHP's empty list did not bind as a map".into(),
                    ));
                }
                let result = (Vec::<String>::new(), map, none, numeric, nested);
                if &result != expected.as_ref() {
                    return Err(Error::WorkerLoop(
                        "unexpected PHP activity arguments".into(),
                    ));
                }
                Ok(result)
            }
        },
    );
    worker.register_workflow("empty-collections.rust-workflow", move |ctx, _| {
        let expected = Arc::clone(&expected);
        async move {
            // PHP returns its bound empty array directly. The second result
            // position binds that list back to the declared Rust map type.
            let result: Arguments = ctx
                .activity_typed("empty-collections.php-activity", expected.as_ref())
                .await?;
            if &result != expected.as_ref() {
                return Err(Error::WorkerLoop("unexpected PHP activity result".into()));
            }
            Ok(json!({"round_trip": "rust_to_php"}))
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
