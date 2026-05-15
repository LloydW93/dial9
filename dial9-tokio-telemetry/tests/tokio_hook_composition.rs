#![cfg(tokio_unstable)]

mod common;

use dial9_tokio_telemetry::telemetry::{TelemetryCore, TelemetryEvent, TokioRuntimeHooks};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const TRACED_TASKS: usize = 100;
const RAW_TASKS: usize = 100;

#[test]
fn tokio_runtime_hooks_compose_with_app_hooks() -> std::io::Result<()> {
    let (writer, events) = common::CapturingWriter::new();
    let guard = TelemetryCore::builder().writer(writer).build()?;

    let app_parks = Arc::new(AtomicUsize::new(0));
    let app_unparks = Arc::new(AtomicUsize::new(0));

    let mut hooks = TokioRuntimeHooks::default();

    let app_parks_hook = app_parks.clone();
    hooks.push_thread_park(move || {
        app_parks_hook.fetch_add(1, Ordering::Relaxed);
    });

    let app_unparks_hook = app_unparks.clone();
    hooks.push_thread_unpark(move || {
        app_unparks_hook.fetch_add(1, Ordering::Relaxed);
    });

    let prepared = guard
        .trace_runtime("hook-composition")
        .task_tracking(true)
        .prepare()
        .add_hooks(&mut hooks);

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(2).enable_all();
    hooks.install(&mut builder);
    let runtime = builder.build()?;

    let handle = prepared.attach(&runtime);
    guard.enable();

    runtime.block_on(async {
        let task_count = TRACED_TASKS + RAW_TASKS;
        let barrier = Arc::new(tokio::sync::Barrier::new(task_count + 1));
        let mut joins = Vec::with_capacity(task_count);

        for _ in 0..TRACED_TASKS {
            let barrier = barrier.clone();
            joins.push(handle.spawn(async move {
                barrier.wait().await;
                tokio::task::yield_now().await;
            }));
        }

        for _ in 0..RAW_TASKS {
            let barrier = barrier.clone();
            joins.push(tokio::spawn(async move {
                barrier.wait().await;
                tokio::task::yield_now().await;
            }));
        }

        barrier.wait().await;

        for join in joins {
            join.await.unwrap();
        }
    });

    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline
        && (app_parks.load(Ordering::Relaxed) == 0 || app_unparks.load(Ordering::Relaxed) == 0)
    {
        std::thread::sleep(Duration::from_millis(1));
    }

    let park_count = app_parks.load(Ordering::Relaxed);
    let unpark_count = app_unparks.load(Ordering::Relaxed);
    assert!(park_count > 0, "expected app on_thread_park hook to run");
    assert!(
        unpark_count > 0,
        "expected app on_thread_unpark hook to run"
    );

    drop(handle);
    drop(runtime);
    guard.graceful_shutdown(Duration::from_secs(5))?;

    let events = events.lock().unwrap();
    assert!(
        events
            .iter()
            .any(|event| matches!(event, TelemetryEvent::PollStart { .. })),
        "expected at least one PollStart event"
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, TelemetryEvent::PollEnd { .. })),
        "expected at least one PollEnd event"
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, TelemetryEvent::TaskSpawn { .. })),
        "expected at least one TaskSpawn event"
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            TelemetryEvent::TaskSpawn {
                instrumented: Some(true),
                ..
            }
        )),
        "expected at least one instrumented TaskSpawn event"
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            TelemetryEvent::TaskSpawn {
                instrumented: Some(false),
                ..
            }
        )),
        "expected at least one raw tokio::spawn TaskSpawn event"
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, TelemetryEvent::TaskTerminate { .. })),
        "expected at least one TaskTerminate event"
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, TelemetryEvent::WakeEvent { .. })),
        "expected at least one WakeEvent"
    );

    Ok(())
}
