use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use kameo::error::Infallible;
use kameo::prelude::*;
use kameo::supervision::RestartPolicy;
use tokio::sync::mpsc;

const EVENT_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LifecycleEvent {
    Started(usize),
    Stopped(usize),
}

struct Supervisor;

impl Actor for Supervisor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        Ok(this)
    }
}

#[derive(Clone)]
struct LogicalWorkerArgs {
    events_tx: mpsc::UnboundedSender<LifecycleEvent>,
    next_incarnation: Arc<AtomicUsize>,
}

struct LogicalWorker {
    events_tx: mpsc::UnboundedSender<LifecycleEvent>,
    incarnation: usize,
}

impl Actor for LogicalWorker {
    type Args = LogicalWorkerArgs;
    type Error = Infallible;

    async fn on_start(args: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        let incarnation = args.next_incarnation.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = args.events_tx.send(LifecycleEvent::Started(incarnation));

        Ok(Self {
            events_tx: args.events_tx,
            incarnation,
        })
    }

    async fn on_stop(
        &mut self,
        _: WeakActorRef<Self>,
        _: ActorStopReason,
    ) -> Result<(), Self::Error> {
        let _ = self
            .events_tx
            .send(LifecycleEvent::Stopped(self.incarnation));
        Ok(())
    }
}

struct Crash;

impl Message<Crash> for LogicalWorker {
    type Reply = ();

    async fn handle(&mut self, _: Crash, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        panic!("intentional panic to exercise a supervised restart")
    }
}

struct CurrentIncarnation;

impl Message<CurrentIncarnation> for LogicalWorker {
    type Reply = usize;

    async fn handle(
        &mut self,
        _: CurrentIncarnation,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.incarnation
    }
}

struct ObserveIncarnation(mpsc::UnboundedSender<usize>);

impl Message<ObserveIncarnation> for LogicalWorker {
    type Reply = ();

    async fn handle(
        &mut self,
        ObserveIncarnation(observed_tx): ObserveIncarnation,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let _ = observed_tx.send(self.incarnation);
    }
}

fn worker_args(events_tx: mpsc::UnboundedSender<LifecycleEvent>) -> LogicalWorkerArgs {
    LogicalWorkerArgs {
        events_tx,
        next_incarnation: Arc::new(AtomicUsize::new(0)),
    }
}

async fn recv_event(
    events_rx: &mut mpsc::UnboundedReceiver<LifecycleEvent>,
) -> Result<LifecycleEvent, &'static str> {
    match tokio::time::timeout(EVENT_TIMEOUT, events_rx.recv()).await {
        Ok(Some(event)) => Ok(event),
        Ok(None) => Err("lifecycle event channel closed"),
        Err(_) => Err("timed out waiting for lifecycle event"),
    }
}

async fn shutdown_supervisor(supervisor: &ActorRef<Supervisor>) -> Result<(), &'static str> {
    supervisor.kill();
    tokio::time::timeout(EVENT_TIMEOUT, supervisor.wait_for_shutdown())
        .await
        .map_err(|_| "timed out waiting for supervisor shutdown")
}

#[tokio::test]
async fn old_actor_ref_ask_targets_current_incarnation() {
    let supervisor = Supervisor::spawn(Supervisor);
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let old_actor_ref = LogicalWorker::supervise(&supervisor, worker_args(events_tx))
        .restart_policy(RestartPolicy::Permanent)
        .spawn()
        .await;

    let initial_start = recv_event(&mut events_rx).await;
    let stop_result = old_actor_ref.stop_gracefully().await;
    let initial_stop = recv_event(&mut events_rx).await;
    let restarted = recv_event(&mut events_rx).await;
    let answer = tokio::time::timeout(EVENT_TIMEOUT, old_actor_ref.ask(CurrentIncarnation)).await;
    let cleanup = shutdown_supervisor(&supervisor).await;

    assert_eq!(initial_start, Ok(LifecycleEvent::Started(1)));
    assert!(
        stop_result.is_ok(),
        "initial graceful stop should be accepted"
    );
    assert_eq!(initial_stop, Ok(LifecycleEvent::Stopped(1)));
    assert_eq!(restarted, Ok(LifecycleEvent::Started(2)));
    assert!(
        matches!(answer, Ok(Ok(2))),
        "a pre-restart ActorRef must ask the current incarnation"
    );
    assert!(cleanup.is_ok(), "supervisor cleanup must finish");
}

#[tokio::test]
async fn old_actor_ref_kill_targets_current_incarnation() {
    let supervisor = Supervisor::spawn(Supervisor);
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let old_actor_ref = LogicalWorker::supervise(&supervisor, worker_args(events_tx))
        .restart_policy(RestartPolicy::Permanent)
        .spawn()
        .await;

    let initial_start = recv_event(&mut events_rx).await;
    let crash_result = old_actor_ref.tell(Crash).await;
    let initial_stop = recv_event(&mut events_rx).await;
    let restarted = recv_event(&mut events_rx).await;

    old_actor_ref.kill();
    let killed_current = recv_event(&mut events_rx).await;
    let cleanup = shutdown_supervisor(&supervisor).await;

    assert_eq!(initial_start, Ok(LifecycleEvent::Started(1)));
    assert!(
        crash_result.is_ok(),
        "crash request should reach the initial incarnation"
    );
    assert_eq!(initial_stop, Ok(LifecycleEvent::Stopped(1)));
    assert_eq!(restarted, Ok(LifecycleEvent::Started(2)));
    assert_eq!(
        killed_current,
        Ok(LifecycleEvent::Stopped(2)),
        "a pre-restart ActorRef kill must stop the current incarnation"
    );
    assert!(cleanup.is_ok(), "supervisor cleanup must finish");
}

#[tokio::test]
async fn old_weak_ref_upgrades_to_logical_actor() {
    let supervisor = Supervisor::spawn(Supervisor);
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let actor_ref = LogicalWorker::supervise(&supervisor, worker_args(events_tx))
        .restart_policy(RestartPolicy::Permanent)
        .spawn()
        .await;
    let old_weak_ref = actor_ref.downgrade();

    let initial_start = recv_event(&mut events_rx).await;
    drop(actor_ref);
    old_weak_ref.kill();
    let initial_stop = recv_event(&mut events_rx).await;
    let restarted = recv_event(&mut events_rx).await;
    let answer = match old_weak_ref.upgrade() {
        Some(current_actor_ref) => {
            tokio::time::timeout(EVENT_TIMEOUT, current_actor_ref.ask(CurrentIncarnation))
                .await
                .ok()
                .and_then(Result::ok)
        }
        None => None,
    };
    let cleanup = shutdown_supervisor(&supervisor).await;

    assert_eq!(initial_start, Ok(LifecycleEvent::Started(1)));
    assert_eq!(initial_stop, Ok(LifecycleEvent::Stopped(1)));
    assert_eq!(restarted, Ok(LifecycleEvent::Started(2)));
    assert_eq!(
        answer,
        Some(2),
        "a pre-restart WeakActorRef must upgrade to the current logical actor"
    );
    assert!(cleanup.is_ok(), "supervisor cleanup must finish");
}

#[tokio::test]
async fn old_recipient_targets_current_incarnation() {
    let supervisor = Supervisor::spawn(Supervisor);
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let old_actor_ref = LogicalWorker::supervise(&supervisor, worker_args(events_tx))
        .restart_policy(RestartPolicy::Permanent)
        .spawn()
        .await;
    let old_recipient = old_actor_ref.clone().recipient::<ObserveIncarnation>();

    let initial_start = recv_event(&mut events_rx).await;
    let stop_result = old_actor_ref.stop_gracefully().await;
    let initial_stop = recv_event(&mut events_rx).await;
    let restarted = recv_event(&mut events_rx).await;
    let (observed_tx, mut observed_rx) = mpsc::unbounded_channel();
    let send_result = old_recipient.tell(ObserveIncarnation(observed_tx)).await;
    let observed = if send_result.is_ok() {
        tokio::time::timeout(EVENT_TIMEOUT, observed_rx.recv())
            .await
            .ok()
            .flatten()
    } else {
        None
    };
    let cleanup = shutdown_supervisor(&supervisor).await;

    assert_eq!(initial_start, Ok(LifecycleEvent::Started(1)));
    assert!(
        stop_result.is_ok(),
        "initial graceful stop should be accepted"
    );
    assert_eq!(initial_stop, Ok(LifecycleEvent::Stopped(1)));
    assert_eq!(restarted, Ok(LifecycleEvent::Started(2)));
    assert!(
        send_result.is_ok(),
        "a pre-restart Recipient must reach the current incarnation"
    );
    assert_eq!(
        observed,
        Some(2),
        "pre-restart Recipient delivery must be handled by the current incarnation"
    );
    assert!(cleanup.is_ok(), "supervisor cleanup must finish");
}
