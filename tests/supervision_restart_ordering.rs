use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use kameo::error::Infallible;
use kameo::prelude::*;
use kameo::supervision::RestartPolicy;
use tokio::sync::{Notify, mpsc};

const EVENT_TIMEOUT: Duration = Duration::from_secs(2);
const RESTART_PROBE_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LifecycleEvent {
    Started,
    Stopping,
    Stopped,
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
struct RestartOrderWorker {
    events_tx: mpsc::UnboundedSender<LifecycleEvent>,
    release_first_stop: Arc<Notify>,
    first_stop: Arc<AtomicBool>,
}

impl Actor for RestartOrderWorker {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        this.events_tx
            .send(LifecycleEvent::Started)
            .expect("test lifecycle event receiver should remain open");
        Ok(this)
    }

    async fn on_stop(
        &mut self,
        _: WeakActorRef<Self>,
        _: ActorStopReason,
    ) -> Result<(), Self::Error> {
        if self.first_stop.swap(false, Ordering::AcqRel) {
            self.events_tx
                .send(LifecycleEvent::Stopping)
                .expect("test lifecycle event receiver should remain open");
            self.release_first_stop.notified().await;
        }
        self.events_tx
            .send(LifecycleEvent::Stopped)
            .expect("test lifecycle event receiver should remain open");
        Ok(())
    }
}

struct Crash;

impl Message<Crash> for RestartOrderWorker {
    type Reply = ();

    async fn handle(
        &mut self,
        _: Crash,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        panic!("intentional panic to exercise supervised restart ordering");
    }
}

async fn recv_event(events_rx: &mut mpsc::UnboundedReceiver<LifecycleEvent>) -> LifecycleEvent {
    tokio::time::timeout(EVENT_TIMEOUT, events_rx.recv())
        .await
        .expect("timed out waiting for lifecycle event")
        .expect("lifecycle event channel closed")
}

#[tokio::test]
async fn supervised_restart_waits_for_previous_on_stop() {
    let supervisor = Supervisor::spawn(Supervisor);
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let release_first_stop = Arc::new(Notify::new());
    let worker = RestartOrderWorker::supervise(
        &supervisor,
        RestartOrderWorker {
            events_tx,
            release_first_stop: Arc::clone(&release_first_stop),
            first_stop: Arc::new(AtomicBool::new(true)),
        },
    )
    .restart_policy(RestartPolicy::Permanent)
    .spawn()
    .await;

    assert_eq!(recv_event(&mut events_rx).await, LifecycleEvent::Started);

    worker
        .tell(Crash)
        .await
        .expect("send crash request to supervised worker");
    assert_eq!(recv_event(&mut events_rx).await, LifecycleEvent::Stopping);

    let event_while_previous_stop_is_blocked =
        tokio::time::timeout(RESTART_PROBE_TIMEOUT, events_rx.recv()).await;

    // Always release the gate before asserting so both RED and GREEN paths leave no actor blocked.
    release_first_stop.notify_one();

    let premature_restart = match event_while_previous_stop_is_blocked {
        Err(_) => {
            assert_eq!(recv_event(&mut events_rx).await, LifecycleEvent::Stopped);
            assert_eq!(recv_event(&mut events_rx).await, LifecycleEvent::Started);
            false
        }
        Ok(Some(LifecycleEvent::Started)) => {
            assert_eq!(recv_event(&mut events_rx).await, LifecycleEvent::Stopped);
            true
        }
        Ok(Some(event)) => panic!(
            "expected no event before the first on_stop completed, observed {event:?} instead"
        ),
        Ok(None) => panic!("lifecycle event channel closed while the first on_stop was blocked"),
    };

    supervisor.kill();
    tokio::time::timeout(EVENT_TIMEOUT, supervisor.wait_for_shutdown())
        .await
        .expect("supervisor did not shut down after restart ordering test");

    assert!(
        !premature_restart,
        "next on_start occurred before the prior on_stop completed"
    );
}
