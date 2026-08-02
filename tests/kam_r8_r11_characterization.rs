use std::{sync::Arc, time::Duration};

use kameo::{
    error::{Infallible, SendError},
    prelude::*,
    supervision::RestartPolicy,
};
use tokio::sync::{Mutex, mpsc, oneshot};

const EVENT_TIMEOUT: Duration = Duration::from_secs(2);
const NO_EVENT_TIMEOUT: Duration = Duration::from_millis(250);

type SharedGate = Arc<Mutex<Option<oneshot::Receiver<()>>>>;

async fn recv_or_fail<T>(receiver: &mut mpsc::UnboundedReceiver<T>, waiting_for: &str) -> T {
    tokio::time::timeout(EVENT_TIMEOUT, receiver.recv())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {waiting_for}"))
        .unwrap_or_else(|| panic!("channel closed while waiting for {waiting_for}"))
}

struct ReleaseOnDrop {
    sender: Option<oneshot::Sender<()>>,
}

impl ReleaseOnDrop {
    fn new(sender: oneshot::Sender<()>) -> Self {
        Self {
            sender: Some(sender),
        }
    }

    fn release(&mut self) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(());
        }
    }
}

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.release();
    }
}

struct KillOnDrop<A: Actor> {
    actor: ActorRef<A>,
}

impl<A: Actor> Drop for KillOnDrop<A> {
    fn drop(&mut self) {
        self.actor.kill();
    }
}

struct Supervisor;

impl Actor for Supervisor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        Ok(this)
    }
}

#[derive(Debug, Eq, PartialEq)]
struct Payload(u8);

#[derive(Clone)]
struct DrainingTransient {
    started_tx: mpsc::UnboundedSender<()>,
    handled_tx: mpsc::UnboundedSender<u8>,
    block_entered_tx: mpsc::UnboundedSender<()>,
    block_gate: SharedGate,
}

impl Actor for DrainingTransient {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        this.started_tx
            .send(())
            .expect("test startup receiver should remain open");
        Ok(this)
    }
}

struct BlockMailbox;

impl Message<BlockMailbox> for DrainingTransient {
    type Reply = ();

    async fn handle(&mut self, _: BlockMailbox, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.block_entered_tx
            .send(())
            .expect("test block-entered receiver should remain open");
        let gate = self
            .block_gate
            .lock()
            .await
            .take()
            .expect("block gate should be consumed exactly once");
        gate.await
            .expect("test should release the mailbox block gate");
    }
}

impl Message<Payload> for DrainingTransient {
    type Reply = ();

    async fn handle(
        &mut self,
        payload: Payload,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.handled_tx
            .send(payload.0)
            .expect("test handled receiver should remain open");
    }
}

#[tokio::test]
async fn graceful_stop_is_terminal_under_transient_policy() {
    let supervisor = Supervisor::spawn(Supervisor);
    let supervisor_cleanup = KillOnDrop {
        actor: supervisor.clone(),
    };
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let (handled_tx, mut handled_rx) = mpsc::unbounded_channel();
    let (block_entered_tx, mut block_entered_rx) = mpsc::unbounded_channel();
    let (release_tx, release_rx) = oneshot::channel();
    let mut release = ReleaseOnDrop::new(release_tx);
    let child = DrainingTransient::supervise(
        &supervisor,
        DrainingTransient {
            started_tx,
            handled_tx,
            block_entered_tx,
            block_gate: Arc::new(Mutex::new(Some(release_rx))),
        },
    )
    .restart_policy(RestartPolicy::Transient)
    .spawn()
    .await;

    recv_or_fail(&mut started_rx, "initial transient child startup").await;
    child
        .tell(BlockMailbox)
        .await
        .expect("child should admit the blocking message");
    recv_or_fail(&mut block_entered_rx, "mailbox block admission").await;

    child
        .tell(Payload(7))
        .await
        .expect("child should admit the first queued tell");
    child
        .tell(Payload(8))
        .await
        .expect("child should admit the second queued tell");
    child
        .stop_gracefully()
        .await
        .expect("child should admit graceful stop behind queued tells");

    let rejected = child
        .tell(Payload(9))
        .await
        .expect_err("graceful stop must close subsequent tell admission");
    assert!(matches!(rejected, SendError::ActorNotRunning(Payload(9))));

    release.release();
    assert_eq!(recv_or_fail(&mut handled_rx, "first drained tell").await, 7);
    assert_eq!(
        recv_or_fail(&mut handled_rx, "second drained tell").await,
        8
    );

    let reason = tokio::time::timeout(EVENT_TIMEOUT, child.wait_for_shutdown_result())
        .await
        .expect("transient child did not complete graceful stop")
        .expect("transient child on_stop should succeed");
    assert!(matches!(reason, ActorStopReason::Normal));
    assert!(
        !child.is_alive(),
        "terminal transient child must not stay alive"
    );

    match tokio::time::timeout(NO_EVENT_TIMEOUT, started_rx.recv()).await {
        Err(_) | Ok(None) => {}
        Ok(Some(())) => {
            panic!("a normal graceful stop under Transient policy created another incarnation")
        }
    }

    supervisor.kill();
    tokio::time::timeout(EVENT_TIMEOUT, supervisor.wait_for_shutdown())
        .await
        .expect("supervisor did not shut down after transient child termination");
    drop(supervisor_cleanup);
}

#[derive(Clone)]
struct RestartingParent {
    started_tx: mpsc::UnboundedSender<()>,
    crash_entered_tx: mpsc::UnboundedSender<()>,
    handled_tx: mpsc::UnboundedSender<u8>,
}

impl Actor for RestartingParent {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        this.started_tx
            .send(())
            .expect("test restarting-parent startup receiver should remain open");
        Ok(this)
    }
}

struct Crash;

impl Message<Crash> for RestartingParent {
    type Reply = ();

    async fn handle(&mut self, _: Crash, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.crash_entered_tx
            .send(())
            .expect("test crash-admitted receiver should remain open");
        panic!("intentional panic to characterize supervised restart mailboxes");
    }
}

impl Message<Payload> for RestartingParent {
    type Reply = ();

    async fn handle(
        &mut self,
        payload: Payload,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.handled_tx
            .send(payload.0)
            .expect("test restart-parent handled receiver should remain open");
    }
}

#[derive(Clone)]
struct HeldChild {
    entered_tx: mpsc::UnboundedSender<()>,
    release_gate: SharedGate,
}

impl Actor for HeldChild {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        Ok(this)
    }
}

struct Hold;

impl Message<Hold> for HeldChild {
    type Reply = ();

    async fn handle(&mut self, _: Hold, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.entered_tx
            .send(())
            .expect("test held-child receiver should remain open");
        let gate = self
            .release_gate
            .lock()
            .await
            .take()
            .expect("held-child gate should be consumed exactly once");
        gate.await.expect("test should release the held child");
    }
}

#[tokio::test]
async fn queued_ask_returns_original_message_on_restart() {
    let root = Supervisor::spawn(Supervisor);
    let root_cleanup = KillOnDrop {
        actor: root.clone(),
    };
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let (crash_entered_tx, mut crash_entered_rx) = mpsc::unbounded_channel();
    let (handled_tx, _handled_rx) = mpsc::unbounded_channel();
    let parent = RestartingParent::supervise(
        &root,
        RestartingParent {
            started_tx,
            crash_entered_tx,
            handled_tx,
        },
    )
    .restart_policy(RestartPolicy::Permanent)
    .spawn()
    .await;
    recv_or_fail(&mut started_rx, "initial restarting parent startup").await;

    let (held_entered_tx, mut held_entered_rx) = mpsc::unbounded_channel();
    let (release_tx, release_rx) = oneshot::channel();
    let mut release = ReleaseOnDrop::new(release_tx);
    let held_child = HeldChild::supervise(
        &parent,
        HeldChild {
            entered_tx: held_entered_tx,
            release_gate: Arc::new(Mutex::new(Some(release_rx))),
        },
    )
    .spawn()
    .await;
    held_child
        .tell(Hold)
        .await
        .expect("held child should admit the blocking work");
    recv_or_fail(&mut held_entered_rx, "held child work admission").await;

    parent
        .tell(Crash)
        .await
        .expect("restarting parent should admit crash message");
    recv_or_fail(&mut crash_entered_rx, "restarting parent crash handler").await;

    let pending = parent
        .ask(Payload(41))
        .enqueue()
        .await
        .expect("restart drain should still admit the queued ask");
    let result = tokio::time::timeout(EVENT_TIMEOUT, pending)
        .await
        .expect("queued ask was not resolved during restart drain");
    assert!(
        matches!(result, Err(SendError::ActorRestarting(Payload(41)))),
        "queued ask must return ActorRestarting with its original message; got {result:?}"
    );

    release.release();
    recv_or_fail(&mut started_rx, "restarted parent startup").await;

    root.kill();
    tokio::time::timeout(EVENT_TIMEOUT, root.wait_for_shutdown())
        .await
        .expect("root supervisor did not shut down after queued-ask characterization");
    drop(root_cleanup);
}

#[tokio::test]
async fn queued_tells_preserve_fifo_across_restart() {
    let root = Supervisor::spawn(Supervisor);
    let root_cleanup = KillOnDrop {
        actor: root.clone(),
    };
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let (crash_entered_tx, mut crash_entered_rx) = mpsc::unbounded_channel();
    let (handled_tx, mut handled_rx) = mpsc::unbounded_channel();
    let parent = RestartingParent::supervise(
        &root,
        RestartingParent {
            started_tx,
            crash_entered_tx,
            handled_tx,
        },
    )
    .restart_policy(RestartPolicy::Permanent)
    .spawn()
    .await;
    recv_or_fail(&mut started_rx, "initial restarting parent startup").await;

    let (held_entered_tx, mut held_entered_rx) = mpsc::unbounded_channel();
    let (release_tx, release_rx) = oneshot::channel();
    let mut release = ReleaseOnDrop::new(release_tx);
    let held_child = HeldChild::supervise(
        &parent,
        HeldChild {
            entered_tx: held_entered_tx,
            release_gate: Arc::new(Mutex::new(Some(release_rx))),
        },
    )
    .spawn()
    .await;
    held_child
        .tell(Hold)
        .await
        .expect("held child should admit the blocking work");
    recv_or_fail(&mut held_entered_rx, "held child work admission").await;

    parent
        .tell(Crash)
        .await
        .expect("restarting parent should admit crash message");
    recv_or_fail(&mut crash_entered_rx, "restarting parent crash handler").await;
    parent
        .tell(Payload(1))
        .await
        .expect("restart drain should admit first queued tell");
    parent
        .tell(Payload(2))
        .await
        .expect("restart drain should admit second queued tell");
    parent
        .tell(Payload(3))
        .await
        .expect("restart drain should admit third queued tell");

    release.release();
    recv_or_fail(&mut started_rx, "restarted parent startup").await;
    assert_eq!(
        recv_or_fail(&mut handled_rx, "first restarted tell").await,
        1
    );
    assert_eq!(
        recv_or_fail(&mut handled_rx, "second restarted tell").await,
        2
    );
    assert_eq!(
        recv_or_fail(&mut handled_rx, "third restarted tell").await,
        3
    );

    root.kill();
    tokio::time::timeout(EVENT_TIMEOUT, root.wait_for_shutdown())
        .await
        .expect("root supervisor did not shut down after FIFO characterization");
    drop(root_cleanup);
}

struct ShutdownParent;

impl Actor for ShutdownParent {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        Ok(this)
    }
}

#[derive(Clone)]
struct OnStopChild {
    stopping_tx: mpsc::UnboundedSender<()>,
    stopped_tx: mpsc::UnboundedSender<()>,
    release_gate: SharedGate,
}

impl Actor for OnStopChild {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(this: Self::Args, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        Ok(this)
    }

    async fn on_stop(
        &mut self,
        _: WeakActorRef<Self>,
        _: ActorStopReason,
    ) -> Result<(), Self::Error> {
        self.stopping_tx
            .send(())
            .expect("test child-on-stop receiver should remain open");
        let gate = self
            .release_gate
            .lock()
            .await
            .take()
            .expect("child on_stop gate should be consumed exactly once");
        gate.await.expect("test should release child on_stop");
        self.stopped_tx
            .send(())
            .expect("test child-on-stop completion receiver should remain open");
        Ok(())
    }
}

#[tokio::test]
async fn parent_shutdown_waits_for_child_on_stop() {
    let parent = ShutdownParent::spawn(ShutdownParent);
    let parent_cleanup = KillOnDrop {
        actor: parent.clone(),
    };
    let (stopping_tx, mut stopping_rx) = mpsc::unbounded_channel();
    let (stopped_tx, mut stopped_rx) = mpsc::unbounded_channel();
    let (release_tx, release_rx) = oneshot::channel();
    let mut release = ReleaseOnDrop::new(release_tx);
    let _child = OnStopChild::supervise(
        &parent,
        OnStopChild {
            stopping_tx,
            stopped_tx,
            release_gate: Arc::new(Mutex::new(Some(release_rx))),
        },
    )
    .restart_policy(RestartPolicy::Permanent)
    .spawn()
    .await;

    parent
        .stop_gracefully()
        .await
        .expect("parent should admit graceful stop");
    recv_or_fail(&mut stopping_rx, "child on_stop entry").await;

    let parent_before_child_stop =
        tokio::time::timeout(NO_EVENT_TIMEOUT, parent.wait_for_shutdown()).await;
    assert!(
        parent_before_child_stop.is_err(),
        "parent shutdown completed before its child's on_stop gate was released"
    );

    release.release();
    recv_or_fail(&mut stopped_rx, "child on_stop completion").await;
    tokio::time::timeout(EVENT_TIMEOUT, parent.wait_for_shutdown())
        .await
        .expect("parent did not complete after child on_stop completed");
    drop(parent_cleanup);
}
