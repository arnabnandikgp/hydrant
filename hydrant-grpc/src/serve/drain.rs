use {
    super::shard::ShardConnections,
    crate::protocol::Protocol,
    hydrant::shutdown::ShutdownSignal,
    std::{
        convert::Infallible,
        future::Future,
        pin::Pin,
        task::{Context, Poll},
        time::Duration,
    },
    tokio::{
        sync::oneshot,
        time::{Instant, Sleep, sleep_until},
    },
};

enum Phase {
    Serving,
    Draining(Pin<Box<Sleep>>),
}

pub struct Drain<P: Protocol> {
    serving: Pin<Box<ShardConnections<P>>>,
    requested: oneshot::Receiver<()>,
    ended: oneshot::Receiver<()>,
    signal: ShutdownSignal,
    drain: Duration,
    phase: Phase,
}

impl<P: Protocol> Drain<P> {
    pub fn new(
        serving: ShardConnections<P>,
        ended: oneshot::Receiver<()>,
        signal: ShutdownSignal,
        drain: Duration,
    ) -> Self {
        Self {
            serving: Box::pin(serving),
            requested: signal.notified(),
            ended,
            signal,
            drain,
            phase: Phase::Serving,
        }
    }

    fn started(&mut self, cx: &mut Context<'_>) -> bool {
        let requested = Pin::new(&mut self.requested).poll(cx).is_ready();
        let ended = Pin::new(&mut self.ended).poll(cx).is_ready();
        requested || ended
    }

    fn deadline(&self) -> Instant {
        let origin = self
            .signal
            .requested_at()
            .map_or_else(Instant::now, Instant::from_std);
        origin + self.drain
    }

    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            match &mut self.phase {
                Phase::Serving => {
                    if !self.started(cx) {
                        return Poll::Pending;
                    }
                    self.begin_draining();
                }
                Phase::Draining(deadline) => return deadline.as_mut().poll(cx),
            }
        }
    }

    fn begin_draining(&mut self) {
        self.phase = Phase::Draining(Box::pin(sleep_until(self.deadline())));
    }
}

impl<P: Protocol> Future for Drain<P> {
    type Output = Result<(), Infallible>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if let Poll::Ready(outcome) = this.serving.as_mut().poll(cx) {
            return Poll::Ready(outcome);
        }
        std::task::ready!(this.advance(cx));
        this.serving.abort();
        this.serving.as_mut().poll(cx)
    }
}
