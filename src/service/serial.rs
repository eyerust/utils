use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use tokio::{
    sync::{
        Semaphore,
        mpsc::{self, Receiver, Sender, UnboundedReceiver, UnboundedSender, error::SendError},
        oneshot,
    },
    task::{AbortHandle, JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

pub trait SerialCommand: std::fmt::Debug + Send + Sized + 'static {
    type Output: Send + 'static;
    type ServiceData: Send + 'static;
    type HandleData;
    type Init;

    fn init(init: Self::Init) -> impl Future<Output = (Self::ServiceData, Self::HandleData)>;
    fn execute(self, ctx: &mut impl SerialServiceContext<Self>) -> impl Future<Output = ()> + Send;
    fn shutdown(service_data: Self::ServiceData) -> impl Future<Output = ()> + Send;
}

pub trait SerialServiceContext<C: SerialCommand>: Send {
    fn service_data(&self) -> &C::ServiceData;
    fn service_data_mut(&mut self) -> &mut C::ServiceData;
    fn send_output(&self, output: C::Output);
}

impl<C> SerialServiceContext<C> for SerialBackgroundService<C>
where
    C: SerialCommand,
{
    fn service_data(&self) -> &C::ServiceData {
        &self.service_data
    }

    fn service_data_mut(&mut self) -> &mut <C as SerialCommand>::ServiceData {
        &mut self.service_data
    }

    fn send_output(&self, output: C::Output) {
        let _ = self.out_sender.send(output);
    }
}

pub struct SerialBackgroundService<C: SerialCommand> {
    cmd_receiver: UnboundedReceiver<C>,
    out_sender: UnboundedSender<C::Output>,
    service_data: C::ServiceData,
    shutdown_token: CancellationToken,
}

impl<C> SerialBackgroundService<C>
where
    C: SerialCommand,
{
    pub async fn create(
        init: C::Init,
        shutdown_token: CancellationToken,
    ) -> (
        SerialServiceHandle<C>,
        SerialServiceListener<C>,
        impl Future<Output = ()> + Send + 'static,
    ) {
        let (service_data, handle_data) = C::init(init).await;

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (out_tx, out_rx) = mpsc::unbounded_channel();

        let service = Self {
            cmd_receiver: cmd_rx,
            out_sender: out_tx,
            service_data,
            shutdown_token,
        };

        let future = service.run();

        (
            SerialServiceHandle {
                cmd_sender: cmd_tx,
                data: handle_data,
            },
            SerialServiceListener {
                out_receiver: out_rx,
            },
            future,
        )
    }

    async fn run(mut self) {
        tracing::info!("Starting background service loop...");
        loop {
            tokio::select! {
                Some(cmd) = self.cmd_receiver.recv() => {
                    tracing::debug!(cmd = ?cmd, "Received command in background service");
                    self.handle_command(cmd).await;
                },
                _ = self.shutdown_token.cancelled() => {
                    tracing::info!("Shutdown token triggered, exiting service loop...");
                    break;
                }
                else => break,
            }
        }

        tracing::info!("Service loop exited, performing final cleanup...");
        C::shutdown(self.service_data).await;
    }

    async fn handle_command(&mut self, cmd: C) {
        cmd.execute(self).await;
    }
}

pub struct SerialServiceListener<C>
where
    C: SerialCommand,
{
    out_receiver: UnboundedReceiver<C::Output>,
}

impl<C> SerialServiceListener<C>
where
    C: SerialCommand,
{
    pub async fn run(mut self, mut handler: impl FnMut(C::Output)) {
        while let Some(output) = self.out_receiver.recv().await {
            handler(output);
        }
    }
}

pub struct SerialServiceHandle<C: SerialCommand> {
    cmd_sender: UnboundedSender<C>,
    data: C::HandleData,
}

impl<C: SerialCommand> SerialServiceHandle<C> {
    pub fn send(&self, cmd: C) -> Result<(), SendError<C>> {
        self.cmd_sender.send(cmd)
    }

    pub fn data(&self) -> &C::HandleData {
        &self.data
    }
}
