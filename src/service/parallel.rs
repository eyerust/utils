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

#[derive(Clone)]
pub struct CpuSemaphore(Arc<Semaphore>);

impl CpuSemaphore {
    pub fn new(concurrency_limit: usize) -> Self {
        // TODO: Should be changeable at runtime.
        Self(Arc::new(Semaphore::new(concurrency_limit)))
    }

    pub fn get(&self) -> CpuSemaphore {
        Self(Arc::clone(&self.0))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TaskError<J>
where
    J: Job,
{
    #[error("Failed to acquire semaphore: {0}")]
    AcquireSemaphore(#[from] tokio::sync::AcquireError),
    #[error("Task was cancelled")]
    Cancelled,
    #[error("Failed to process job: {0}")]
    Processing(#[source] J::Error),
}

pub trait Job: std::fmt::Debug + Send + 'static {
    type Id: std::fmt::Debug + Clone + Eq + std::hash::Hash + Send + 'static;
    type Input: Send + 'static;
    type Resources: Send + 'static;
    type Artifacts: Send + 'static;
    type Output: std::fmt::Debug + Send + 'static;
    type Error: std::fmt::Debug + std::error::Error + Send + 'static;
    type Context: Clone + Send + 'static;

    fn id(&self) -> &Self::Id;
    fn input(self) -> Self::Input;

    fn prepare(
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Resources, Self::Error>> + Send;

    fn execute(resources: Self::Resources) -> Result<Self::Artifacts, Self::Error>;

    fn finalize(
        id: &Self::Id,
        artifacts: Self::Artifacts,
        ctx: Self::Context,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send;

    fn cleanup_on_failure(id: &Self::Id) -> impl Future<Output = ()> + Send;
}

pub trait ParallelServiceContext<C: ParallelCommand<J>, J: Job>: Send {
    fn push_job(&mut self, job: J);
    fn push_job_lifo(&mut self, job: J);
    fn cancel_job(&mut self, id: &J::Id);

    fn service_data(&self) -> &C::ServiceData;
    fn service_data_mut(&mut self) -> &mut C::ServiceData;

    fn send_output(&self, output: C::Output);
}

pub trait ParallelCommand<J>: std::fmt::Debug + Send + Sized + 'static
where
    J: Job,
{
    type Output: Send + 'static;
    type ServiceData: Default + Send + 'static;
    const CPU_HEAVY: bool;

    fn init(shutdown_token: CancellationToken) -> impl Future<Output = J::Context>;
    fn execute(
        self,
        ctx: &mut impl ParallelServiceContext<Self, J>,
    ) -> impl Future<Output = ()> + Send;
    fn output_from_job_ok(job_id: J::Id, output: J::Output) -> Self::Output;
    fn output_from_job_err(job_id: J::Id, error: TaskError<J>) -> Self::Output;
    fn on_job_completion(
        job_id: J::Id,
        ctx: &mut impl ParallelServiceContext<Self, J>,
    ) -> impl Future<Output = ()> + Send;
}

#[derive(Debug)]
pub struct TaskResult<J: Job>(pub J::Id, pub Result<J::Output, TaskError<J>>);

impl<C, J> ParallelServiceContext<C, J> for ParallelBackgroundService<C, J>
where
    J: Job,
    C: ParallelCommand<J>,
{
    fn push_job(&mut self, job: J) {
        self.push_job(job);
    }

    fn push_job_lifo(&mut self, job: J) {
        self.push_job_lifo(job);
    }

    fn cancel_job(&mut self, id: &J::Id) {
        self.cancel_job(id);
    }

    fn service_data(&self) -> &C::ServiceData {
        &self.service_data
    }

    fn service_data_mut(&mut self) -> &mut C::ServiceData {
        &mut self.service_data
    }

    fn send_output(&self, output: C::Output) {
        let _ = self.out_sender.send(output);
    }
}

pub struct ParallelBackgroundService<C: ParallelCommand<J>, J: Job> {
    cmd_receiver: Receiver<C>,
    out_sender: UnboundedSender<C::Output>,
    task_set: JoinSet<TaskResult<J>>,
    active_jobs: HashMap<J::Id, (AbortHandle, Arc<AtomicBool>)>,
    job_queue: VecDeque<(J::Id, J::Input)>,
    queued_ids: HashSet<J::Id>,
    resource_semaphore: Option<Arc<Semaphore>>,
    service_data: C::ServiceData,
    job_context: J::Context,
    max_concurrent_tasks: usize,
    shutdown_token: CancellationToken,
}

impl<C, J> ParallelBackgroundService<C, J>
where
    C: ParallelCommand<J>,
    J: Job,
{
    pub async fn create(
        resource_semaphore: Option<Arc<Semaphore>>,
        shutdown_token: CancellationToken,
        max_concurrent_tasks: usize,
    ) -> (
        ParallelServiceHandle<C>,
        ParallelServiceListener<C, J>,
        impl Future<Output = ()> + Send + 'static,
    ) {
        let job_context = C::init(shutdown_token.clone()).await;

        let (cmd_tx, cmd_rx) = mpsc::channel(super::CHANNEL_BUFFER_SIZE);
        let (out_tx, out_rx) = mpsc::unbounded_channel();

        let service = Self {
            cmd_receiver: cmd_rx,
            out_sender: out_tx,
            task_set: JoinSet::new(),
            active_jobs: HashMap::new(),
            job_queue: VecDeque::new(),
            queued_ids: HashSet::new(),
            resource_semaphore,
            service_data: C::ServiceData::default(),
            job_context,
            max_concurrent_tasks,
            shutdown_token,
        };

        let future = service.run();

        (
            ParallelServiceHandle { cmd_sender: cmd_tx },
            ParallelServiceListener {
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
                Some(result) = self.task_set.join_next() => {
                    tracing::debug!(result = ?result, "Task completed in background service");
                    self.handle_task_completion(result).await;
                },
                _ = self.shutdown_token.cancelled() => {
                    tracing::info!("Shutdown token triggered, exiting service loop...");
                    break;
                }
                else => break,
            }
        }

        tracing::info!("Service loop exited, performing final cleanup...");
        self.task_set.shutdown().await;
    }

    async fn handle_task_completion(&mut self, result: Result<TaskResult<J>, JoinError>) {
        let result = match result {
            Ok(res) => res,
            Err(e) => {
                if !e.is_cancelled() {
                    panic!("Unexpected task failure in background service");
                } else {
                    return;
                }
            }
        };

        let TaskResult(id, output) = result;

        if self.active_jobs.remove(&id).is_none() {
            return;
        }

        let job_id = id.clone();

        match output {
            Ok(output) => {
                let output = C::output_from_job_ok(id, output);
                let _ = self.out_sender.send(output);
            }
            Err(TaskError::Cancelled) => {
                J::cleanup_on_failure(&id).await;
            }
            Err(e) => {
                J::cleanup_on_failure(&id).await;
                let output = C::output_from_job_err(id, e);
                let _ = self.out_sender.send(output);
            }
        }

        C::on_job_completion(job_id, self).await;

        self.pump_job_queue();
    }

    async fn handle_command(&mut self, cmd: C) {
        cmd.execute(self).await;
    }

    fn push_job_lifo(&mut self, job: J) {
        self.push_job_internal(job, true);
    }

    fn push_job(&mut self, job: J) {
        self.push_job_internal(job, false);
    }

    fn push_job_internal(&mut self, job: J, lifo: bool) {
        if self.is_in_flight(job.id()) {
            return;
        }

        let job_id = job.id().clone();
        self.queued_ids.insert(job_id.clone());

        if lifo {
            self.job_queue.push_front((job_id, job.input()));
        } else {
            self.job_queue.push_back((job_id, job.input()));
        }

        self.pump_job_queue();
    }

    fn cancel_job(&mut self, id: &J::Id) {
        match self.active_jobs.remove(id) {
            Some((abort_handle, cancel_token)) => {
                cancel_token.store(true, Ordering::Relaxed);
                abort_handle.abort();
            }
            _ => {
                if let Some(pos) = self.job_queue.iter().position(|(job_id, _)| job_id == id) {
                    self.job_queue.remove(pos);
                    self.queued_ids.remove(id);
                }
            }
        }

        self.pump_job_queue();

        tracing::debug!(job_id = ?id, active_job_count = %self.active_jobs.len(), job_queue_len = %self.job_queue.len(), "Cancelled job in background service");
    }

    fn pump_job_queue(&mut self) {
        while self.active_jobs.len() < self.max_concurrent_tasks && !self.job_queue.is_empty() {
            if let Some(job) = self.job_queue.pop_front() {
                self.queued_ids.remove(&job.0);
                self.spawn_worker(job);
            }
        }
    }
    fn is_in_flight(&self, job_id: &J::Id) -> bool {
        self.active_jobs.contains_key(job_id) || self.queued_ids.contains(job_id)
    }

    fn spawn_worker(&mut self, job: (J::Id, J::Input)) {
        let (job_id, input) = job;
        let token = Arc::new(AtomicBool::new(false));

        let resource_semaphore = self.resource_semaphore.clone();
        let id = job_id.clone();
        let cancel_token = token.clone();
        let job_context = self.job_context.clone();

        let abort_handle = self.task_set.spawn(async move {
            let resources = match J::prepare(input).await {
                Ok(resources) => resources,
                Err(e) => return TaskResult(id, Err(TaskError::Processing(e))),
            };

            let permit = match resource_semaphore {
                Some(semaphore) => match semaphore.acquire_owned().await {
                    Ok(permit) => Some(permit),
                    Err(e) => return TaskResult(id, Err(TaskError::AcquireSemaphore(e))),
                },
                None => None,
            };

            if cancel_token.load(Ordering::Relaxed) {
                return TaskResult(id, Err(TaskError::Cancelled));
            }

            let artifacts = if C::CPU_HEAVY {
                let (tx, rx) = oneshot::channel();

                rayon::spawn(move || {
                    if cancel_token.load(Ordering::Relaxed) {
                        let _ = tx.send(Err(TaskError::Cancelled));
                        return;
                    }

                    let artifacts = J::execute(resources);

                    let _ = tx.send(artifacts.map_err(TaskError::Processing));
                });

                let result = rx.await;

                match result {
                    Ok(Ok(artifacts)) => artifacts,
                    Ok(Err(e)) => return TaskResult(id, Err(e)),
                    Err(_) => return TaskResult(id, Err(TaskError::Cancelled)),
                }
            } else {
                match J::execute(resources) {
                    Ok(artifacts) => artifacts,
                    Err(e) => return TaskResult(id, Err(TaskError::Processing(e))),
                }
            };

            drop(permit);

            let output = match J::finalize(&id, artifacts, job_context).await {
                Ok(output) => output,
                Err(e) => return TaskResult(id, Err(TaskError::Processing(e))),
            };

            TaskResult(id, Ok(output))
        });

        tracing::debug!(job_id = ?job_id, active_job_count = %self.active_jobs.len(), job_queue_len = %self.job_queue.len(), "Spawned worker for job in background service");

        self.active_jobs.insert(job_id, (abort_handle, token));
    }
}

pub struct ParallelServiceListener<C, J>
where
    C: ParallelCommand<J>,
    J: Job,
{
    out_receiver: UnboundedReceiver<C::Output>,
}

impl<C, J> ParallelServiceListener<C, J>
where
    C: ParallelCommand<J>,
    J: Job,
{
    pub async fn run(mut self, mut handler: impl FnMut(C::Output)) {
        while let Some(output) = self.out_receiver.recv().await {
            handler(output);
        }
    }
}

pub struct ParallelServiceHandle<C> {
    cmd_sender: Sender<C>,
}

impl<C> Clone for ParallelServiceHandle<C> {
    fn clone(&self) -> Self {
        Self {
            cmd_sender: self.cmd_sender.clone(),
        }
    }
}

impl<C: Send + 'static> ParallelServiceHandle<C> {
    pub async fn send(&self, cmd: C) -> Result<(), SendError<C>> {
        self.cmd_sender.send(cmd).await
    }

    pub fn try_send(&self, cmd: C) {
        if let Err(e) = self.cmd_sender.try_send(cmd) {
            // TODO: This ok?
            tracing::warn!(error = %e, "Failed to send command to background service");
        }
    }
}
