pub mod service;

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
pub use service::parallel::*;
pub use service::serial::*;
use tokio::sync::oneshot;

#[derive(Debug, thiserror::Error)]
pub enum RayonTaskError {
    #[error("task panicked")]
    Panicked,
    #[error("task cancelled")]
    Cancelled,
}

pub trait RayonTaskExt<R> {
    fn spawn_rayon(self) -> BoxFuture<'static, Result<R, RayonTaskError>>;
}

impl<F, R> RayonTaskExt<R> for F
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    fn spawn_rayon(self) -> BoxFuture<'static, Result<R, RayonTaskError>> {
        let (tx, rx) = oneshot::channel();

        rayon::spawn(move || {
            let result = catch_unwind(AssertUnwindSafe(self)).map_err(|_| RayonTaskError::Panicked);
            let _ = tx.send(result);
        });

        async move { rx.await.map_err(|_| RayonTaskError::Cancelled)? }.boxed()
    }
}
