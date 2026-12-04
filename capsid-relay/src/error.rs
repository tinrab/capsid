#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("TCP relay worker panicked")]
    WorkerPanicked,
}
