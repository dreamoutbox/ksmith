use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use futures::stream::{self, Stream};

use crate::tail_error::TailError;
use crate::tail_message::TailMessage;

/// Boxed, `Send`-safe stream of consumed Kafka messages or tail errors.
pub type TailStream = Pin<Box<dyn Stream<Item = Result<TailMessage, TailError>> + Send>>;

/// Asynchronous pull interface over a Kafka consumer or test double.
///
/// Implementing this trait lets callers and tests exercise [`stream_from_source`]
/// deterministically without a live Kafka broker.
pub trait MessageSource: Send {
    /// Awaits the next message from the underlying source.
    ///
    /// Returns `Ok(None)` when a finite source has been exhausted.
    fn next_message(
        &mut self,
    ) -> impl Future<Output = Result<Option<TailMessage>, TailError>> + Send;
}

struct StreamState<S> {
    source: S,
    yielded: usize,
    max_messages: Option<usize>,
    timeout: Option<Duration>,
    finished: bool,
}

/// Wraps a [`MessageSource`] in a [`TailStream`] enforcing `max_messages` and `timeout`.
///
/// - `source`: Message source to pull records from sequentially.
/// - `max_messages`: Optional cap on yielded records before ending the stream cleanly.
/// - `timeout`: Optional per-receive idle wait limit that yields [`TailError::Timeout`].
///
/// # Examples
///
/// ```
/// use futures::StreamExt;
/// use kafka_tail::{MessageSource, TailError, TailMessage, stream_from_source};
///
/// struct InMemorySource(Vec<TailMessage>);
///
/// impl MessageSource for InMemorySource {
///     async fn next_message(&mut self) -> Result<Option<TailMessage>, TailError> {
///         if self.0.is_empty() {
///             return Ok(None);
///         }
///         Ok(Some(self.0.remove(0)))
///     }
/// }
///
/// # tokio_test_runtime().block_on(async {
/// let msg = TailMessage {
///     topic: "demo".to_string(),
///     partition: 0,
///     offset: 0,
///     timestamp_ms: None,
///     key: None,
///     payload: Some(b"hi".to_vec()),
///     headers: Vec::new(),
/// };
/// let mut stream = stream_from_source(InMemorySource(vec![msg]), Some(1), None);
/// assert!(stream.next().await.transpose().unwrap().is_some());
/// assert!(stream.next().await.is_none());
/// # });
/// # fn tokio_test_runtime() -> tokio::runtime::Runtime {
/// #     tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap()
/// # }
/// ```
pub fn stream_from_source<S>(
    source: S,
    max_messages: Option<usize>,
    timeout: Option<Duration>,
) -> TailStream
where
    S: MessageSource + 'static,
{
    let state = StreamState {
        source,
        yielded: 0,
        max_messages,
        timeout,
        finished: false,
    };

    Box::pin(stream::unfold(state, |mut state| async move {
        if state.finished {
            return None;
        }
        if state
            .max_messages
            .is_some_and(|limit| state.yielded >= limit)
        {
            return None;
        }

        match receive_with_timeout(&mut state.source, state.timeout).await {
            Ok(Some(message)) => {
                state.yielded += 1;
                if state
                    .max_messages
                    .is_some_and(|limit| state.yielded >= limit)
                {
                    // Stop without polling the source again once the cap is reached.
                    state.finished = true;
                }
                Some((Ok(message), state))
            }
            Ok(None) => None,
            Err(err) => {
                // Terminate after surfacing an error so callers do not spin forever.
                state.finished = true;
                Some((Err(err), state))
            }
        }
    }))
}

async fn receive_with_timeout<S: MessageSource>(
    source: &mut S,
    timeout: Option<Duration>,
) -> Result<Option<TailMessage>, TailError> {
    let Some(duration) = timeout else {
        return source.next_message().await;
    };

    tokio::time::timeout(duration, source.next_message())
        .await
        .unwrap_or(Err(TailError::Timeout))
}
