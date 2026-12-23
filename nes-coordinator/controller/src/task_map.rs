/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

use futures::StreamExt;
use futures::future::{Join, Ready, join, ready};
use futures::stream::FuturesUnordered;
use indexmap::IndexMap;
use indexmap::map::Entry;
use std::hash::Hash;
use tokio::task::{AbortHandle, JoinHandle};

/// The task ended before it could return a result.
#[derive(Debug)]
pub(crate) struct Cancelled;

/// A key stays occupied until the caller collects the task's result.
pub(crate) struct TaskMap<K, V> {
    tasks: IndexMap<K, AbortHandle>,
    completions: FuturesUnordered<Join<Ready<K>, JoinHandle<V>>>,
}

impl<K: Clone + Eq + Hash + Send, V: Send + 'static> TaskMap<K, V> {
    pub(crate) fn new() -> Self {
        Self {
            tasks: IndexMap::new(),
            completions: FuturesUnordered::new(),
        }
    }

    pub(crate) fn spawn_if_absent<F>(&mut self, key: K, make_task: impl FnOnce(K) -> F)
    where
        F: Future<Output = V> + Send + 'static,
    {
        let Entry::Vacant(slot) = self.tasks.entry(key) else {
            return;
        };
        let key = slot.key().clone();
        let handle = tokio::spawn(make_task(key.clone()));
        slot.insert(handle.abort_handle());
        // Keep the key outside the task so we can recover it even if the runtime cancels the task.
        self.completions.push(join(ready(key), handle));
    }

    /// Cancelling the wait leaves every key occupied.
    pub(crate) async fn join_next(&mut self) -> Option<(K, Result<V, Cancelled>)> {
        let (key, result) = self.completions.next().await?;
        self.tasks.swap_remove(&key);
        let result = result.map_err(|err| {
            if err.is_cancelled() {
                return Cancelled;
            }
            #[cfg(not(madsim))]
            std::panic::resume_unwind(err.into_panic());
            // The simulator supplies no panic payload.
            #[cfg(madsim)]
            panic!("{err}");
        });
        Some((key, result))
    }

    pub(crate) async fn join_all(mut self) {
        while self.join_next().await.is_some() {}
    }

    pub(crate) async fn abort_and_join_all(self) {
        self.abort_all();
        self.join_all().await;
    }
}

impl<K, V> TaskMap<K, V> {
    fn abort_all(&self) {
        self.tasks.values().for_each(AbortHandle::abort);
    }
}

impl<K, V> Drop for TaskMap<K, V> {
    fn drop(&mut self) {
        // Dropping a join handle detaches the task, so a start could keep retrying after its worker loop exits.
        self.abort_all();
    }
}

#[cfg(all(test, not(madsim)))]
mod tests {
    use super::*;
    use std::future::pending;
    use tokio::runtime::Builder;

    #[tokio::test]
    async fn runtime_shutdown_returns_the_cancelled_key() {
        let runtime = Builder::new_current_thread().build().unwrap();
        let mut tasks = TaskMap::new();
        {
            let _guard = runtime.enter();
            tasks.spawn_if_absent(1, |_| pending::<()>());
        }
        runtime.shutdown_background();

        assert!(matches!(tasks.join_next().await, Some((1, Err(Cancelled)))));
    }

    #[tokio::test]
    async fn duplicate_keys_are_skipped_until_joined() {
        let mut tasks = TaskMap::new();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        tasks.spawn_if_absent(1, |_| async move {
            done_tx.send(()).unwrap();
            "first"
        });
        tasks.spawn_if_absent(1, |_| ready("duplicate"));
        done_rx.await.unwrap();
        tasks.spawn_if_absent(1, |_| ready("uncollected"));
        assert!(matches!(tasks.join_next().await, Some((1, Ok("first")))));

        tasks.spawn_if_absent(1, |_| ready("next"));
        assert!(matches!(tasks.join_next().await, Some((1, Ok("next")))));
        assert!(tasks.join_next().await.is_none());
    }
}
