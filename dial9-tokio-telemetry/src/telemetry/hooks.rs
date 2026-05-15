//! Composable Tokio runtime hooks.

use crate::primitives::sync::Arc;

type ThreadHook = Arc<dyn Fn() + Send + Sync + 'static>;
type TaskHook = Arc<dyn for<'a> Fn(&tokio::runtime::TaskMeta<'a>) + Send + Sync + 'static>;

/// Ordered hook collection for Tokio runtime builder callbacks.
///
/// Tokio's runtime builder stores only one callback for each hook. Calling a
/// `Builder::on_*` method directly after [`install`](Self::install) replaces
/// the composed callback. Register application hooks in this collection first,
/// then let dial9 append its hooks, then call [`install`](Self::install) once.
#[derive(Default, Clone)]
pub struct TokioRuntimeHooks {
    thread_start: Vec<ThreadHook>,
    thread_stop: Vec<ThreadHook>,
    thread_park: Vec<ThreadHook>,
    thread_unpark: Vec<ThreadHook>,
    task_spawn: Vec<TaskHook>,
    task_before_poll: Vec<TaskHook>,
    task_after_poll: Vec<TaskHook>,
    task_terminate: Vec<TaskHook>,
}

impl std::fmt::Debug for TokioRuntimeHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioRuntimeHooks")
            .field("thread_start_callbacks", &self.thread_start.len())
            .field("thread_stop_callbacks", &self.thread_stop.len())
            .field("thread_park_callbacks", &self.thread_park.len())
            .field("thread_unpark_callbacks", &self.thread_unpark.len())
            .field("task_spawn_callbacks", &self.task_spawn.len())
            .field("task_before_poll_callbacks", &self.task_before_poll.len())
            .field("task_after_poll_callbacks", &self.task_after_poll.len())
            .field("task_terminate_callbacks", &self.task_terminate.len())
            .finish()
    }
}

impl TokioRuntimeHooks {
    /// Append a callback for Tokio's `on_thread_start` hook.
    pub fn push_thread_start<F>(&mut self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.thread_start.push(Arc::new(hook));
    }

    /// Append a callback for Tokio's `on_thread_stop` hook.
    pub fn push_thread_stop<F>(&mut self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.thread_stop.push(Arc::new(hook));
    }

    /// Append a callback for Tokio's `on_thread_park` hook.
    pub fn push_thread_park<F>(&mut self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.thread_park.push(Arc::new(hook));
    }

    /// Append a callback for Tokio's `on_thread_unpark` hook.
    pub fn push_thread_unpark<F>(&mut self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.thread_unpark.push(Arc::new(hook));
    }

    /// Append a callback for Tokio's `on_task_spawn` hook.
    pub fn push_task_spawn<F>(&mut self, hook: F)
    where
        F: for<'a> Fn(&tokio::runtime::TaskMeta<'a>) + Send + Sync + 'static,
    {
        self.task_spawn.push(Arc::new(hook));
    }

    /// Append a callback for Tokio's `on_before_task_poll` hook.
    pub fn push_task_before_poll<F>(&mut self, hook: F)
    where
        F: for<'a> Fn(&tokio::runtime::TaskMeta<'a>) + Send + Sync + 'static,
    {
        self.task_before_poll.push(Arc::new(hook));
    }

    /// Append a callback for Tokio's `on_after_task_poll` hook.
    pub fn push_task_after_poll<F>(&mut self, hook: F)
    where
        F: for<'a> Fn(&tokio::runtime::TaskMeta<'a>) + Send + Sync + 'static,
    {
        self.task_after_poll.push(Arc::new(hook));
    }

    /// Append a callback for Tokio's `on_task_terminate` hook.
    pub fn push_task_terminate<F>(&mut self, hook: F)
    where
        F: for<'a> Fn(&tokio::runtime::TaskMeta<'a>) + Send + Sync + 'static,
    {
        self.task_terminate.push(Arc::new(hook));
    }

    /// Install composed callbacks on `builder`.
    ///
    /// Each non-empty hook list becomes one Tokio callback that runs its
    /// entries in insertion order. Panics are not caught. This is one-way
    /// composition: register all application hooks before calling this method,
    /// and avoid later direct `builder.on_*` calls unless you intentionally
    /// want to replace the composed callback.
    pub fn install(self, builder: &mut tokio::runtime::Builder) -> &mut tokio::runtime::Builder {
        if !self.thread_start.is_empty() {
            let hooks = self.thread_start;
            builder.on_thread_start(move || {
                for hook in &hooks {
                    hook();
                }
            });
        }

        if !self.thread_stop.is_empty() {
            let hooks = self.thread_stop;
            builder.on_thread_stop(move || {
                for hook in &hooks {
                    hook();
                }
            });
        }

        if !self.thread_park.is_empty() {
            let hooks = self.thread_park;
            builder.on_thread_park(move || {
                for hook in &hooks {
                    hook();
                }
            });
        }

        if !self.thread_unpark.is_empty() {
            let hooks = self.thread_unpark;
            builder.on_thread_unpark(move || {
                for hook in &hooks {
                    hook();
                }
            });
        }

        if !self.task_spawn.is_empty() {
            let hooks = self.task_spawn;
            builder.on_task_spawn(move |meta| {
                for hook in &hooks {
                    hook(meta);
                }
            });
        }

        if !self.task_before_poll.is_empty() {
            let hooks = self.task_before_poll;
            builder.on_before_task_poll(move |meta| {
                for hook in &hooks {
                    hook(meta);
                }
            });
        }

        if !self.task_after_poll.is_empty() {
            let hooks = self.task_after_poll;
            builder.on_after_task_poll(move |meta| {
                for hook in &hooks {
                    hook(meta);
                }
            });
        }

        if !self.task_terminate.is_empty() {
            let hooks = self.task_terminate;
            builder.on_task_terminate(move |meta| {
                for hook in &hooks {
                    hook(meta);
                }
            });
        }

        builder
    }
}

#[cfg(test)]
mod tests {
    use super::TokioRuntimeHooks;
    use std::sync::{Arc, Mutex};

    #[test]
    fn hooks_run_in_insertion_order() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut hooks = TokioRuntimeHooks::default();

        {
            let order = order.clone();
            hooks.push_task_before_poll(move |_| order.lock().unwrap().push("first"));
        }
        {
            let order = order.clone();
            hooks.push_task_before_poll(move |_| order.lock().unwrap().push("second"));
        }

        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.enable_all();
        hooks.install(&mut builder);
        let runtime = builder.build().unwrap();

        runtime.block_on(async {
            tokio::spawn(async {}).await.unwrap();
        });

        let order = order.lock().unwrap();
        assert!(
            order.windows(2).any(|pair| pair == ["first", "second"]),
            "expected adjacent first/second callbacks, got {order:?}"
        );
    }
}
