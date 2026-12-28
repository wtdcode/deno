// Copyright 2018-2026 the Deno authors. MIT license.

//! Timers for a runtime inside a WebAssembly module, where nothing waits on its
//! own: the embedder waits outside the module until [`next_deadline`] and then
//! calls [`fire_timers`].

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use std::time::Instant;

use crate::reactor::Reactor;
use crate::reactor::ReactorInstant;
use crate::reactor::ReactorTimer;

thread_local! {
  static WAITING: RefCell<Vec<(Instant, Waker)>> =
    const { RefCell::new(Vec::new()) };
}

/// When the next timer is due, or `None` while no timer is waiting.
pub fn next_deadline() -> Option<Instant> {
  WAITING.with_borrow(|waiting| waiting.iter().map(|(due, _)| *due).min())
}

/// Wakes every timer that is due.
pub fn fire_timers() {
  let now = Instant::now();
  let due: Vec<_> = WAITING.with_borrow_mut(|waiting| {
    waiting.extract_if(.., |(due, _)| *due <= now).collect()
  });
  for (_, waker) in due {
    waker.wake();
  }
}

/// Reactor that leaves the waiting to the embedder. Futures are spawned on the
/// tokio runtime that is current, which needs no drivers.
#[derive(Default)]
pub struct WasiReactor;

impl Reactor for WasiReactor {
  type Timer = WasiTimer;
  type Instant = Instant;

  fn timer(&self, deadline: Self::Instant) -> Self::Timer {
    WasiTimer { deadline }
  }

  fn now(&self) -> Self::Instant {
    Instant::now()
  }

  fn poll(&self, cx: &mut Context, _timeout: Option<Duration>) -> Poll<()> {
    cx.waker().wake_by_ref();
    Poll::Pending
  }

  fn spawn(
    &self,
    fut: Pin<Box<dyn Future<Output = ()> + 'static>>,
  ) -> Pin<Box<dyn Future<Output = ()>>> {
    let handle = deno_unsync::spawn(fut);
    Box::pin(async move {
      let _ = handle.await;
    })
  }
}

pub struct WasiTimer {
  deadline: Instant,
}

impl Future for WasiTimer {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if Instant::now() >= self.deadline {
      return Poll::Ready(());
    }
    WAITING.with_borrow_mut(|waiting| {
      // One task polls a timer again and again, and each deadline it waits for
      // only needs one entry.
      if !waiting.iter().any(|(due, waker)| {
        *due == self.deadline && waker.will_wake(cx.waker())
      }) {
        waiting.push((self.deadline, cx.waker().clone()));
      }
    });
    Poll::Pending
  }
}

impl ReactorTimer for WasiTimer {
  type Instant = Instant;

  fn reset(&mut self, deadline: impl Into<Instant>) {
    self.deadline = deadline.into();
  }

  fn deadline(&self) -> Instant {
    self.deadline
  }
}

impl ReactorInstant for Instant {
  fn now() -> Self {
    Instant::now()
  }

  fn elapsed(&self) -> Duration {
    Instant::elapsed(self)
  }

  fn checked_add(&self, duration: Duration) -> Option<Self> {
    Instant::checked_add(self, duration)
  }
}
