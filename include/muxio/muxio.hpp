#pragma once

#include <muxio/core/config.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/core/clock.hpp>
#include <muxio/core/runnable.hpp>
#include <muxio/core/budget.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/sched/timer.hpp>
#include <muxio/sched/local.hpp>
#include <muxio/sched/work_stealing.hpp>
#include <muxio/runtime/context.hpp>
#include <muxio/runtime/metrics.hpp>
#include <muxio/runtime/diagnostics.hpp>
#include <muxio/runtime/blocking_pool.hpp>
#include <muxio/runtime/event_loop.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/coro/flow.hpp>
#include <muxio/coro/combinator.hpp>
#include <muxio/coro/join_set.hpp>
#include <muxio/api/runtime.hpp>
#include <muxio/sync/mutex.hpp>
#include <muxio/sync/rw_lock.hpp>
#include <muxio/sync/semaphore.hpp>
#include <muxio/sync/event.hpp>
#include <muxio/sync/once.hpp>
#include <muxio/sync/lazy.hpp>
#include <muxio/sync/cancellation.hpp>
#include <muxio/channel/error.hpp>
#include <muxio/channel/oneshot.hpp>
#include <muxio/channel/mpsc.hpp>
#include <muxio/channel/unbounded_mpsc.hpp>
#include <muxio/channel/watch.hpp>
#include <muxio/channel/broadcast.hpp>
#include <muxio/fs.hpp>
#include <muxio/signal.hpp>
#if defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__) || \
    defined(__OpenBSD__) || defined(__NetBSD__) || defined(__DragonFly__) || \
    defined(_WIN32)
#  include <muxio/io/stream.hpp>
#  include <muxio/io/codec.hpp>
#  include <muxio/io/framed.hpp>
#  include <muxio/io/net/endpoint.hpp>
#  include <muxio/io/net/iovec.hpp>
#  include <muxio/io/net/socket_options.hpp>
#  include <muxio/io/net/tcp.hpp>
#  include <muxio/io/net/udp.hpp>
#  include <muxio/io/fd.hpp>
#  include <muxio/io/fd_watch.hpp>
#  if !defined(_WIN32)
#    include <muxio/io/net/unix.hpp>
#  endif
#  if defined(__linux__)
#    include <muxio/process.hpp>
#  endif
#  include <muxio/io/net/resolve.hpp>
#endif
