// Copyright 2018-2026 the Deno authors. MIT license.

//! WASI preview 1 opens no sockets, pipes or terminals, so there are no handles
//! of these types.

pub enum uv_tcp_t {}
pub enum uv_pipe_t {}
pub enum uv_tty_t {}
