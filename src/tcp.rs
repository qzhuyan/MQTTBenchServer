// SPDX-License-Identifier: MPL-2.0

use crate::{
    metrics::serve_scrape, BrokerMetrics, PerfServerConfig, PerfServerEngine, ServerConfig,
};
use std::{
    cell::{Cell, RefCell},
    future::{poll_fn, Future},
    io, mem,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
    time::timeout,
};

/// Both listeners are bound before any connections are admitted.
pub struct TcpServer {
    config: ServerConfig,
    listener: TcpListener,
    metrics_listener: Option<TcpListener>,
    metrics: Arc<BrokerMetrics>,
}

impl TcpServer {
    pub async fn bind(config: ServerConfig) -> io::Result<Self> {
        config
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let listener = TcpListener::bind(config.listen).await?;
        let metrics_listener = match config.metrics_listen {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        Ok(Self {
            config,
            listener,
            metrics_listener,
            metrics: Arc::new(BrokerMetrics::default()),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
    pub fn metrics_addr(&self) -> io::Result<Option<SocketAddr>> {
        self.metrics_listener
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()
    }
    pub fn metrics(&self) -> Arc<BrokerMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Runs until shutdown resolves or a listener fails. Connection failures are
    /// isolated. In-flight writes get a bounded drain, then tasks are cancelled.
    pub async fn serve(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        let Self {
            config,
            listener,
            metrics_listener,
            metrics,
        } = self;
        let (stop_tx, stop_rx) = watch::channel(false);
        let read_buffer_bytes = config.read_buffer_bytes.min(config.engine.max_frame_bytes);
        let engine_config = Arc::new(config.engine);
        let mut clients = JoinSet::new();
        let mut scrapes = JoinSet::new();
        tokio::pin!(shutdown);
        let result = loop {
            tokio::select! {
                _ = &mut shutdown => break Ok(()),
                Some(result) = clients.join_next(), if !clients.is_empty() => {
                    if result.is_err() { metrics.error(); }
                },
                Some(_) = scrapes.join_next(), if !scrapes.is_empty() => {},
                accepted = listener.accept() => {
                    let (mut socket, _) = match accepted { Ok(v) => v, Err(e) => break Err(e) };
                    // Construct before spawning so cancellation before the first
                    // poll still releases the counted connection.
                    let mut state = ConnectionState::new(Arc::clone(&engine_config), Arc::clone(&metrics));
                    let mut stop = stop_rx.clone();
                    let write_timeout = config.write_timeout;
                    clients.spawn(async move {
                        if socket.set_nodelay(true).is_err()
                            || drive(&mut socket, &mut state, write_timeout, read_buffer_bytes, &mut stop).await.is_err()
                        {
                            state.metrics.error();
                        }
                    });
                },
                accepted = accept_metrics(&metrics_listener), if metrics_listener.is_some() && scrapes.len() < config.max_scrapes => {
                    let (socket, _) = match accepted { Ok(v) => v, Err(e) => break Err(e) };
                    scrapes.spawn(serve_scrape(socket, Arc::clone(&metrics), config.metrics_timeout, stop_rx.clone()));
                },
            }
        };
        drop(listener);
        drop(metrics_listener);
        let _ = stop_tx.send(true);
        if timeout(config.shutdown_timeout, async {
            while clients.join_next().await.is_some() {}
            while scrapes.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            clients.abort_all();
            scrapes.abort_all();
            while clients.join_next().await.is_some() {}
            while scrapes.join_next().await.is_some() {}
        }
        result
    }
}

async fn accept_metrics(listener: &Option<TcpListener>) -> io::Result<(TcpStream, SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

// One spare engine and one read buffer per runtime thread. No thread-local
// borrow survives a poll, and a task may resume on a different worker.
thread_local! {
    static SPARE_ENGINE: Cell<Option<Box<PerfServerEngine>>> = const { Cell::new(None) };
    static READ_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

struct ConnectionState {
    config: Arc<PerfServerConfig>,
    metrics: Arc<BrokerMetrics>,
    version: Option<u8>,
    engine: Option<Box<PerfServerEngine>>,
}

impl ConnectionState {
    fn new(config: Arc<PerfServerConfig>, metrics: Arc<BrokerMetrics>) -> Self {
        metrics.opened();
        Self {
            config,
            metrics,
            version: None,
            engine: None,
        }
    }

    fn engine(&mut self) -> &mut PerfServerEngine {
        self.engine.get_or_insert_with(|| {
            PerfServerEngine::for_tcp(&self.config, self.version, SPARE_ENGINE.take())
        })
    }

    fn flush_stats(&mut self) {
        if let Some(engine) = &mut self.engine {
            self.metrics.publish(engine.take_stats());
        }
    }

    // At a clean packet boundary only the negotiated protocol is needed to resume.
    fn release_idle_engine(&mut self) {
        if let Some(version) = self.engine.as_ref().and_then(|e| e.idle_version()) {
            self.version = Some(version);
            if let Some(engine) = self.engine.take().filter(|e| e.fits_cache()) {
                SPARE_ENGINE.set(Some(engine));
            }
        }
    }
}

impl Drop for ConnectionState {
    fn drop(&mut self) {
        self.flush_stats();
        self.metrics.closed();
    }
}

async fn drain<W: AsyncWrite + Unpin>(
    socket: &mut W,
    state: &mut ConnectionState,
    deadline: Duration,
) -> io::Result<()> {
    timeout(deadline, async {
        let Some(engine) = state.engine.as_mut() else {
            return Ok(());
        };
        while !engine.output().is_empty() {
            let written = socket.write(engine.output()).await?;
            if written == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            engine.consume_output(written).map_err(io::Error::other)?;
        }
        Ok(())
    })
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

// A nonempty read owns its buffer until feed consumes the suffix,
// even across yields and writes.
async fn read_chunk<R: AsyncRead + Unpin>(
    socket: &mut R,
    state: &mut ConnectionState,
    limit: usize,
) -> io::Result<(Vec<u8>, usize)> {
    let limit = state
        .engine
        .as_ref()
        .map_or(limit, |e| e.read_allowance().min(limit));
    if limit == 0 {
        return Err(io::Error::other("engine made no progress"));
    }
    poll_fn(|cx| {
        READ_SCRATCH.with_borrow_mut(|bytes| {
            if bytes.len() < limit {
                bytes.resize(limit, 0);
            }
            let mut buf = ReadBuf::new(&mut bytes[..limit]);
            match Pin::new(&mut *socket).poll_read(cx, &mut buf) {
                Poll::Ready(Ok(())) if !buf.filled().is_empty() => {
                    // Reuse even oversized engines while more data is queued.
                    let n = buf.filled().len();
                    Poll::Ready(Ok((mem::take(bytes), n)))
                }
                result => {
                    // Pending, EOF and errors all leave the scratch buffer here.
                    state.release_idle_engine();
                    result.map_ok(|()| (Vec::new(), 0))
                }
            }
        })
    })
    .await
}

async fn drive<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut S,
    state: &mut ConnectionState,
    write_timeout: Duration,
    read_buffer_bytes: usize,
    stop: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    let mut bytes = Vec::new();
    let (mut offset, mut end) = (0, 0);
    let mut buffered_work = false;
    loop {
        if *stop.borrow() {
            if !bytes.is_empty() {
                READ_SCRATCH.replace(bytes);
            }
            return drain(socket, state, write_timeout).await;
        }
        if offset == end && !buffered_work {
            tokio::select! {
                _ = stop.changed() => {},
                read = read_chunk(socket, state, read_buffer_bytes) => {
                    (bytes, end) = read?;
                    if end == 0 { return Ok(()); }
                },
            }
            // Readability and shutdown can race. Recheck stop before feeding new bytes.
            continue;
        }
        let progress = state.engine().feed(&bytes[offset..end]);
        state.flush_stats(); // Include successful frames preceding an error.
        let progress = progress.map_err(io::Error::other)?;
        buffered_work = progress.buffered_work;
        offset += progress.consumed_input;
        if offset == end && end != 0 {
            READ_SCRATCH.replace(mem::take(&mut bytes));
            (offset, end) = (0, 0);
        }
        if progress.needs_output {
            drain(socket, state, write_timeout).await?;
            state.flush_stats();
        }
        if state.engine().is_closed() {
            return Ok(());
        }
        if offset < end || buffered_work {
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Waker};

    const WRITE_TIMEOUT: Duration = Duration::from_secs(1);
    const CONNECT: &[u8] = &[
        0x10, 14, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 0, 0, 0, 1, b'c',
    ];

    fn pending_replies() -> ConnectionState {
        let mut state = ConnectionState::new(Default::default(), Default::default());
        state.engine().feed(CONNECT).unwrap();
        state
            .engine()
            .feed(&[0x32, 6, 0, 1, b't', 0, 1, 0])
            .unwrap();
        state
    }

    #[tokio::test]
    async fn shutdown_during_read_discards_connect() {
        struct StopOnRead(watch::Sender<bool>);
        impl AsyncRead for StopOnRead {
            fn poll_read(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                // Force the read branch to win with shutdown already signaled.
                self.0.send(true).unwrap();
                buf.put_slice(CONNECT);
                Poll::Ready(Ok(()))
            }
        }

        let (tx, mut rx) = watch::channel(false);
        let mut socket = tokio::io::join(StopOnRead(tx), Vec::new());
        let mut state = ConnectionState::new(Default::default(), Default::default());
        drive(&mut socket, &mut state, WRITE_TIMEOUT, 1024, &mut rx)
            .await
            .unwrap();
        assert_eq!(state.metrics.snapshot().conn_rcvd, 0);
        assert!(socket.writer().is_empty());
    }

    #[tokio::test]
    async fn oversized_engine_is_reused_until_a_read_waits_between_frames() {
        const FRAME: usize = 16 * 1024;
        let config = PerfServerConfig {
            max_frame_bytes: FRAME,
            max_input_bytes: FRAME,
            ..Default::default()
        };
        let mut state = ConnectionState::new(Arc::new(config), Default::default());
        let mut publish = Vec::new();
        crate::wire::encode_header(&mut publish, 0x30, FRAME - 3).unwrap();
        publish.extend_from_slice(&[0, 1, b't', 0]);
        publish.resize(FRAME, b'p');
        let (mut client, mut socket) = tokio::io::duplex(CONNECT.len() + FRAME + 1);
        let (_tx, mut rx) = watch::channel(false);
        let mut poll_driver = |state: &mut ConnectionState| {
            let driver = drive(&mut socket, state, WRITE_TIMEOUT, 1024, &mut rx);
            let mut cx = Context::from_waker(Waker::noop());
            assert!(std::pin::pin!(driver).poll(&mut cx).is_pending());
        };

        // The first byte of PINGREQ is already readable when PUBLISH ends.
        client.write_all(CONNECT).await.unwrap();
        client.write_all(&publish).await.unwrap();
        client.write_all(&[0xc0]).await.unwrap();
        poll_driver(&mut state);
        assert_eq!(state.metrics.snapshot().pub_rcvd, 1);
        assert!(!state.engine.as_ref().unwrap().fits_cache());

        // Finish the partial packet. The next read now waits at a clean boundary.
        client.write_all(&[0]).await.unwrap();
        poll_driver(&mut state);
        assert!(state.engine.is_none());
        assert_eq!(state.version, Some(5));
        assert!(SPARE_ENGINE.take().is_none());
    }

    #[tokio::test]
    async fn eof_preserves_the_worker_buffers() {
        let scratch = vec![0; 1024];
        let original = scratch.as_ptr();
        READ_SCRATCH.replace(scratch);
        let (_tx, mut rx) = watch::channel(false);
        let mut state = ConnectionState::new(Default::default(), Default::default());
        let mut socket = tokio::io::join(CONNECT, tokio::io::sink());
        drive(&mut socket, &mut state, WRITE_TIMEOUT, 1024, &mut rx)
            .await
            .unwrap();
        READ_SCRATCH.with_borrow(|bytes| assert_eq!(bytes.as_ptr(), original));
        assert!(SPARE_ENGINE.take().is_some());
    }

    #[tokio::test]
    async fn connection_future_does_not_embed_the_read_buffer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut socket = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let mut state = pending_replies();
        let (_tx, mut rx) = watch::channel(false);
        let driver = drive(&mut socket, &mut state, WRITE_TIMEOUT, 64 * 1024, &mut rx);
        // A larger configured read batch must not inflate the async task itself.
        let size = std::mem::size_of_val(&driver);
        assert!(size < 2048, "connection future is {size} bytes");
    }

    #[tokio::test]
    async fn failed_write_preserves_receipt_counts_on_teardown() {
        let mut state = pending_replies();
        let metrics = Arc::clone(&state.metrics);
        let (mut writer, reader) = tokio::io::duplex(1);
        drop(reader);
        assert!(drain(&mut writer, &mut state, WRITE_TIMEOUT).await.is_err());
        drop(state); // Flush even when no normal batch publication occurred.
        let snapshot = metrics.snapshot();
        assert_eq!(
            (snapshot.connections, snapshot.conn_rcvd, snapshot.pub_rcvd),
            (0, 1, 1)
        );
    }

    #[tokio::test]
    async fn partial_write_deadline_releases_connection_without_losing_totals() {
        let mut state = pending_replies();
        let metrics = Arc::clone(&state.metrics);
        let (mut writer, _stalled_reader) = tokio::io::duplex(1);
        let error = drain(&mut writer, &mut state, Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(state.engine().stats().response_bytes_written, 1);
        assert_eq!(state.engine().output().len(), 8);
        drop(state);
        assert_eq!(metrics.snapshot().connections, 0);
        assert_eq!(metrics.snapshot().pub_rcvd, 1);
    }
}
