//! Tokio client tests using a temporary ClickHouse server.
//!
//! Tests skip when `clickhouse` is unavailable.

mod common;

use core::pin::Pin;
use core::task::{Context, Poll};
use std::alloc::{GlobalAlloc, Layout, System};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use clickhouse_c::{
    Allocator, AsyncClient, AsyncTransport, Block, BlockBuilder, BoxedAsyncClient, ClientOpts,
    Codec, ColumnBuilder, Compression, ErrorKind, Event, QueryOpts, QuerySetting, TypeAst,
};
use common::{ChServer, TestResult, clickhouse_on_path};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

async fn connect(server: &ChServer) -> clickhouse_c::Result<AsyncClient> {
    AsyncClient::connect(
        ("127.0.0.1", server.tcp_port),
        &ClientOpts::new(),
        Allocator::stdlib(),
        None,
    )
    .await
}

async fn drain<S: AsyncTransport>(client: &mut AsyncClient<S>) -> TestResult {
    loop {
        match client.recv_event().await? {
            Event::EndOfStream => return Ok(()),
            Event::Exception(e) => return Err(boxed(e)),
            _ => {}
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn async_insert_select_roundtrip() -> TestResult {
    if !clickhouse_on_path() {
        eprintln!("clickhouse binary not found, skipping");
        return Ok(());
    }

    let server = ChServer::spawn()?;
    let mut client = connect(&server).await?;
    assert!(client.server_info().is_some());

    client
        .send_query(
            "CREATE TABLE async_roundtrip (id Int32, name String) ENGINE = Memory",
            &QueryOpts::new(),
        )
        .await?;
    drain(&mut client).await?;

    client
        .send_query(
            "INSERT INTO async_roundtrip FORMAT Native",
            &QueryOpts::new(),
        )
        .await?;
    let ids = [10i32, 20, 30];
    let id_bytes: Vec<u8> = ids.iter().flat_map(|v| v.to_le_bytes()).collect();
    let names = ["alpha", "beta", "gamma"];
    let (name_offsets, name_data) = string_column(&names);
    let alloc = Allocator::stdlib();
    let id_type = TypeAst::parse("Int32", alloc)?;
    let name_type = TypeAst::parse("String", alloc)?;
    let id_col = ColumnBuilder::fixed(&id_bytes, id_type.view().elem_size(), ids.len())?;
    let name_col = ColumnBuilder::string(&name_offsets, &name_data, names.len())?;
    let mut block = BlockBuilder::new();
    block.append("id", id_type.view(), &id_col)?;
    block.append("name", name_type.view(), &name_col)?;
    client.send_data(&block).await?;
    client.send_data_end().await?;
    drain(&mut client).await?;

    client
        .send_query(
            "SELECT id, name FROM async_roundtrip ORDER BY id",
            &QueryOpts::new(),
        )
        .await?;
    let mut rows = Vec::new();
    loop {
        match client.recv_event().await? {
            Event::Data(block) => collect_rows(&block, &mut rows),
            Event::EndOfStream => break,
            Event::Exception(e) => return Err(boxed(e)),
            _ => {}
        }
    }

    assert_eq!(
        rows,
        vec![
            (10, "alpha".to_string()),
            (20, "beta".to_string()),
            (30, "gamma".to_string()),
        ]
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn async_bad_sql_returns_exception() -> TestResult {
    if !clickhouse_on_path() {
        eprintln!("clickhouse binary not found, skipping");
        return Ok(());
    }

    let server = ChServer::spawn()?;
    let mut client = connect(&server).await?;
    client
        .send_query(
            "SELECT * FROM definitely_missing_async_table",
            &QueryOpts::new(),
        )
        .await?;

    loop {
        match client.recv_event().await? {
            Event::Exception(e) => {
                assert_ne!(e.code(), 0);
                assert!(!e.display_text().is_empty());
                return Ok(());
            }
            Event::EndOfStream => panic!("bad SQL ended without exception"),
            _ => {}
        }
    }
}

/// Verifies transport erasure preserves active connection.
#[tokio::test(flavor = "current_thread")]
async fn async_boxed_client_runs_query() -> TestResult {
    if !clickhouse_on_path() {
        eprintln!("clickhouse binary not found, skipping");
        return Ok(());
    }

    let server = ChServer::spawn()?;
    let mut client: BoxedAsyncClient = connect(&server).await?.boxed();
    assert!(client.server_info().is_some());
    client.send_query("SELECT 1", &QueryOpts::new()).await?;
    drain(&mut client).await?;

    Ok(())
}

fn string_column(values: &[&str]) -> (Vec<u64>, Vec<u8>) {
    let mut offsets = Vec::with_capacity(values.len());
    let mut data = Vec::new();
    for value in values {
        data.extend_from_slice(value.as_bytes());
        offsets.push(data.len() as u64);
    }
    (offsets, data)
}

fn boxed<E>(e: E) -> Box<dyn std::error::Error>
where
    E: std::error::Error + 'static,
{
    Box::new(e)
}

fn collect_rows(block: &Block, rows: &mut Vec<(i32, String)>) {
    if block.n_rows() == 0 {
        return;
    }
    assert_eq!(block.n_columns(), 2);

    let (id_size, id_bytes) = block.column(0).and_then(|c| c.fixed()).expect("id column");
    assert_eq!(id_size, 4);

    let (name_offsets, name_data) = block
        .column(1)
        .and_then(|c| c.string())
        .expect("name column");

    for row in 0..block.n_rows() {
        let id_start = row * id_size;
        let id = i32::from_le_bytes(id_bytes[id_start..id_start + id_size].try_into().unwrap());
        let name_start = if row == 0 {
            0
        } else {
            name_offsets[row - 1] as usize
        };
        let name_end = name_offsets[row] as usize;
        rows.push((
            id,
            String::from_utf8(name_data[name_start..name_end].to_vec()).unwrap(),
        ));
    }
}

/// Transport that accepts every write and reports EOF on the first read.
struct ClosedReader;

impl AsyncRead for ClosedReader {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for ClosedReader {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Transport that never accepts a byte.
struct StalledWriter;

impl AsyncRead for StalledWriter {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for StalledWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(0))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A peer that closes before answering Hello must surface as EOF rather than
/// as an endless pump.
#[tokio::test(flavor = "current_thread")]
async fn a_closed_transport_ends_the_handshake() {
    let Err(err) =
        AsyncClient::handshake_on(ClosedReader, &ClientOpts::new(), Allocator::stdlib(), None)
            .await
    else {
        panic!("handshake completed without a server");
    };
    assert_eq!(err.kind, ErrorKind::Eof);
}

/// A transport that accepts no bytes must fail instead of spinning on an
/// output queue that never drains.
#[tokio::test(flavor = "current_thread")]
async fn a_transport_that_writes_nothing_is_an_error() {
    let Err(err) =
        AsyncClient::handshake_on(StalledWriter, &ClientOpts::new(), Allocator::stdlib(), None)
            .await
    else {
        panic!("handshake completed without a server");
    };
    assert_eq!(err.kind, ErrorKind::Io);
    assert!(err.message.contains("write returned zero"), "{err}");
}

/// Read buffer size comes from client options when set.
#[tokio::test(flavor = "current_thread")]
async fn a_custom_read_buffer_size_is_honoured() -> TestResult {
    if !clickhouse_on_path() {
        eprintln!("clickhouse binary not found, skipping");
        return Ok(());
    }

    let server = ChServer::spawn()?;
    let mut opts = ClientOpts::new();
    opts.read_buffer_bytes = 64;
    let mut client = AsyncClient::connect(
        ("127.0.0.1", server.tcp_port),
        &opts,
        Allocator::stdlib(),
        None,
    )
    .await?;

    // Small buffer forces several reads for one result
    client
        .send_query("SELECT number FROM numbers(4096)", &QueryOpts::new())
        .await?;
    drain(&mut client).await?;
    Ok(())
}

/// Copies bytes read from server so tests can replay them.
struct Tee {
    inner: TcpStream,
    seen: Arc<Mutex<Vec<u8>>>,
}

impl AsyncRead for Tee {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let r = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.seen
            .lock()
            .unwrap()
            .extend_from_slice(&buf.filled()[before..]);
        r
    }
}

impl AsyncWrite for Tee {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Replays recorded server bytes in reads of at most `cap` bytes, reporting
/// every `stall`th read pending. Returns `end` once after last byte, then EOF.
struct Replay {
    data: Vec<u8>,
    pos: usize,
    cap: usize,
    stall: usize,
    polls: usize,
    end: Option<io::ErrorKind>,
}

impl AsyncRead for Replay {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.polls += 1;
        if self.stall != 0 && self.polls.is_multiple_of(self.stall) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if self.pos == self.data.len() {
            return Poll::Ready(self.end.take().map_or(Ok(()), |k| Err(k.into())));
        }
        let n = self
            .cap
            .min(buf.remaining())
            .min(self.data.len() - self.pos);
        buf.put_slice(&self.data[self.pos..self.pos + n]);
        self.pos += n;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Replay {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Counts bytes requested by clickhouse-c, including reallocations.
struct Counting(AtomicUsize);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        self.0.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        self.0.fetch_add(new_size, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

const ROWS: usize = 20000;
const LZ4_MODES: &[bool] = if cfg!(feature = "lz4") {
    &[false, true]
} else {
    &[false]
};
const STRING_ROWS_SQL: &str = "SELECT toInt32(number) AS id, repeat('x', number % 3000) AS name \
     FROM numbers(20000) ORDER BY id";

fn compression(lz4: bool) -> (ClientOpts, Option<Pin<Box<Codec>>>) {
    if lz4 {
        #[cfg(feature = "lz4")]
        let codec = Some(Codec::lz4());
        #[cfg(not(feature = "lz4"))]
        let codec = None;
        (ClientOpts::new().compression(Compression::Lz4), codec)
    } else {
        (ClientOpts::new(), None)
    }
}

/// Returns server bytes for handshake and [`STRING_ROWS_SQL`].
async fn record(server: &ChServer, lz4: bool) -> TestResult<Vec<u8>> {
    let seen = Arc::default();
    let stream = Tee {
        inner: TcpStream::connect(("127.0.0.1", server.tcp_port)).await?,
        seen: Arc::clone(&seen),
    };
    let (opts, codec) = compression(lz4);
    let mut client = AsyncClient::handshake_on(stream, &opts, Allocator::stdlib(), codec).await?;
    let settings = [
        QuerySetting::new("max_block_size", "20000"),
        QuerySetting::new("network_compression_method", "lz4"),
    ];
    client
        .send_query(STRING_ROWS_SQL, &QueryOpts::new().settings(&settings))
        .await?;
    drain(&mut client).await?;
    Ok(seen.lock().unwrap().clone())
}

/// Replays `stream` until EndOfStream, returning rows seen before any error.
async fn replay(
    stream: Replay,
    lz4: bool,
    alloc: Allocator,
) -> (Vec<(i32, String)>, clickhouse_c::Result<()>) {
    let (opts, codec) = compression(lz4);
    let mut rows = Vec::new();
    let result = async {
        let mut client = AsyncClient::handshake_on(stream, &opts, alloc, codec).await?;
        client
            .send_query(STRING_ROWS_SQL, &QueryOpts::new())
            .await?;
        loop {
            match client.recv_event().await? {
                Event::Data(block) => collect_rows(&block, &mut rows),
                Event::EndOfStream => return Ok(()),
                _ => {}
            }
        }
    }
    .await;
    (rows, result)
}

fn assert_string_rows(rows: &[(i32, String)], label: &str) {
    assert_eq!(rows.len(), ROWS, "{label}");
    for (i, (id, name)) in rows.iter().enumerate() {
        assert_eq!(*id as usize, i, "{label}");
        assert_eq!(name.len(), i % 3000, "{label}");
    }
}

/// Large String blocks decode identically under fragmented and stalling reads.
/// Short reads that are ready together must not reparse a partial column per
/// read, so decoder allocations stay proportional to response size.
#[tokio::test(flavor = "current_thread")]
async fn fragmented_reads_decode_large_strings() -> TestResult {
    if !clickhouse_on_path() {
        eprintln!("clickhouse binary not found, skipping");
        return Ok(());
    }

    static ALLOCATED: Counting = Counting(AtomicUsize::new(0));
    let server = ChServer::spawn()?;
    for &lz4 in LZ4_MODES {
        let data = record(&server, lz4).await?;
        for (cap, stall) in [(usize::MAX, 0), (1500, 0), (1500, 3)] {
            ALLOCATED.0.store(0, Ordering::Relaxed);
            let stream = Replay {
                data: data.clone(),
                pos: 0,
                cap,
                stall,
                polls: 0,
                end: None,
            };
            let (rows, result) = replay(stream, lz4, Allocator::global(&ALLOCATED)).await;
            let label = format!("lz4={lz4} cap={cap} stall={stall}");
            result?;
            assert_string_rows(&rows, &label);
            // Decoding once allocates a few times payload size, reparsing per
            // short read allocates thousands of times it
            let payload: usize = rows.iter().map(|(_, name)| name.len()).sum();
            let allocated = ALLOCATED.0.load(Ordering::Relaxed);
            if stall == 0 {
                assert!(allocated < 16 * payload, "{label} allocated {allocated}");
            }
        }
    }
    Ok(())
}

/// Read error after a complete reply surfaces only once buffered bytes run out.
#[tokio::test(flavor = "current_thread")]
async fn a_reset_after_buffered_reply_still_delivers_it() -> TestResult {
    if !clickhouse_on_path() {
        eprintln!("clickhouse binary not found, skipping");
        return Ok(());
    }

    let server = ChServer::spawn()?;
    for &lz4 in LZ4_MODES {
        let stream = Replay {
            data: record(&server, lz4).await?,
            pos: 0,
            cap: 1500,
            stall: 0,
            polls: 0,
            end: Some(io::ErrorKind::ConnectionReset),
        };
        let (rows, result) = replay(stream, lz4, Allocator::stdlib()).await;
        result?;
        assert_string_rows(&rows, &format!("lz4={lz4}"));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_reset_during_an_incomplete_hello_is_reported() {
    let reset = io::ErrorKind::ConnectionReset;
    let stream = Replay {
        data: vec![0, 1], // Server Hello tag and name length, with name missing.
        pos: 0,
        cap: 1,
        stall: 0,
        polls: 0,
        end: Some(reset),
    };
    let Err(err) =
        AsyncClient::handshake_on(stream, &ClientOpts::new(), Allocator::stdlib(), None).await
    else {
        panic!("handshake completed with an incomplete Hello");
    };
    assert_eq!(err.kind, ErrorKind::Io);
    assert_eq!(err.message, io::Error::from(reset).to_string());
}

/// Transport-independent core stays reachable for callers that drive their own
/// I/O over an established connection.
#[tokio::test(flavor = "current_thread")]
async fn the_protocol_core_is_reachable() -> TestResult {
    if !clickhouse_on_path() {
        eprintln!("clickhouse binary not found, skipping");
        return Ok(());
    }

    let server = ChServer::spawn()?;
    let mut client = connect(&server).await?;
    assert!(client.core().pending_out().is_empty());
    assert!(client.core().server_info().is_some());
    Ok(())
}

// Multi-thread Tokio requires method futures to implement Send
#[allow(dead_code)]
fn method_futures_are_send(mut c: AsyncClient, bb: BlockBuilder<'static>) {
    fn require_send<T: Send>(_: T) {}
    require_send(AsyncClient::connect(
        ("h", 1u16),
        &ClientOpts::new(),
        Allocator::stdlib(),
        None,
    ));
    require_send(c.send_query("", &QueryOpts::new()));
    require_send(c.send_data(&bb));
    require_send(c.send_data_end());
    require_send(c.recv_event());
}

// Custom Tokio transports use same protocol adapter
#[allow(dead_code)]
fn any_tokio_transport_works(pipe: tokio::io::DuplexStream) {
    fn require_send<T: Send>(_: T) {}
    require_send(AsyncClient::handshake_on(
        pipe,
        &ClientOpts::new(),
        Allocator::stdlib(),
        None,
    ));
}
