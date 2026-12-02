//! [`OpenFileReader`]: an opened file as a source for everything that reads
//! through `tokio::io`.

use std::{
    fmt, io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use bytes::{Buf, Bytes};
use futures::future::BoxFuture;
use open_common::{Error, Result};
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf, SeekFrom};

use crate::{BlockStream, OpenFile, types::InodeAttr};

/// An open file as [`AsyncRead`] and [`AsyncSeek`]: for `tokio::io::copy`,
/// `AsyncBufReadExt`, decompressors, archives and whatever else takes a
/// reader. Open one with
/// [`CacheFileSystem::open_reader`](crate::CacheFileSystem::open_reader) or
/// [`OpenFile::reader`].
///
/// # One version per reader
///
/// The first read settles the version, by the rule of
/// [`OpenFile::read_stream`]: a stale answer before any byte is out starts
/// that read over on the refreshed version. Every read after that, wherever a
/// seek took the reader, comes from that same version. A worker finding it
/// stale later on fails the read, and every read after it: a reader never
/// moves on to another version, so it never hands out bytes of two as one
/// file. Open the file again to read the newer one.
///
/// Until the first read nothing is settled. Seeking from the end of the file
/// goes by the size of the version the file was opened at, and
/// [`OpenFileReader::attr`] reports that version.
pub struct OpenFileReader {
    /// The version being read: the one the first read settled on.
    file: OpenFile,
    /// Where the next read starts.
    pos: u64,
    /// Whether a piece was handed out: the version is settled from then on.
    settled: bool,
    range: Range,
    /// What is left of the piece being handed out.
    piece: Bytes,
    /// Why reading failed, once it did.
    failure: Option<String>,
}

/// How far the reader got with reading from `pos` to the end of the file.
enum Range {
    /// Nothing is being read; the next read opens a range where `pos` is.
    Closed,
    /// The first piece is being read, which settles the version.
    Starting(BoxFuture<'static, Result<(InodeAttr, Option<Bytes>, BlockStream)>>),
    /// Pieces are coming, all of the settled version.
    Open(BlockStream),
    /// The end of the file is reached; a seek opens the next range.
    Ended,
}

impl OpenFileReader {
    /// A reader of `file`, at its start.
    pub fn new(file: OpenFile) -> Self {
        Self {
            file,
            pos: 0,
            settled: false,
            range: Range::Closed,
            piece: Bytes::new(),
            failure: None,
        }
    }

    /// The attributes of the version being read: the inode, its ETag, size
    /// and block size.
    ///
    /// Until the first read these are the attributes the file was opened at;
    /// from then on those of the version the reader settled on, which may be
    /// a newer one.
    pub fn attr(&self) -> &InodeAttr {
        self.file.attr()
    }

    /// Where the next read starts.
    pub fn position(&self) -> u64 {
        self.pos
    }

    /// Hands `buf` as many bytes of `piece` as it takes, and moves past them.
    fn hand_out(&mut self, buf: &mut ReadBuf<'_>) {
        let n = self.piece.len().min(buf.remaining());
        buf.put_slice(&self.piece[..n]);
        self.piece.advance(n);
        self.pos += n as u64;
    }

    /// Reading failed for `error`: it stays failed, and nothing is read after that.
    fn fail(&mut self, error: Error) -> Poll<io::Result<()>> {
        self.failure = Some(error.to_string());
        self.range = Range::Ended;
        Poll::Ready(Err(io::Error::other(error)))
    }
}

impl fmt::Debug for OpenFileReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenFileReader")
            .field("attr", self.attr())
            .field("pos", &self.pos)
            .finish_non_exhaustive()
    }
}

impl AsyncRead for OpenFileReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(failure) = &this.failure {
            return Poll::Ready(Err(io::Error::other(failure.clone())));
        }
        loop {
            // A call with no room for a byte asks for nothing.
            if buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            if !this.piece.is_empty() {
                this.hand_out(buf);
                return Poll::Ready(Ok(()));
            }
            match &mut this.range {
                Range::Closed => {
                    let file = this.file.clone();
                    this.range = if this.settled {
                        // The version is settled: this range comes from it, come what may.
                        Range::Open(file.settled_stream(this.pos, u64::MAX))
                    } else {
                        let pos = this.pos;
                        Range::Starting(Box::pin(async move { file.stream(pos, u64::MAX).await }))
                    };
                }
                Range::Starting(starting) => {
                    let started = ready!(starting.as_mut().poll(cx));
                    this.range = match started {
                        Ok((version, piece, pieces)) => {
                            // A start-over went to a newer version: this
                            // reader reads that one from here on.
                            if version != *this.file.attr() {
                                this.file = this.file.on_version(version);
                            }
                            this.settled |= piece.is_some();
                            this.piece = piece.unwrap_or_default();
                            Range::Open(pieces)
                        }
                        Err(error) => return this.fail(error),
                    };
                }
                Range::Open(pieces) => match ready!(pieces.as_mut().poll_next(cx)) {
                    Some(Ok(piece)) => {
                        this.settled = true;
                        this.piece = piece;
                    }
                    Some(Err(error)) => return this.fail(error),
                    None => {
                        this.range = Range::Ended;
                        return Poll::Ready(Ok(()));
                    }
                },
                Range::Ended => return Poll::Ready(Ok(())),
            }
        }
    }
}

impl AsyncSeek for OpenFileReader {
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let this = self.get_mut();
        let (from, delta) = match position {
            SeekFrom::Start(offset) => (offset, 0),
            SeekFrom::Current(delta) => (this.pos, delta),
            SeekFrom::End(delta) => (this.file.attr().size, delta),
        };
        this.pos = from.checked_add_signed(delta).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "the place to seek to is before the start of the file",
            )
        })?;
        // Whatever was being read is dropped: the next read starts at the new place.
        this.range = Range::Closed;
        this.piece = Bytes::new();
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.get_mut().pos))
    }
}
