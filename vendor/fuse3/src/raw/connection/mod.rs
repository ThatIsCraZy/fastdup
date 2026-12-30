use std::io;

#[cfg(all(not(feature = "tokio-runtime"), feature = "async-io-runtime"))]
pub use async_io::FuseConnection;
#[cfg(all(not(feature = "async-io-runtime"), feature = "tokio-runtime"))]
pub use tokio::FuseConnection;

#[cfg(feature = "async-io-runtime")]
mod async_io;
#[cfg(feature = "tokio-runtime")]
mod tokio;

pub(crate) type CompleteIoResult<T, U> = (T, io::Result<U>);

/// Read the fixed FUSE header and the request body in one syscall. Body
/// buffers return to the pool at their actual length; the next read can
/// always use the full allocation, even after a short request or an error.
fn read_request(
    fd: std::os::fd::BorrowedFd<'_>,
    header: &mut [u8],
    body: &mut Vec<u8>,
) -> io::Result<usize> {
    use std::os::fd::AsRawFd;

    body.clear();
    let spare = body.spare_capacity_mut();
    let iov = [
        libc::iovec {
            iov_base: header.as_mut_ptr().cast(),
            iov_len: header.len(),
        },
        libc::iovec {
            iov_base: spare.as_mut_ptr().cast(),
            iov_len: spare.len(),
        },
    ];
    // SAFETY: fd is borrowed for this synchronous syscall. Both disjoint
    // allocations are exclusively borrowed and writable for their iov_len.
    // readv fills the header before writing into the body's spare capacity.
    let count = unsafe { libc::readv(fd.as_raw_fd(), iov.as_ptr(), 2) };
    if count < 0 {
        return Err(io::Error::last_os_error());
    }
    let count = count as usize;
    let initialized = count.saturating_sub(header.len());
    assert!(initialized <= spare.len());
    // SAFETY: only the prefix initialized by this readv becomes visible.
    // A short header, EOF or error exposes no bytes from the previous request.
    unsafe { body.set_len(initialized) };
    Ok(count)
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixDatagram;

    use super::read_request;

    #[test]
    fn readv_reuses_full_capacity_but_exposes_only_this_request() {
        let (tx, rx) = UnixDatagram::pair().unwrap();
        rx.set_nonblocking(true).unwrap();
        let mut header = [0; 4];
        let mut body = Vec::with_capacity(64);
        let allocation = body.as_ptr();
        for n in [68, 8, 3, 0, 4, 68] {
            let frame = vec![n as u8; n];
            tx.send(&frame).unwrap();
            assert_eq!(read_request(rx.as_fd(), &mut header, &mut body).unwrap(), n);
            assert_eq!(&header[..n.min(4)], &frame[..n.min(4)]);
            assert_eq!(&body, &frame[n.min(4)..]);
            assert_eq!(body.as_ptr(), allocation);
        }
        let error = read_request(rx.as_fd(), &mut header, &mut body).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        assert!(body.is_empty());
    }
}
