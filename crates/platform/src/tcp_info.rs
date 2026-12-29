use std::io;
use std::time::Duration;

/// Cumulative counters for one TCP socket. Missing fields and an uninitialised RTT are `None`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TcpInfo {
    pub sent_bytes: Option<u64>,
    pub retransmitted_bytes: Option<u64>,
    pub retransmitted_segments: Option<u64>,
    pub rtt: Option<Duration>,
}

#[cfg(any(target_os = "macos", target_os = "linux", target_os = "android"))]
pub fn tcp_info(socket: &impl std::os::fd::AsFd) -> io::Result<TcpInfo> {
    use std::os::fd::AsRawFd;

    #[cfg(target_os = "macos")]
    let (option, mut data, decode) = (libc::TCP_CONNECTION_INFO, [0u8; 112], decode::darwin);
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let (option, mut data, decode) = (libc::TCP_INFO, [0u8; 216], decode::linux);
    let mut len = data.len() as libc::socklen_t;
    // SAFETY: the descriptor is borrowed and the kernel may write at most `len` bytes to `data`.
    let rc = unsafe {
        libc::getsockopt(
            socket.as_fd().as_raw_fd(),
            libc::IPPROTO_TCP,
            option,
            data.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if rc != 0 {
        let err = io::Error::last_os_error();
        return Err(match err.raw_os_error() {
            Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP) => {
                io::Error::from(io::ErrorKind::Unsupported)
            }
            _ => err,
        });
    }
    decode(data.get(..len as usize).unwrap_or_default())
}

#[cfg(windows)]
pub fn tcp_info(socket: &impl std::os::windows::io::AsSocket) -> io::Result<TcpInfo> {
    use std::mem::offset_of;
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::{
        SIO_TCP_INFO, SOCKET_ERROR, TCP_INFO_v0, WSAEINVAL, WSAEOPNOTSUPP, WSAGetLastError,
        WSAIoctl,
    };

    const {
        assert!(offset_of!(TCP_INFO_v0, RttUs) == 20);
        assert!(offset_of!(TCP_INFO_v0, BytesOut) == 48);
        assert!(offset_of!(TCP_INFO_v0, BytesRetrans) == 68);
    }
    let version = 0u32;
    let mut data = [0u8; size_of::<TCP_INFO_v0>()];
    let mut len = 0;
    // SAFETY: the synchronous call borrows the socket and all three buffers for this call only.
    let rc = unsafe {
        WSAIoctl(
            socket.as_socket().as_raw_socket() as _,
            SIO_TCP_INFO,
            std::ptr::from_ref(&version).cast(),
            size_of::<u32>() as u32,
            data.as_mut_ptr().cast(),
            data.len() as u32,
            &mut len,
            std::ptr::null_mut(),
            None,
        )
    };
    if rc == SOCKET_ERROR {
        // SAFETY: WSAGetLastError has no preconditions and reads this thread's error.
        return Err(match unsafe { WSAGetLastError() } {
            WSAEINVAL | WSAEOPNOTSUPP => io::Error::from(io::ErrorKind::Unsupported),
            code => io::Error::from_raw_os_error(code),
        });
    }
    decode::windows(data.get(..len as usize).unwrap_or_default())
}

#[cfg(not(any(
    target_os = "macos",
    target_os = "linux",
    target_os = "android",
    windows
)))]
pub fn tcp_info<T: ?Sized>(_socket: &T) -> io::Result<TcpInfo> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

#[cfg(any(
    test,
    target_os = "macos",
    target_os = "linux",
    target_os = "android",
    windows
))]
mod decode {
    use super::{Duration, TcpInfo, io};

    fn word(data: &[u8], at: usize) -> Option<u64> {
        let bytes = data.get(at..at + 4)?.try_into().ok()?;
        Some(u64::from(u32::from_ne_bytes(bytes)))
    }

    fn wide(data: &[u8], at: usize) -> Option<u64> {
        Some(u64::from_ne_bytes(data.get(at..at + 8)?.try_into().ok()?))
    }

    fn rtt(data: &[u8], at: usize, duration: fn(u64) -> Duration) -> io::Result<Option<Duration>> {
        let value = word(data, at).ok_or(io::ErrorKind::InvalidData)?;
        Ok((value != 0).then(|| duration(value)))
    }

    #[cfg(any(test, target_os = "macos"))]
    pub(super) fn darwin(data: &[u8]) -> io::Result<TcpInfo> {
        // XNU netinet/tcp.h packs the TFO flags into one word at 52. libc 0.2.191 expands them.
        Ok(TcpInfo {
            rtt: rtt(data, 44, Duration::from_millis)?,
            sent_bytes: wide(data, 64),
            retransmitted_bytes: wide(data, 72),
            retransmitted_segments: wide(data, 104),
        })
    }

    #[cfg(any(test, target_os = "linux", target_os = "android"))]
    pub(super) fn linux(data: &[u8]) -> io::Result<TcpInfo> {
        // Linux UAPI tcp_info grew the byte counters after tcpi_total_retrans.
        Ok(TcpInfo {
            rtt: rtt(data, 68, Duration::from_micros)?,
            sent_bytes: wide(data, 200),
            retransmitted_bytes: wide(data, 208),
            retransmitted_segments: word(data, 100),
        })
    }

    #[cfg(any(test, windows))]
    pub(super) fn windows(data: &[u8]) -> io::Result<TcpInfo> {
        Ok(TcpInfo {
            rtt: rtt(data, 20, Duration::from_micros)?,
            sent_bytes: wide(data, 48),
            retransmitted_bytes: word(data, 68),
            retransmitted_segments: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::decode::{darwin, linux, windows};
    use super::*;

    #[test]
    fn darwin_packed_tfo_word_precedes_wide_counters() {
        let mut data = [0xff; 112];
        data[44..48].copy_from_slice(&27u32.to_ne_bytes());
        data[64..72].copy_from_slice(&8_000_000_000u64.to_ne_bytes());
        data[72..80].copy_from_slice(&9_876u64.to_ne_bytes());
        data[104..112].copy_from_slice(&7u64.to_ne_bytes());
        assert_eq!(
            darwin(&data).unwrap(),
            TcpInfo {
                rtt: Some(Duration::from_millis(27)),
                sent_bytes: Some(8_000_000_000),
                retransmitted_bytes: Some(9_876),
                retransmitted_segments: Some(7),
            }
        );
        let old = darwin(&data[..104]).unwrap();
        assert_eq!(old.retransmitted_bytes, Some(9_876));
        assert_eq!(old.retransmitted_segments, None);
    }

    #[test]
    fn linux_checks_the_end_of_each_field_independently() {
        let mut data = [0; 216];
        data[68..72].copy_from_slice(&28_007u32.to_ne_bytes());
        data[100..104].copy_from_slice(&11u32.to_ne_bytes());
        data[200..208].copy_from_slice(&16_777_216_000u64.to_ne_bytes());
        data[208..216].copy_from_slice(&13_672u64.to_ne_bytes());
        for end in 0..=data.len() {
            let result = linux(&data[..end]);
            if end < 72 {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
                continue;
            }
            let info = result.unwrap();
            assert_eq!(info.rtt, Some(Duration::from_micros(28_007)));
            assert_eq!(info.retransmitted_segments, (end >= 104).then_some(11));
            assert_eq!(info.sent_bytes, (end >= 208).then_some(16_777_216_000));
            assert_eq!(info.retransmitted_bytes, (end >= 216).then_some(13_672));
        }
    }

    #[test]
    fn windows_counts_retransmitted_bytes_in_one_dword() {
        let mut data = [0xff; 88];
        data[20..24].copy_from_slice(&7_105u32.to_ne_bytes());
        data[48..56].copy_from_slice(&8_192_000_000u64.to_ne_bytes());
        data[68..72].copy_from_slice(&4_000_000_000u32.to_ne_bytes());
        let info = windows(&data).unwrap();
        assert_eq!(info.sent_bytes, Some(8_192_000_000));
        assert_eq!(info.rtt, Some(Duration::from_micros(7_105)));
        assert_eq!(info.retransmitted_bytes, Some(4_000_000_000));
        assert_eq!(info.retransmitted_segments, None);
        assert_eq!(windows(&data[..71]).unwrap().retransmitted_bytes, None);
    }

    #[test]
    fn shorter_platform_replies_do_not_fill_missing_bytes_with_zero() {
        let data = [0; 112];
        for (decode, rtt_end, sent_end, retrans_end) in [
            (darwin as fn(&[u8]) -> io::Result<TcpInfo>, 48, 72, 80),
            (windows, 24, 56, 72),
        ] {
            for end in 0..=data.len() {
                let reply = decode(&data[..end]);
                if end < rtt_end {
                    assert_eq!(reply.unwrap_err().kind(), io::ErrorKind::InvalidData);
                    continue;
                }
                let info = reply.unwrap();
                assert_eq!(info.rtt, None);
                assert_eq!(info.sent_bytes, (end >= sent_end).then_some(0));
                assert_eq!(info.retransmitted_bytes, (end >= retrans_end).then_some(0));
            }
        }
    }

    #[test]
    fn uninitialized_rtt_does_not_hide_valid_zero_counters() {
        let data = [0; 216];
        for decode in [darwin, linux, windows] {
            assert!(decode(&[]).is_err());
            let info = decode(&data).unwrap();
            assert_eq!(info.rtt, None);
            assert_eq!(info.sent_bytes, Some(0));
            assert_eq!(info.retransmitted_bytes, Some(0));
        }
    }

    #[cfg(any(
        target_os = "macos",
        target_os = "linux",
        target_os = "android",
        windows
    ))]
    #[tokio::test]
    async fn local_payload_advances_only_the_sending_socket() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (mut sender, mut peer) = concord_test_support::tcp_pair().await;
        let before = tcp_info(&sender).unwrap();
        let other = tcp_info(&peer).unwrap();
        let mut bytes = [0; 8192];
        sender.write_all(&bytes).await.unwrap();
        peer.read_exact(&mut bytes).await.unwrap();
        let sender = sender.into_std().unwrap();
        let after = tcp_info(&sender).unwrap();
        let received = tcp_info(&peer).unwrap();
        assert_eq!(received.sent_bytes, other.sent_bytes);
        match (before.sent_bytes, after.sent_bytes) {
            (Some(first), Some(last)) => {
                assert!(last >= first + bytes.len() as u64);
                assert!(after.retransmitted_bytes.is_some());
            }
            #[cfg(any(target_os = "linux", target_os = "android"))]
            (None, None) => assert!(after.retransmitted_segments.is_some()),
            _ => panic!("missing TCP send counters: {before:?} -> {after:?}"),
        }
    }

    #[cfg(any(target_os = "macos", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_file_cannot_supply_a_zero_sample() {
        let file = std::fs::File::open("/dev/null").unwrap();
        assert!(tcp_info(&file).is_err());
    }
}
