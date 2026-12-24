use super::*;

struct InterruptedThenFailed(u8);

impl Read for InterruptedThenFailed {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.0 += 1;
        match self.0 {
            1 => Err(std::io::ErrorKind::Interrupted.into()),
            2 => {
                buffer[..6].copy_from_slice(b"prefix");
                Ok(6)
            }
            3 => Err(std::io::Error::other("output read failed")),
            _ => panic!("an unexpected error must end capture"),
        }
    }
}

#[test]
fn unexpected_output_read_errors_follow_the_captured_prefix() {
    for pty in [false, true] {
        let (sender, received) = mpsc::sync_channel(2);
        read_chunks(Box::new(InterruptedThenFailed(0)), sender, pty);
        let mut chunks = received.into_iter();
        assert_eq!(chunks.next().unwrap().unwrap().1, b"prefix");
        assert_eq!(
            chunks.next().unwrap().unwrap_err().to_string(),
            "output read failed"
        );
        assert!(chunks.next().is_none());
    }
}

#[cfg(unix)]
#[test]
fn only_a_pty_treats_eio_as_end_of_output() {
    struct Eio;
    impl Read for Eio {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::from_raw_os_error(libc::EIO))
        }
    }
    for pty in [false, true] {
        let (sender, received) = mpsc::sync_channel(1);
        read_chunks(Box::new(Eio), sender, pty);
        let chunks: Vec<_> = received.into_iter().collect();
        if pty {
            assert!(chunks.is_empty());
        } else {
            assert_eq!(chunks.len(), 1);
            assert_eq!(
                chunks[0].as_ref().unwrap_err().raw_os_error(),
                Some(libc::EIO)
            );
        }
    }
}
