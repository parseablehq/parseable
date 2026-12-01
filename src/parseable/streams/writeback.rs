use std::{fs::File, io::BufWriter};

/// Bytes gathered before one `write(2)` to the Parquet part file. The Parquet
/// writer hands over pages through its own small buffer, so without this each
/// 8 KiB of a part file costs a system call.
const OUTPUT_BUFFER_BYTES: usize = 256 * 1024;

/// Bytes of written output after which the kernel is asked to start writing
/// them back, so a part file does not sit entirely in dirty page cache until
/// it is synced.
#[cfg(target_os = "linux")]
const WRITEBACK_HINT_BYTES: i64 = 32 << 20;

/// Buffered Parquet part file. Buffered bytes reach the file on `flush`, when
/// the writeback hint is due, and when the value is dropped. A caller that
/// must know the bytes were written calls `flush`, since drop cannot report a
/// failure.
pub(super) struct Output {
    file: BufWriter<File>,
    #[cfg(target_os = "linux")]
    written: i64,
    #[cfg(target_os = "linux")]
    hinted: i64,
    #[cfg(target_os = "linux")]
    enabled: bool,
}

impl From<File> for Output {
    fn from(file: File) -> Self {
        Self {
            file: BufWriter::with_capacity(OUTPUT_BUFFER_BYTES, file),
            #[cfg(target_os = "linux")]
            written: 0,
            #[cfg(target_os = "linux")]
            hinted: 0,
            #[cfg(target_os = "linux")]
            enabled: true,
        }
    }
}

impl std::io::Write for Output {
    #[cfg(target_os = "linux")]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        use std::os::fd::AsRawFd;
        let n = self.file.write(buf)?;
        self.written += n as i64;
        let pending = self.written - self.hinted;
        if self.enabled && pending >= WRITEBACK_HINT_BYTES {
            // The hint covers bytes the file already has, so the buffered
            // tail of the range is written first.
            self.file.flush()?;
            // SAFETY: the borrowed file owns this fd throughout the call.
            let rc = unsafe {
                libc::sync_file_range(
                    self.file.get_ref().as_raw_fd(),
                    self.hinted,
                    pending,
                    libc::SYNC_FILE_RANGE_WRITE,
                )
            };
            self.enabled = rc == 0;
            self.hinted = self.written;
        }
        Ok(n)
    }

    #[cfg(not(target_os = "linux"))]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.file.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use arrow_array::{RecordBatch, UInt32Array};
    use parquet::arrow::ArrowWriter;
    use std::io::Write;

    #[test]
    fn hints_preserve_bytes_and_parquet_encoding() {
        let dir = temp_dir::TempDir::new().unwrap();
        let path = dir.path().join("hinted");
        let mut output = Output::from(std::fs::File::create(&path).unwrap());
        let large = vec![37; (32 << 20) + 11];
        output.write_all(b"abc").unwrap();
        assert_eq!(output.hinted, 0);
        output.write_all(&large).unwrap();
        assert_eq!(output.hinted, (large.len() + 3) as i64);
        output.write_all(b"x").unwrap();
        output.flush().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(&bytes[..3], b"abc");
        assert_eq!(&bytes[3..bytes.len() - 1], large);
        assert_eq!(bytes.last(), Some(&b'x'));

        let batch = RecordBatch::try_from_iter([(
            "v",
            std::sync::Arc::new(UInt32Array::from(vec![2, 5, 8])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        fn encode(w: impl Write + Send, batch: &RecordBatch) {
            let mut writer = ArrowWriter::try_new(w, batch.schema(), None).unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
        }
        let mut expected = Vec::new();
        encode(&mut expected, &batch);
        encode(Output::from(std::fs::File::create(&path).unwrap()), &batch);
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn small_writes_are_buffered_until_flush_or_drop() {
        let dir = temp_dir::TempDir::new().unwrap();
        let path = dir.path().join("buffered");
        let mut output = Output::from(std::fs::File::create(&path).unwrap());
        // Many small writes stay in the buffer: nothing reaches the file.
        for _ in 0..1000 {
            output.write_all(b"0123456789").unwrap();
        }
        assert_eq!(output.written, 10_000);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
        output.flush().unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 10_000);

        // More than one buffer of small writes spills in buffer-sized writes,
        // and the tail reaches the file when the output is dropped.
        let chunk = [7u8; 1000];
        for _ in 0..600 {
            output.write_all(&chunk).unwrap();
        }
        let on_disk = std::fs::metadata(&path).unwrap().len();
        assert!(on_disk > 10_000 && on_disk < 610_000, "{on_disk}");
        assert_eq!((on_disk - 10_000) % 1000, 0);
        drop(output);
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.len(), 610_000);
        assert!(bytes[10_000..].iter().all(|byte| *byte == 7));
    }

    #[test]
    fn hint_is_issued_once_buffered_writes_reach_the_threshold() {
        let dir = temp_dir::TempDir::new().unwrap();
        let path = dir.path().join("hint-small-writes");
        let mut output = Output::from(std::fs::File::create(&path).unwrap());
        let chunk = vec![3u8; 100_000];
        let mut written = 0i64;
        while written + (chunk.len() as i64) < WRITEBACK_HINT_BYTES {
            output.write_all(&chunk).unwrap();
            written += chunk.len() as i64;
        }
        assert_eq!(output.hinted, 0);
        output.write_all(&chunk).unwrap();
        written += chunk.len() as i64;
        // The hint flushed the buffer first: every byte it covers is in the file.
        assert_eq!(output.hinted, written);
        assert_eq!(std::fs::metadata(&path).unwrap().len() as i64, written);
    }
}
