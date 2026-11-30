#[cfg(not(target_os = "linux"))]
pub(super) type Output = std::fs::File;

#[cfg(target_os = "linux")]
pub(super) struct Output {
    file: std::fs::File,
    written: i64,
    hinted: i64,
    enabled: bool,
}

#[cfg(target_os = "linux")]
impl From<std::fs::File> for Output {
    fn from(file: std::fs::File) -> Self {
        Self {
            file,
            written: 0,
            hinted: 0,
            enabled: true,
        }
    }
}

#[cfg(target_os = "linux")]
impl std::io::Write for Output {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        use std::os::fd::AsRawFd;
        let n = self.file.write(buf)?;
        self.written += n as i64;
        let pending = self.written - self.hinted;
        if self.enabled && pending >= 32 << 20 {
            // SAFETY: the borrowed file owns this fd throughout the call.
            let rc = unsafe {
                libc::sync_file_range(
                    self.file.as_raw_fd(),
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
}
