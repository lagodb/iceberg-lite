// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Synchronous Parquet file reader that adapts an Iceberg `FileRead` to
//! parquet's `ChunkReader` and to the byte ranges a `ParquetPushDecoder`
//! requests.

use std::io::{self, Read};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::reader::{ChunkReader, Length};

use super::ParquetReadOptions;
use crate::io::{FileMetadata, FileRead};

/// ArrowFileReader is a wrapper around a FileRead that serves parquet's
/// footer, page index and bloom filter reads through `ChunkReader`, and
/// row-group data through [`Self::get_byte_ranges`].
pub struct ArrowFileReader {
    meta: FileMetadata,
    parquet_read_options: ParquetReadOptions,
    /// Shared with the cursors `get_read` hands out, which outlive the call.
    r: Arc<dyn FileRead>,
}

impl ArrowFileReader {
    /// Create a new ArrowFileReader
    pub fn new(meta: FileMetadata, r: Box<dyn FileRead>) -> Self {
        Self {
            meta,
            parquet_read_options: ParquetReadOptions::default(),
            r: Arc::from(r),
        }
    }

    /// Configure all Parquet read options.
    pub(crate) fn with_parquet_read_options(
        mut self,
        options: ParquetReadOptions,
    ) -> Self {
        self.parquet_read_options = options;
        self
    }

    /// Fetch the byte ranges a `ParquetPushDecoder` requests: the synchronous
    /// counterpart of upstream's `AsyncFileReader::get_byte_ranges`.
    ///
    /// Nearby ranges are merged into one storage read, then sliced back into
    /// the requested ranges without copying. The decoder must get the exact
    /// ranges it asked for, because it releases its buffers by exact range.
    pub(crate) fn get_byte_ranges(
        &self,
        ranges: &[Range<u64>],
    ) -> ParquetResult<Vec<Bytes>> {
        let fetch_ranges =
            merge_ranges(ranges, self.parquet_read_options.range_coalesce_bytes);
        let fetched = fetch_ranges
            .iter()
            .map(|range| self.read(range.clone()))
            .collect::<ParquetResult<Vec<_>>>()?;

        Ok(ranges
            .iter()
            .map(|range| {
                let idx =
                    fetch_ranges.partition_point(|v| v.start <= range.start) - 1;
                let fetch_range = &fetch_ranges[idx];
                let fetch_bytes = &fetched[idx];
                let start = (range.start - fetch_range.start) as usize;
                let end = (range.end - fetch_range.start) as usize;
                fetch_bytes.slice(start..end.min(fetch_bytes.len()))
            })
            .collect())
    }

    fn read(&self, range: Range<u64>) -> ParquetResult<Bytes> {
        self.r
            .read_range(range)
            .map_err(|err| ParquetError::External(Box::new(err)))
    }
}

impl Length for ArrowFileReader {
    fn len(&self) -> u64 {
        self.meta.size
    }
}

impl ChunkReader for ArrowFileReader {
    type T = ArrowFileCursor;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.meta.size {
            return Err(ParquetError::EOF(format!(
                "read offset {start} exceeds file size {}",
                self.meta.size
            )));
        }
        Ok(ArrowFileCursor {
            r: Arc::clone(&self.r),
            position: start,
            end: self.meta.size,
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        self.read(start..start + length as u64)
    }
}

/// Sequential view of an [`ArrowFileReader`] returned by `get_read`.
///
/// Data pages are decoded from the buffers [`ArrowFileReader::get_byte_ranges`]
/// fetches, so the only `get_read` caller left is the fixed-size footer read.
/// Each `read` therefore maps to one range read and keeps no buffer.
pub struct ArrowFileCursor {
    r: Arc<dyn FileRead>,
    position: u64,
    end: u64,
}

impl Read for ArrowFileCursor {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let len = (buf.len() as u64).min(self.end - self.position);
        if len == 0 {
            return Ok(0);
        }
        let bytes = self
            .r
            .read_range(self.position..self.position + len)
            .map_err(io::Error::other)?;
        buf[..bytes.len()].copy_from_slice(&bytes);
        self.position += bytes.len() as u64;
        Ok(bytes.len())
    }
}

/// Merge overlapping or nearby byte ranges, combining ranges with gaps <= `coalesce` bytes.
/// Adapted from object_store's `merge_ranges` in `util.rs`.
fn merge_ranges(ranges: &[Range<u64>], coalesce: u64) -> Vec<Range<u64>> {
    if ranges.is_empty() {
        return vec![];
    }

    let mut ranges = ranges.to_vec();
    ranges.sort_unstable_by_key(|r| r.start);

    let mut merged = Vec::with_capacity(ranges.len());
    let mut start_idx = 0;
    let mut end_idx = 1;

    while start_idx != ranges.len() {
        let mut range_end = ranges[start_idx].end;

        while end_idx != ranges.len()
            && ranges[end_idx]
                .start
                .checked_sub(range_end)
                .map(|delta| delta <= coalesce)
                .unwrap_or(true)
        {
            range_end = range_end.max(ranges[end_idx].end);
            end_idx += 1;
        }

        merged.push(ranges[start_idx].start..range_end);
        start_idx = end_idx;
        end_idx += 1;
    }

    merged
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::ops::Range;

    use bytes::Bytes;
    use parquet::file::reader::ChunkReader;

    use super::{ArrowFileReader, ParquetReadOptions, merge_ranges};
    use crate::io::{FileMetadata, FileRead};

    #[test]
    fn test_merge_ranges_empty() {
        assert_eq!(merge_ranges(&[], 1024), Vec::<Range<u64>>::new());
    }

    #[test]
    fn test_merge_ranges_no_coalesce() {
        // Ranges far apart should not be merged
        let ranges = vec![0..100, 1_000_000..1_000_100];
        let merged = merge_ranges(&ranges, 1024);
        assert_eq!(merged, vec![0..100, 1_000_000..1_000_100]);
    }

    #[test]
    fn test_merge_ranges_coalesce() {
        // Ranges within the gap threshold should be merged
        let ranges = vec![0..100, 200..300, 500..600];
        let merged = merge_ranges(&ranges, 1024);
        assert_eq!(merged, vec![0..600]);
    }

    #[test]
    fn test_merge_ranges_overlapping() {
        let ranges = vec![0..200, 100..300];
        let merged = merge_ranges(&ranges, 0);
        assert_eq!(merged, vec![0..300]);
    }

    #[test]
    fn test_merge_ranges_unsorted() {
        let ranges = vec![500..600, 0..100, 200..300];
        let merged = merge_ranges(&ranges, 1024);
        assert_eq!(merged, vec![0..600]);
    }

    /// Mock FileRead backed by a flat byte buffer.
    struct MockFileRead {
        data: Bytes,
    }

    impl MockFileRead {
        fn new(size: usize) -> Self {
            // Fill with sequential byte values so slices are verifiable.
            let data: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();
            Self {
                data: Bytes::from(data),
            }
        }
    }

    impl FileRead for MockFileRead {
        fn read_range(&self, range: Range<u64>) -> crate::Result<Bytes> {
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }

        fn read_all(&self) -> crate::Result<Bytes> {
            Ok(self.data.clone())
        }
    }

    fn mock_reader(
        size: usize,
        range_coalesce_bytes: u64,
    ) -> (ArrowFileReader, Bytes) {
        let mock = MockFileRead::new(size);
        let data = mock.data.clone();
        let reader =
            ArrowFileReader::new(FileMetadata { size: size as u64 }, Box::new(mock))
                .with_parquet_read_options(ParquetReadOptions {
                    range_coalesce_bytes,
                    ..ParquetReadOptions::default()
                });
        (reader, data)
    }

    #[test]
    fn test_get_byte_ranges_no_coalesce() {
        let (reader, data) = mock_reader(2048, 0);

        let result = reader.get_byte_ranges(&[0..100, 1500..1600]).unwrap();

        assert_eq!(result, vec![data.slice(0..100), data.slice(1500..1600)]);
    }

    #[test]
    fn test_get_byte_ranges_with_coalesce() {
        let (reader, data) = mock_reader(1024, 1024);

        // All ranges within coalesce threshold — should merge into one fetch.
        let result = reader
            .get_byte_ranges(&[0..100, 200..300, 500..600])
            .unwrap();

        assert_eq!(
            result,
            vec![
                data.slice(0..100),
                data.slice(200..300),
                data.slice(500..600)
            ]
        );
    }

    #[test]
    fn test_get_byte_ranges_unsorted_request_order() {
        let (reader, data) = mock_reader(2048, 1024);

        // The decoder's request order is kept even though fetches are sorted.
        let result = reader.get_byte_ranges(&[1500..1600, 0..100]).unwrap();

        assert_eq!(result, vec![data.slice(1500..1600), data.slice(0..100)]);
    }

    #[test]
    fn test_get_byte_ranges_empty() {
        let (reader, _) = mock_reader(1024, 1024);

        assert!(reader.get_byte_ranges(&[]).unwrap().is_empty());
    }

    #[test]
    fn test_get_read_reads_to_end_of_file() {
        let (reader, data) = mock_reader(64, 0);

        let mut tail = Vec::new();
        reader.get_read(56).unwrap().read_to_end(&mut tail).unwrap();

        assert_eq!(tail, data.slice(56..64));
        assert!(reader.get_read(65).is_err());
    }
}
