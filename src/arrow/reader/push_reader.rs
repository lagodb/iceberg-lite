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

//! Synchronous record batch reader driven by parquet's `ParquetPushDecoder`.

use arrow_array::RecordBatch;
use parquet::DecodeResult;
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::errors::Result as ParquetResult;

use super::ArrowFileReader;

/// Synchronous counterpart of parquet's `ParquetRecordBatchStream`, through
/// which upstream iceberg-rust reads data files.
///
/// The decoder names the byte ranges each row group needs, and this reader
/// fetches them with [`ArrowFileReader::get_byte_ranges`] and pushes them
/// back. Page headers are therefore parsed from the fetched buffers rather
/// than read from storage, and a row filter's decoded columns are shared with
/// the projection through the decoder's predicate cache.
pub(crate) struct ParquetPushReader {
    decoder: ParquetPushDecoder,
    /// Released once decoding finishes or fails.
    file: Option<ArrowFileReader>,
}

impl ParquetPushReader {
    pub(crate) fn try_new(
        builder: ParquetPushDecoderBuilder,
        file: ArrowFileReader,
    ) -> ParquetResult<Self> {
        Ok(Self {
            decoder: builder.build()?,
            file: Some(file),
        })
    }

    fn next_batch(&mut self) -> ParquetResult<Option<RecordBatch>> {
        let Some(file) = &self.file else {
            return Ok(None);
        };
        loop {
            match self.decoder.try_decode()? {
                DecodeResult::NeedsData(ranges) => {
                    let data = file.get_byte_ranges(&ranges)?;
                    self.decoder.push_ranges(ranges, data)?;
                }
                DecodeResult::Data(batch) => return Ok(Some(batch)),
                DecodeResult::Finished => return Ok(None),
            }
        }
    }
}

impl Iterator for ParquetPushReader {
    type Item = ParquetResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.next_batch().transpose();
        if !matches!(next, Some(Ok(_))) {
            // As `ParquetRecordBatchStream` does, end after the last batch or
            // the first error.
            self.file = None;
        }
        next
    }
}
