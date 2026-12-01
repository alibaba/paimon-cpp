/*
 * Copyright 2024-present Alibaba Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "paimon/predicate/predicate.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/utils/range.h"
#include "paimon/utils/roaring_bitmap32.h"
namespace paimon {
/// The batch reader for a single file supports returning the line number of the last batch read for
/// deletion vector judgment.
class PAIMON_EXPORT FileBatchReader : public BatchReader {
 public:
    /// @return The schema of the file.
    virtual Result<std::unique_ptr<::ArrowSchema>> GetFileSchema() const = 0;

    /// Resets the read schema and predicate.
    ///
    /// If `SetReadSchema()` is not called, `NextBatch()` will return data with the file schema.
    /// After resetting the read schema, `NextBatch()` will read data starting from the first row.
    ///
    /// @param read_schema The schema to set for reading.
    /// @param predicate The predicate to apply for filtering data.
    /// @param selection_bitmap The bitmap to apply for filtering data.
    /// @return The status of the operation.
    virtual Status SetReadSchema(::ArrowSchema* read_schema,
                                 const std::shared_ptr<Predicate>& predicate,
                                 const std::optional<RoaringBitmap32>& selection_bitmap) = 0;
    using BatchReader::NextBatch;
    using BatchReader::NextBatchWithBitmap;

    /// Get the file-level row ID for a given batch-relative row index
    /// in the previously read batch.
    ///
    /// @param batch_row_id  Zero-based index within the current batch.
    /// @return The corresponding file-level row ID, or Status::Invalid
    ///         if no batch has been read yet, the last batch was EOF,
    ///         or batch_row_id is out of range.
    virtual Result<uint64_t> GetPreviousBatchFileRowId(uint64_t batch_row_id) const = 0;

    /// Get the number of rows in the file.
    virtual Result<uint64_t> GetNumberOfRows() const = 0;

    /// Get whether or not support read precisely while bitmap pushed down.
    virtual bool SupportPreciseBitmapSelection() const = 0;
};

/// Optional statistics filtering interface for an open file reader.
class PAIMON_EXPORT RowGroupFilter {
 public:
    virtual ~RowGroupFilter();

    /// Uses metadata to find sorted, disjoint, inclusive file-local candidate ranges without
    /// configuring the reader or reading column data. The predicate uses physical column names.
    /// The expected row count comes from the file manifest. An empty vector means no rows can
    /// match, and nullopt means no narrower selection is available. The caller must still
    /// evaluate the predicate on candidate rows.
    virtual Result<std::optional<std::vector<Range>>> GetRowGroupCandidateRanges(
        int64_t expected_row_count, const std::shared_ptr<Predicate>& predicate) const = 0;
};

}  // namespace paimon
