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

#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "paimon/common/data/blob_view_struct.h"
#include "paimon/common/reader/data_evolution_file_reader.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/operation/abstract_split_read.h"
#include "paimon/read_context.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace arrow {
class Schema;
}

namespace paimon {
class DataFilePathFactory;
class DataSplit;
class Executor;
class FileBatchReader;
class FileStorePathFactory;
class InternalReadContext;
class MemoryPool;
class Predicate;
class BinaryRow;
struct DeletionFile;

/// If the class name below is enclosed in parentheses, it might be present in the read path;
/// otherwise, it must be present in the read path.
///
/// Readers Overview: (ConcatBatchReader across
/// splits)->(BlobViewResolvingBatchReader)->(CompleteIndexScoreBatchReader)->
/// CompleteRowKindBatchReader->(PredicateBatchReader)
/// ->ConcatBatchReader across files->DataEvolutionFileReader
/// ->(ConcatBatchReader across blob files | BlobFallbackBatchReader across blob sequence layers)
/// ->FieldMappingReader->(CompleteRowTrackingFieldsBatchReader)->(ShreddingFileReader)
/// ->(MapSharedShreddingFileReader)
/// ->(DelegatingPrefetchReader)->(PrefetchFileBatchReader)->FormatReader
///
///
/// A union `SplitRead` that merges columns from multiple inner files.
/// Aligned Parquet files use a shared row-ID selection from row-group statistics,
/// preserving positional alignment during the merge.
class DataEvolutionSplitRead : public AbstractSplitRead {
 public:
    DataEvolutionSplitRead(const std::shared_ptr<FileStorePathFactory>& path_factory,
                           const std::shared_ptr<InternalReadContext>& context,
                           const std::shared_ptr<MemoryPool>& memory_pool,
                           const std::shared_ptr<Executor>& executor);

    Result<std::unique_ptr<BatchReader>> CreateReader(const std::shared_ptr<Split>& split) override;

    Result<bool> Match(const std::shared_ptr<Split>& split, bool force_keep_delete) const override;

    Result<std::unique_ptr<FileBatchReader>> ApplyIndexAndDvReaderIfNeeded(
        std::unique_ptr<FileBatchReader>&& file_reader, const std::shared_ptr<DataFileMeta>& file,
        const std::shared_ptr<arrow::Schema>& data_schema,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate, DeletionVector::Factory dv_factory,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory) const override;

 private:
    /// Files for partial field.
    class FieldBunch {
     public:
        virtual ~FieldBunch() = default;
        virtual int64_t RowCount() const = 0;
        virtual const std::vector<std::shared_ptr<DataFileMeta>>& Files() const = 0;
    };

    class DataBunch : public FieldBunch {
     public:
        explicit DataBunch(const std::shared_ptr<DataFileMeta>& data_file)
            : data_files_({data_file}) {}
        int64_t RowCount() const override {
            return data_files_[0]->row_count;
        }
        const std::vector<std::shared_ptr<DataFileMeta>>& Files() const override {
            return data_files_;
        }

     private:
        std::vector<std::shared_ptr<DataFileMeta>> data_files_;
    };

    /// All blob files of one blob field in a merge group. Unlike data files, every file is kept
    /// (aligned with Java's BlobFileBunch): files whose max sequence numbers differ form layers
    /// of a data-evolution partial update, where newer layers record untouched rows as
    /// placeholder entries and reading falls back row by row to older layers.
    /// Files must be added ordered by first row id ascending (then max sequence number
    /// descending), as produced by MergeRangesAndSort.
    class BlobBunch : public FieldBunch {
     public:
        explicit BlobBunch(int64_t expected_row_count, bool has_row_ids_selection)
            : expected_row_count_(expected_row_count),
              has_row_ids_selection_(has_row_ids_selection) {}
        /// Number of distinct row ids covered by the added files. Without a row-ids selection
        /// the covered range is contiguous (enforced by Add) and matches the data files.
        int64_t RowCount() const override;
        const std::vector<std::shared_ptr<DataFileMeta>>& Files() const override {
            return files_;
        }
        Status Add(const std::shared_ptr<DataFileMeta>& file);
        /// True when every file shares one max sequence number, so the files are read
        /// sequentially without the fallback merge. A lone layer is expected to hold no
        /// placeholder entries; if one does (a user value equal to the placeholder sentinel
        /// written by a blob-only first write), the strict blob reader rejects the read, since
        /// no older layer exists to resolve it.
        bool SequentialReadOptimize() const {
            return sequence_group_end_.size() <= 1;
        }

     private:
        int64_t expected_row_count_ = -1;
        bool has_row_ids_selection_ = false;
        int64_t union_first_row_id_ = std::numeric_limits<int64_t>::max();
        /// Exclusive end of the union row id range covered so far.
        int64_t union_end_row_id_ = std::numeric_limits<int64_t>::min();
        /// Per max sequence number: exclusive end of the last added range, to reject
        /// overlapping files within one layer.
        std::map<int64_t, int64_t> sequence_group_end_;
        std::vector<Range> ranges_;
        std::vector<std::shared_ptr<DataFileMeta>> files_;
    };

    using OpenedFileReaders =
        std::unordered_map<const DataFileMeta*, Result<std::unique_ptr<FileBatchReader>>>;

 private:
    Result<std::unique_ptr<BatchReader>> InnerCreateReader(
        const std::shared_ptr<DataSplit>& data_split,
        const std::optional<std::vector<Range>>& row_ranges, bool preserve_index_score_order) const;

    /// Returns inclusive candidate row-ID ranges from the newest copy of each field.
    /// nullopt keeps the original selection. An empty vector skips the group.
    Result<std::optional<std::vector<Range>>> SelectMergedGroupRows(
        const std::vector<std::shared_ptr<DataFileMeta>>& files,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        OpenedFileReaders* opened_readers) const;

    static Result<std::vector<std::shared_ptr<DataEvolutionSplitRead::FieldBunch>>>
    SplitFieldBunches(const std::vector<std::shared_ptr<DataFileMeta>>& need_merge_files,
                      const std::function<Result<int32_t>(const std::shared_ptr<DataFileMeta>&)>&
                          blob_field_to_field_id,
                      bool has_row_ranges_selection);
    static Result<std::vector<std::vector<std::shared_ptr<DataFileMeta>>>> MergeRangesAndSort(
        std::vector<std::shared_ptr<DataFileMeta>>&& files);

    static bool HasIndexScoreField(const std::shared_ptr<arrow::Schema>& read_schema);

    static std::vector<std::string> HasBlobViewField(
        const CoreOptions& options, const std::shared_ptr<arrow::Schema>& read_schema);

    static Result<std::unordered_set<BlobViewStruct>> ExtractBlobViewStructs(BatchReader* reader);

    Result<std::unique_ptr<BatchReader>> CreateBlobViewReader(
        const std::shared_ptr<DataSplit>& data_split,
        const std::vector<std::string>& read_blob_view_fields) const;

    Result<std::unique_ptr<BatchReader>> WrapWithBlobViewResolverIfNeeded(
        const std::shared_ptr<DataSplit>& data_split,
        std::unique_ptr<BatchReader>&& inner_reader) const;

 private:
    Result<std::unique_ptr<DataEvolutionFileReader>> CreateUnionReader(
        const BinaryRow& partition,
        const std::vector<std::shared_ptr<DataFileMeta>>& need_merge_files,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        OpenedFileReaders opened_readers) const;

    /// Builds the row-level fallback reader for a blob bunch spanning multiple max sequence
    /// number layers: groups the files by max sequence number, pads uncovered row id ranges of
    /// each layer with placeholder gap segments, and resolves each row to the newest
    /// non-placeholder layer. See BlobFallbackBatchReader.
    Result<std::unique_ptr<BatchReader>> CreateBlobFallbackReader(
        const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& files,
        const std::shared_ptr<arrow::Schema>& file_read_schema,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory) const;
};

}  // namespace paimon
