#pragma once

// Content-addressed blob store on a local directory (ADR 0007):
//
//   <root>/epochflow-blobstore        marker holding the store identity
//   <root>/tmp/                       files being written
//   <root>/sha256/<2 hex>/<64 hex>    blobs, named by the SHA-256 of their bytes
//
// I10 (blob side): a final name appears only by rename of a fully written and
// synced file, Put succeeds only once that name is durable, and Read returns
// bytes only after they matched the name. Expected failures are BlobResult
// values; std::bad_alloc and libcrypto errors throw.

#include "blob/sha256.h"

#include <sys/types.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace epochflow::blob {

enum class BlobStatus {
  kOk,
  kNotFound,          // Read: no blob has this name
  kInvalid,           // a blob or the marker failed its type, size or digest check
  kNoSpace,           // Put: reserve reached, ENOSPC or EDQUOT
  kNotInitialized,    // Open: no marker
  kIdentityMismatch,  // the marker belongs to another store
  kUnmarkedContent,   // Initialize: no marker, but shards already hold files
  kSplitDevices,      // Open: tmp/ and a shard are on different devices
  kIoError,           // any other system error
};

struct BlobResult {
  BlobStatus status = BlobStatus::kOk;
  std::string error;  // human-readable detail, empty on success
  bool ok() const { return status == BlobStatus::kOk; }
};

enum class PutStep {
  kTempCreated,
  kMidWrite,  // after each chunk that leaves bytes still to write
  kBeforeRename,
  kAfterRename,  // the shard directory is not yet synced
};

// Fault-injection seam for tests; production leaves every member empty. Members
// are called on the calling thread and must be thread-safe if the store is used
// by several threads. An "error" member returns an errno that replaces the
// system call, or 0 to let the call run.
struct BlobStoreHooks {
  std::function<void(PutStep)> at_step;
  std::function<int()> write_error;
  std::function<int()> fsync_error;  // Put's sync of the temp file
  std::function<int()> read_error;   // Read's read() of a blob, not the marker
  std::function<int(const std::filesystem::path&)> dir_fsync_error;
  // Replaces st_dev of tmp/ or a shard directory in Open's device check.
  std::function<dev_t(const std::filesystem::path&, dev_t)> device;
  // Replaces statvfs; gets the directory that would be queried.
  std::function<std::uint64_t(const std::filesystem::path&)> free_bytes;
};

inline constexpr std::uint64_t kDefaultReserveBytes = 1ULL << 30;
// Longest store identity, and so the largest marker that is ever read.
inline constexpr std::size_t kMaxIdentityBytes = 4096;

struct BlobStoreOptions {
  // Free space Put must leave on the store's filesystem. Checked per writer,
  // not atomically, so it must also cover the sum of concurrent writes.
  std::uint64_t reserve_bytes = kDefaultReserveBytes;
  BlobStoreHooks hooks;
};

struct PutResult : BlobResult {
  Digest digest{};         // set only on success
  std::uint64_t size = 0;  // set only on success
  // Time spent hashing while writing; set only on success. For metrics.
  std::chrono::nanoseconds hash_time{};
};

struct ReadResult : BlobResult {
  std::vector<std::byte> data;  // empty unless ok()
};

// A file as a listing saw it. A removal compares both stamps with the file's
// current ones, so a name that was replaced meanwhile (a re-Put renames a new
// file over it) is left alone.
struct StoreFile {
  std::string name;  // without directories
  std::uint64_t inode = 0;
  std::int64_t mtime_ns = 0;  // since the Unix epoch
};

struct FileList : BlobResult {
  std::vector<StoreFile> files;  // what could be listed, also on an error
};

class FsBlobStore;

struct OpenResult : BlobResult {
  std::unique_ptr<FsBlobStore> store;  // set only on success
};

// Immutable after Open, so Put and Read may run concurrently from any thread
// and from several processes sharing the directory.
class FsBlobStore {
 public:
  // Coordinator side. Makes the existing directory `root` a store for
  // `identity`: creates tmp/ and the 256 shards, syncs root, sha256/ and every
  // shard, and writes the marker last, so an interrupted run is completed by
  // the next one. The marker is created exclusively (link), so of concurrent
  // initializers with different identities only one succeeds and the others get
  // kIdentityMismatch. With a marker already present it changes nothing and returns
  // kOk, or kIdentityMismatch. Without one it changes nothing and returns
  // kUnmarkedContent if a shard holds a file (a store that lost its marker);
  // other entries under `root` are ignored. kInvalid if `identity` or an existing marker
  // is longer than kMaxIdentityBytes.
  static BlobResult Initialize(const std::filesystem::path& root,
                               std::string_view identity,
                               const BlobStoreOptions& options = {});

  // Never creates anything. Fails without a marker, when tmp/ is not writable,
  // when a shard is missing or on another device than tmp/, and, if
  // `expected_identity` is given, when the marker holds another one (workers
  // pass nullopt).
  static OpenResult Open(const std::filesystem::path& root,
                         std::optional<std::string_view> expected_identity,
                         BlobStoreOptions options = {});

  // Stores `data` and returns the SHA-256 and size of exactly the bytes
  // written: temp file, fsync, rename over the final name (replacing a
  // damaged copy), fsync of the shard directory. kOk means the blob is durable.
  // On failure the temp file is removed and no sync is retried; the caller may
  // call Put again, which writes a new file. After a failed directory sync the
  // final name may exist with unknown durability and must not be referenced.
  // kNoSpace without writing anything if less than the reserve would be left.
  PutResult Put(std::span<const std::byte> data) const;

  // Returns the blob's bytes only if there are `size` of them and their digest
  // is `digest`; otherwise kInvalid. `size` is the one Put returned, stored with
  // the reference: a file of another size is rejected before any allocation.
  ReadResult Read(const Digest& digest, std::uint64_t size) const;

  // kOk if the blob's name is a regular file of `size` bytes, without reading
  // or verifying its content (Read does that). kNotFound if there is no file,
  // kInvalid for another type (symlinks are not followed) or size.
  BlobResult Stat(const Digest& digest, std::uint64_t size) const;

  // For garbage collection. Regular files only; ListBlobs returns the files
  // named like a blob in their own shard, ListTemps the files in tmp/ named like a
  // temp file of this store ("put-...").
  FileList ListBlobs() const;
  FileList ListTemps() const;

  // Unlinks a listed file if it is still the one listed (inode and mtime). kOk:
  // removed. kNotFound: gone or changed, nothing done. The check and the unlink
  // are two calls: for blobs the caller keeps commits out (the GC gate, I11),
  // so a Put renaming over the name in between only costs that Put's commit an
  // ABORTED and another Put. No directory sync: an unlink lost to a power
  // failure leaves an orphan for a later cycle.
  BlobResult RemoveBlob(const StoreFile& file) const;
  BlobResult RemoveTemp(const StoreFile& file) const;

 private:
  FsBlobStore(std::filesystem::path root, BlobStoreOptions options)
      : root_(std::move(root)), options_(std::move(options)) {}

  std::filesystem::path root_;
  BlobStoreOptions options_;
};

}  // namespace epochflow::blob
