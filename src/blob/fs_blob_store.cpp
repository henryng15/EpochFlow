#include "blob/fs_blob_store.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <system_error>

namespace epochflow::blob {
namespace {

namespace fs = std::filesystem;

constexpr char kMarker[] = "epochflow-blobstore";
constexpr std::string_view kTempPrefix = "put-";
constexpr int kShards = 256;
constexpr std::size_t kChunk = 1 << 20;
constexpr mode_t kDirMode = 0755;
constexpr mode_t kFileMode = 0644;

BlobResult Failure(const std::string& what, const fs::path& path, int error) {
  const BlobStatus status = error == ENOSPC || error == EDQUOT
                                ? BlobStatus::kNoSpace
                                : BlobStatus::kIoError;
  return {status, what + " " + path.string() + ": " +
                      std::generic_category().message(error)};
}

// `shard` is 0..255; its directory is two lowercase hex digits.
fs::path ShardPath(const fs::path& root, int shard) {
  static constexpr char kHex[] = "0123456789abcdef";
  const char name[] = {kHex[(shard >> 4) & 0xf], kHex[shard & 0xf], '\0'};
  return root / "sha256" / name;
}

class Fd {
 public:
  explicit Fd(int fd) : fd_(fd) {}
  ~Fd() {
    if (fd_ >= 0) ::close(fd_);
  }
  Fd(const Fd&) = delete;
  Fd& operator=(const Fd&) = delete;
  int get() const { return fd_; }
  // Closes now; returns errno or 0.
  int Close() {
    const int fd = fd_;
    fd_ = -1;
    return ::close(fd) == 0 ? 0 : errno;
  }

 private:
  int fd_;
};

// A new file in tmp/, removed on destruction unless renamed away.
class TempFile {
 public:
  explicit TempFile(const fs::path& tmp_dir)
      : path_((tmp_dir / (std::string(kTempPrefix) + "XXXXXX")).string()),
        fd_(::mkostemp(path_.data(), O_CLOEXEC)),
        create_error_(fd_.get() < 0 ? errno : 0),
        pending_(create_error_ == 0) {}
  ~TempFile() {
    if (pending_) ::unlink(path_.c_str());
  }
  int fd() const { return fd_.get(); }
  int create_error() const { return create_error_; }
  const std::string& path() const { return path_; }
  int Close() { return fd_.Close(); }
  // Gives the file a second name, failing with EEXIST rather than replacing;
  // the temporary name is still removed on destruction. Returns errno or 0.
  int LinkTo(const fs::path& target) {
    return ::link(path_.c_str(), target.c_str()) == 0 ? 0 : errno;
  }
  // Returns errno or 0.
  int RenameTo(const fs::path& target) {
    if (::rename(path_.c_str(), target.c_str()) != 0) return errno;
    pending_ = false;
    return 0;
  }

 private:
  std::string path_;
  Fd fd_;
  int create_error_;
  bool pending_;
};

BlobResult SyncDir(const fs::path& dir, const BlobStoreHooks& hooks) {
  int error = hooks.dir_fsync_error ? hooks.dir_fsync_error(dir) : 0;
  if (error == 0) {
    Fd fd(::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (fd.get() < 0 || ::fsync(fd.get()) != 0) error = errno;
  }
  if (error != 0) return Failure("fsync directory", dir, error);
  return {};
}

// Writes `data` to the open temp file and, if `hasher` is given, hashes exactly
// the bytes the kernel accepted, adding the time that takes to `*hash_time`.
BlobResult WriteAll(const TempFile& file, std::span<const std::byte> data,
                    const BlobStoreHooks& hooks, Sha256* hasher,
                    std::chrono::nanoseconds* hash_time = nullptr) {
  while (!data.empty()) {
    const std::size_t want = std::min(data.size(), kChunk);
    if (hooks.write_error) {
      if (const int error = hooks.write_error(); error != 0) {
        return Failure("write", file.path(), error);
      }
    }
    const ssize_t n = ::write(file.fd(), data.data(), want);
    if (n < 0) {
      if (errno == EINTR) continue;
      return Failure("write", file.path(), errno);
    }
    if (hasher != nullptr) {
      const auto start = std::chrono::steady_clock::now();
      hasher->Update(data.first(n));
      if (hash_time != nullptr) *hash_time += std::chrono::steady_clock::now() - start;
    }
    data = data.subspan(n);
    if (!data.empty() && hooks.at_step) hooks.at_step(PutStep::kMidWrite);
  }
  return {};
}

// Sets the mode of the written temp file, makes it durable, and closes it.
BlobResult Sync(TempFile& file, const BlobStoreHooks& hooks) {
  // fsync, not fdatasync, so the mode set by fchmod is durable too: a blob
  // left 0600 would be unreadable to another user.
  int error = hooks.fsync_error ? hooks.fsync_error() : 0;
  if (error == 0 && (::fchmod(file.fd(), kFileMode) != 0 ||
                     ::fsync(file.fd()) != 0)) {
    error = errno;
  }
  if (error == 0) error = file.Close();
  if (error != 0) return Failure("sync", file.path(), error);
  return {};
}

// Makes the written temp file durable and gives it its final name, replacing
// any file there. The caller still has to sync the target's directory.
BlobResult Publish(TempFile& file, const fs::path& target,
                   const BlobStoreHooks& hooks) {
  if (BlobResult r = Sync(file, hooks); !r.ok()) return r;
  if (hooks.at_step) hooks.at_step(PutStep::kBeforeRename);
  if (const int error = file.RenameTo(target); error != 0) {
    return Failure("rename to", target, error);
  }
  if (hooks.at_step) hooks.at_step(PutStep::kAfterRename);
  return {};
}

// Reads a whole regular file of min_size to max_size bytes, checking the size
// before allocating. kNotFound if there is none.
BlobResult ReadFile(const fs::path& path, std::uint64_t min_size,
                    std::uint64_t max_size, std::vector<std::byte>& out,
                    const std::function<int()>& read_error = {}) {
  // O_NONBLOCK so a FIFO cannot block the open; it has no effect on the regular
  // files the fstat check below lets through. The store never creates symlinks,
  // so one is refused rather than followed.
  Fd fd(::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK));
  if (fd.get() < 0) {
    if (errno == ENOENT) return {BlobStatus::kNotFound, "no " + path.string()};
    if (errno == ELOOP) {
      return {BlobStatus::kInvalid, "symbolic link: " + path.string()};
    }
    return Failure("open", path, errno);
  }
  struct stat info {};
  if (::fstat(fd.get(), &info) != 0) return Failure("stat", path, errno);
  const auto size = static_cast<std::uint64_t>(info.st_size);
  if (!S_ISREG(info.st_mode) || size < min_size || size > max_size) {
    return {BlobStatus::kInvalid, "wrong type or size: " + path.string()};
  }
  out.resize(size);
  std::size_t done = 0;
  while (done < out.size()) {
    if (read_error) {
      if (const int error = read_error(); error != 0) {
        return Failure("read", path, error);
      }
    }
    const ssize_t n = ::read(fd.get(), out.data() + done, out.size() - done);
    if (n < 0) {
      if (errno == EINTR) continue;
      return Failure("read", path, errno);
    }
    if (n == 0) return {BlobStatus::kInvalid, "truncated: " + path.string()};
    done += static_cast<std::size_t>(n);
  }
  return {};
}

// kOk if the marker exists and, when `expected` is given, holds it.
BlobResult CheckMarker(const fs::path& root,
                       std::optional<std::string_view> expected) {
  std::vector<std::byte> bytes;
  BlobResult read = ReadFile(root / kMarker, 0, kMaxIdentityBytes, bytes);
  if (read.status == BlobStatus::kNotFound) {
    return {BlobStatus::kNotInitialized, "not a blob store: " + root.string()};
  }
  if (!read.ok()) return read;
  const std::string_view found(reinterpret_cast<const char*>(bytes.data()),
                               bytes.size());
  if (expected && found != *expected) {
    return {BlobStatus::kIdentityMismatch,
            "blob store " + root.string() + " belongs to '" +
                std::string(found) + "', not '" + std::string(*expected) + "'"};
  }
  return {};
}

std::int64_t MtimeNs(const struct stat& info) {
  return static_cast<std::int64_t>(info.st_mtim.tv_sec) * 1'000'000'000 + info.st_mtim.tv_nsec;
}

// Appends the regular files of `dir` whose name `wanted` accepts. Keeps the
// first error in `list`.
template <typename Wanted>
void ListDirectory(const fs::path& dir, Wanted&& wanted, FileList& list) {
  std::error_code error;
  for (fs::directory_iterator it(dir, error), end; !error && it != end; it.increment(error)) {
    std::string name = it->path().filename().string();
    if (!wanted(name)) continue;
    struct stat info {};
    if (::lstat(it->path().c_str(), &info) != 0) {
      // Gone since it was listed: a temp file renamed by its Put.
      if (errno != ENOENT && list.ok()) {
        static_cast<BlobResult&>(list) = Failure("stat", it->path(), errno);
      }
      continue;
    }
    if (!S_ISREG(info.st_mode)) continue;
    list.files.push_back(
        {std::move(name), static_cast<std::uint64_t>(info.st_ino), MtimeNs(info)});
  }
  if (error && list.ok()) {
    static_cast<BlobResult&>(list) = Failure("read directory", dir, error.value());
  }
}

bool IsBlobName(const std::string& name) {
  return name.size() == 2 * sizeof(Digest) &&
         name.find_first_not_of("0123456789abcdef") == std::string::npos;
}

BlobResult RemoveIfUnchanged(const fs::path& path, const StoreFile& file) {
  struct stat info {};
  if (::lstat(path.c_str(), &info) != 0) {
    if (errno == ENOENT) return {BlobStatus::kNotFound, "no " + path.string()};
    return Failure("stat", path, errno);
  }
  if (!S_ISREG(info.st_mode) || static_cast<std::uint64_t>(info.st_ino) != file.inode ||
      MtimeNs(info) != file.mtime_ns) {
    return {BlobStatus::kNotFound, "changed since listed: " + path.string()};
  }
  if (::unlink(path.c_str()) != 0) {
    if (errno == ENOENT) return {BlobStatus::kNotFound, "no " + path.string()};
    return Failure("unlink", path, errno);
  }
  return {};
}

// Fails if a shard holds anything: blobs without a marker mean the marker was
// lost, and adopting them would let garbage collection delete them.
BlobResult CheckShardsEmpty(const fs::path& root) {
  for (int shard = 0; shard < kShards; ++shard) {
    const fs::path dir = ShardPath(root, shard);
    std::error_code error;
    const fs::directory_iterator entries(dir, error);
    if (error == std::errc::no_such_file_or_directory) continue;
    if (error) return Failure("read directory", dir, error.value());
    if (entries != fs::directory_iterator()) {
      return {BlobStatus::kUnmarkedContent,
              "no marker but " + dir.string() +
                  " holds files: restore the marker or empty the directory"};
    }
  }
  return {};
}

}  // namespace

BlobResult FsBlobStore::Initialize(const fs::path& root,
                                   std::string_view identity,
                                   const BlobStoreOptions& options) {
  if (identity.size() > kMaxIdentityBytes) {
    return {BlobStatus::kInvalid, "store identity is too long"};
  }
  BlobResult marker = CheckMarker(root, identity);
  if (marker.status != BlobStatus::kNotInitialized) return marker;
  if (BlobResult r = CheckShardsEmpty(root); !r.ok()) return r;

  // No marker: a new directory or an interrupted run. Sync every directory,
  // including ones that already exist, since their sync may not have happened.
  auto make_dir = [](const fs::path& dir) -> BlobResult {
    if (::mkdir(dir.c_str(), kDirMode) != 0 && errno != EEXIST) {
      return Failure("mkdir", dir, errno);
    }
    return {};
  };
  for (const fs::path& dir : {root / "tmp", root / "sha256"}) {
    if (BlobResult r = make_dir(dir); !r.ok()) return r;
  }
  for (int shard = 0; shard < kShards; ++shard) {
    const fs::path dir = ShardPath(root, shard);
    if (BlobResult r = make_dir(dir); !r.ok()) return r;
    if (BlobResult r = SyncDir(dir, options.hooks); !r.ok()) return r;
  }
  for (const fs::path& dir : {root / "sha256", root}) {
    if (BlobResult r = SyncDir(dir, options.hooks); !r.ok()) return r;
  }

  // Written like a blob, so the marker is never partial. The Put hooks do not
  // apply to it.
  const BlobStoreHooks no_hooks;
  TempFile file(root / "tmp");
  if (file.create_error() != 0) {
    return Failure("create in", root / "tmp", file.create_error());
  }
  const auto bytes =
      std::as_bytes(std::span(identity.data(), identity.size()));
  if (BlobResult r = WriteAll(file, bytes, no_hooks, nullptr); !r.ok()) return r;
  // link(), not rename(): of two initializers that both found no marker, only
  // one can create it, and the other must accept what is there or fail.
  if (BlobResult r = Sync(file, no_hooks); !r.ok()) return r;
  const int linked = file.LinkTo(root / kMarker);
  if (linked != 0 && linked != EEXIST) {
    return Failure("link to", root / kMarker, linked);
  }
  // Also after losing: the winner may not have synced the name yet.
  if (BlobResult r = SyncDir(root, options.hooks); !r.ok()) return r;
  return linked == EEXIST ? CheckMarker(root, identity) : BlobResult{};
}

OpenResult FsBlobStore::Open(const fs::path& root,
                             std::optional<std::string_view> expected_identity,
                             BlobStoreOptions options) {
  if (BlobResult r = CheckMarker(root, expected_identity); !r.ok()) {
    return {std::move(r), nullptr};
  }
  const fs::path tmp = root / "tmp";
  if (::access(tmp.c_str(), W_OK | X_OK) != 0) {
    return {Failure("not writable:", tmp, errno), nullptr};
  }
  auto device = [&options](const fs::path& dir, dev_t& out) -> BlobResult {
    struct stat info {};
    if (::stat(dir.c_str(), &info) != 0) return Failure("stat", dir, errno);
    out = options.hooks.device ? options.hooks.device(dir, info.st_dev)
                               : info.st_dev;
    return {};
  };
  dev_t tmp_device{};
  if (BlobResult r = device(tmp, tmp_device); !r.ok()) {
    return {std::move(r), nullptr};
  }
  for (int shard = 0; shard < kShards; ++shard) {
    const fs::path dir = ShardPath(root, shard);
    dev_t shard_device{};
    if (BlobResult r = device(dir, shard_device); !r.ok()) {
      return {std::move(r), nullptr};
    }
    if (shard_device != tmp_device) {
      return {{BlobStatus::kSplitDevices,
               dir.string() + " and tmp/ are on different devices"},
              nullptr};
    }
  }
  return {{}, std::unique_ptr<FsBlobStore>(
                  new FsBlobStore(root, std::move(options)))};
}

PutResult FsBlobStore::Put(std::span<const std::byte> data) const {
  const BlobStoreHooks& hooks = options_.hooks;

  // Ask about tmp/, where the bytes are written: `root_` may be on another
  // filesystem than tmp/ and the shards.
  const fs::path tmp = root_ / "tmp";
  std::uint64_t free = 0;
  if (hooks.free_bytes) {
    free = hooks.free_bytes(tmp);
  } else {
    struct statvfs info {};
    if (::statvfs(tmp.c_str(), &info) != 0) {
      return {Failure("statvfs", tmp, errno)};
    }
    free = static_cast<std::uint64_t>(info.f_bavail) * info.f_frsize;
  }
  if (free < options_.reserve_bytes ||
      free - options_.reserve_bytes < data.size()) {
    return {{BlobStatus::kNoSpace,
             "free space reserve: " + std::to_string(free) + " bytes free, " +
                 std::to_string(data.size()) + " to write, " +
                 std::to_string(options_.reserve_bytes) + " reserved"}};
  }

  TempFile file(tmp);
  if (file.create_error() != 0) {
    return {Failure("create in", tmp, file.create_error())};
  }
  if (hooks.at_step) hooks.at_step(PutStep::kTempCreated);

  Sha256 hasher;
  std::chrono::nanoseconds hash_time{};
  if (BlobResult r = WriteAll(file, data, hooks, &hasher, &hash_time); !r.ok()) return {r};
  const Digest digest = hasher.Finish();

  const std::string name = ToHex(digest);
  const fs::path shard = root_ / "sha256" / name.substr(0, 2);
  if (BlobResult r = Publish(file, shard / name, hooks); !r.ok()) return {r};
  if (BlobResult r = SyncDir(shard, hooks); !r.ok()) return {r};
  return {{}, digest, data.size(), hash_time};
}

ReadResult FsBlobStore::Read(const Digest& digest, std::uint64_t size) const {
  const std::string name = ToHex(digest);
  std::vector<std::byte> data;
  BlobResult r = ReadFile(root_ / "sha256" / name.substr(0, 2) / name,
                          size, size, data, options_.hooks.read_error);
  if (r.ok() && Sha256Of(data) != digest) {
    r = {BlobStatus::kInvalid, "digest mismatch: " + name};
  }
  if (!r.ok()) data.clear();
  return {std::move(r), std::move(data)};
}

BlobResult FsBlobStore::Stat(const Digest& digest, std::uint64_t size) const {
  const std::string name = ToHex(digest);
  const fs::path path = root_ / "sha256" / name.substr(0, 2) / name;
  struct stat info {};
  if (::lstat(path.c_str(), &info) != 0) {
    if (errno == ENOENT) return {BlobStatus::kNotFound, "no " + path.string()};
    return Failure("stat", path, errno);
  }
  if (!S_ISREG(info.st_mode) ||
      static_cast<std::uint64_t>(info.st_size) != size) {
    return {BlobStatus::kInvalid, "wrong type or size: " + path.string()};
  }
  return {};
}

FileList FsBlobStore::ListBlobs() const {
  FileList list;
  for (int shard = 0; shard < kShards; ++shard) {
    const fs::path dir = ShardPath(root_, shard);
    const std::string prefix = dir.filename().string();
    ListDirectory(
        dir,
        [&prefix](const std::string& name) {
          return IsBlobName(name) && name.starts_with(prefix);
        },
        list);
  }
  return list;
}

FileList FsBlobStore::ListTemps() const {
  FileList list;
  ListDirectory(
      root_ / "tmp", [](const std::string& name) { return name.starts_with(kTempPrefix); }, list);
  return list;
}

BlobResult FsBlobStore::RemoveBlob(const StoreFile& file) const {
  if (!IsBlobName(file.name)) return {BlobStatus::kInvalid, "not a blob name: " + file.name};
  return RemoveIfUnchanged(root_ / "sha256" / file.name.substr(0, 2) / file.name, file);
}

BlobResult FsBlobStore::RemoveTemp(const StoreFile& file) const {
  if (file.name.find('/') != std::string::npos) {
    return {BlobStatus::kInvalid, "not a file name: " + file.name};
  }
  return RemoveIfUnchanged(root_ / "tmp" / file.name, file);
}

}  // namespace epochflow::blob
