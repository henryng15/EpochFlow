#include "blob/fs_blob_store.h"

#include "support/temp_dir.h"

#include <gtest/gtest.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <string>
#include <span>
#include <string_view>
#include <vector>

namespace epochflow::testing {
namespace {

namespace fs = std::filesystem;

using blob::BlobResult;
using blob::BlobStatus;
using blob::BlobStoreOptions;
using blob::Digest;
using blob::PutStep;
using Store = blob::FsBlobStore;
using Bytes = std::vector<std::byte>;

constexpr char kIdentity[] = "cluster-1/epochflow/public";

// Spans several write chunks, so a Put has a real mid-write point.
Bytes TestBytes(std::size_t size = 3 * 1024 * 1024 + 17) {
  Bytes out(size);
  for (std::size_t i = 0; i < size; ++i) {
    out[i] = static_cast<std::byte>((i * 31 + i / 251) & 0xff);
  }
  return out;
}

Bytes FileBytes(const fs::path& path) {
  std::ifstream in(path, std::ios::binary);
  const std::string raw((std::istreambuf_iterator<char>(in)), {});
  const auto* begin = reinterpret_cast<const std::byte*>(raw.data());
  return Bytes(begin, begin + raw.size());
}

// Runs `check` in a child killed by SIGALRM after 5 s, so a blocking open fails
// the test instead of hanging it.
template <typename Check>
bool ReturnsPromptly(Check check) {
  const pid_t child = ::fork();
  if (child == 0) {
    ::alarm(5);
    ::_exit(check() ? 0 : 1);
  }
  int status = 0;
  return child > 0 && ::waitpid(child, &status, 0) == child &&
         WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

// The fixture is named after the class so test names read FsBlobStore.*.
class FsBlobStore : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string dir = ::testing::TempDir() + "blobstore-XXXXXX";
    ASSERT_NE(::mkdtemp(dir.data()), nullptr);
    root_ = dir;
    options_.reserve_bytes = 0;  // independent of the host's free space
  }
  void TearDown() override { fs::remove_all(root_); }

  std::unique_ptr<Store> Ready(BlobStoreOptions options) {
    const BlobResult init = Store::Initialize(root_, kIdentity);
    EXPECT_TRUE(init.ok()) << init.error;
    blob::OpenResult open = Store::Open(root_, kIdentity, std::move(options));
    EXPECT_TRUE(open.ok()) << open.error;
    return std::move(open.store);
  }
  std::unique_ptr<Store> Ready() { return Ready(options_); }

  fs::path BlobPath(const Digest& digest) const {
    const std::string hex = blob::ToHex(digest);
    return root_ / "sha256" / hex.substr(0, 2) / hex;
  }

  // Every path under the root with its modification time.
  std::map<std::string, fs::file_time_type> Snapshot() const {
    std::map<std::string, fs::file_time_type> out{
        {root_.string(), fs::last_write_time(root_)}};
    for (const auto& entry : fs::recursive_directory_iterator(root_)) {
      out[entry.path().string()] = entry.last_write_time();
    }
    return out;
  }

  bool TempIsEmpty() const { return fs::is_empty(root_ / "tmp"); }

  fs::path root_;
  BlobStoreOptions options_;
};

TEST_F(FsBlobStore, InitIsIdempotent) {
  ASSERT_TRUE(Store::Initialize(root_, kIdentity).ok());
  const Bytes marker = FileBytes(root_ / "epochflow-blobstore");
  EXPECT_EQ(std::string(reinterpret_cast<const char*>(marker.data()),
                        marker.size()),
            kIdentity);
  EXPECT_TRUE(fs::is_directory(root_ / "tmp"));
  int shards = 0;
  for (const auto& entry : fs::directory_iterator(root_ / "sha256")) {
    EXPECT_TRUE(entry.is_directory());
    EXPECT_EQ(entry.path().filename().string().size(), 2u);
    ++shards;
  }
  EXPECT_EQ(shards, 256);

  const auto before = Snapshot();
  const BlobResult again = Store::Initialize(root_, kIdentity);
  EXPECT_TRUE(again.ok()) << again.error;
  EXPECT_EQ(Snapshot(), before);
}

TEST_F(FsBlobStore, InitRefusesUnmarkedStoreWithBlobs) {
  // Unrelated entries (a dedicated filesystem has lost+found) and an empty
  // sha256/ do not block initialization.
  fs::create_directory(root_ / "lost+found");
  std::ofstream(root_ / "lost+found" / "file") << "x";
  fs::create_directory(root_ / "sha256");
  const auto store = Ready();
  const Bytes data = TestBytes(4096);
  const blob::PutResult put = store->Put(data);
  ASSERT_TRUE(put.ok()) << put.error;
  fs::remove(root_ / "epochflow-blobstore");
  const auto before = Snapshot();

  const BlobResult init = Store::Initialize(root_, "new-identity");
  EXPECT_EQ(init.status, BlobStatus::kUnmarkedContent) << init.error;
  EXPECT_EQ(Snapshot(), before);
  EXPECT_EQ(store->Read(put.digest, put.size).data, data);
}

TEST_F(FsBlobStore, InitFsyncsEveryDirectory) {
  std::multiset<std::string> synced;  // while there was no marker
  std::vector<std::string> synced_after;  // once the marker existed
  BlobStoreOptions options = options_;
  options.hooks.dir_fsync_error = [&](const fs::path& dir) {
    if (fs::exists(root_ / "epochflow-blobstore")) {
      synced_after.push_back(dir.string());
    } else {
      synced.insert(dir.string());
    }
    return 0;
  };
  ASSERT_TRUE(Store::Initialize(root_, kIdentity, options).ok());

  EXPECT_TRUE(synced.contains(root_.string()));
  EXPECT_TRUE(synced.contains((root_ / "sha256").string()));
  int shards = 0;
  for (const auto& entry : fs::directory_iterator(root_ / "sha256")) {
    EXPECT_TRUE(synced.contains(entry.path().string())) << entry.path();
    ++shards;
  }
  EXPECT_EQ(shards, 256);
  EXPECT_EQ(synced_after, std::vector<std::string>{root_.string()})
      << "the marker is written last, then only the root is synced again";
}

TEST_F(FsBlobStore, RoundTrip) {
  const auto store = Ready();
  for (const Bytes& data : {Bytes{}, TestBytes(1), TestBytes()}) {
    const blob::PutResult put = store->Put(data);
    ASSERT_TRUE(put.ok()) << put.error;
    EXPECT_EQ(put.digest, blob::Sha256Of(data));
    EXPECT_EQ(put.size, data.size());
    EXPECT_EQ(FileBytes(BlobPath(put.digest)), data);

    const blob::ReadResult read = store->Read(put.digest, put.size);
    ASSERT_TRUE(read.ok()) << read.error;
    EXPECT_EQ(read.data, data);
  }
  EXPECT_TRUE(TempIsEmpty());
  EXPECT_EQ(store->Read(blob::Sha256Of("never stored"), 12).status,
            BlobStatus::kNotFound);
}

TEST_F(FsBlobStore, DetectsCorruptAndTruncatedBlob) {
  const auto store = Ready();
  const Bytes data = TestBytes(4096);
  const blob::PutResult put = store->Put(data);
  ASSERT_TRUE(put.ok()) << put.error;
  const fs::path path = BlobPath(put.digest);

  EXPECT_EQ(store->Read(put.digest, put.size + 1).status, BlobStatus::kInvalid);

  {
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    file.seekp(100);
    file.put(static_cast<char>(static_cast<unsigned char>(data[100]) ^ 1));
  }
  blob::ReadResult read = store->Read(put.digest, put.size);
  EXPECT_EQ(read.status, BlobStatus::kInvalid);
  EXPECT_TRUE(read.data.empty());

  fs::resize_file(path, 100);
  // The truncated length passes the size check and fails the digest check.
  for (const std::uint64_t size : {put.size, std::uint64_t{100}}) {
    read = store->Read(put.digest, size);
    EXPECT_EQ(read.status, BlobStatus::kInvalid);
    EXPECT_TRUE(read.data.empty());
  }
}

TEST_F(FsBlobStore, RejectsHugeBlobFileWithoutAllocating) {
  const auto store = Ready();
  const blob::PutResult put = store->Put(TestBytes(4096));
  ASSERT_TRUE(put.ok()) << put.error;
  fs::resize_file(BlobPath(put.digest), std::uintmax_t{1} << 40);  // sparse

  const blob::ReadResult read = store->Read(put.digest, put.size);
  EXPECT_EQ(read.status, BlobStatus::kInvalid);
  EXPECT_TRUE(read.data.empty());
}

TEST_F(FsBlobStore, RejectsOversizedMarker) {
  ASSERT_TRUE(Store::Initialize(root_, kIdentity).ok());
  std::ofstream(root_ / "epochflow-blobstore") << std::string(4097, 'x');
  for (const auto& expected :
       {std::optional<std::string_view>{}, {kIdentity}}) {
    EXPECT_EQ(Store::Open(root_, expected, options_).status,
              BlobStatus::kInvalid);
  }
  EXPECT_EQ(Store::Initialize(root_, kIdentity).status, BlobStatus::kInvalid);
}

TEST_F(FsBlobStore, InitRejectsIdentityItCouldNotReadBack) {
  EXPECT_EQ(Store::Initialize(root_, std::string(4097, 'x')).status,
            BlobStatus::kInvalid);
  EXPECT_FALSE(fs::exists(root_ / "epochflow-blobstore"));
  EXPECT_TRUE(Store::Initialize(root_, std::string(4096, 'x')).ok());
}

TEST_F(FsBlobStore, FifoAtBlobNameDoesNotHangRead) {
  const auto store = Ready();
  const Digest digest = blob::Sha256Of("x");
  ASSERT_EQ(::mkfifo(BlobPath(digest).c_str(), 0644), 0);
  EXPECT_TRUE(ReturnsPromptly([&] {
    return store->Read(digest, 1).status == BlobStatus::kInvalid;
  }));
}

TEST_F(FsBlobStore, FifoAtMarkerDoesNotHangOpen) {
  ASSERT_EQ(::mkfifo((root_ / "epochflow-blobstore").c_str(), 0644), 0);
  EXPECT_TRUE(ReturnsPromptly([&] {
    return Store::Open(root_, std::nullopt, options_).status ==
               BlobStatus::kInvalid &&
           Store::Initialize(root_, kIdentity).status == BlobStatus::kInvalid;
  }));
}

TEST_F(FsBlobStore, SymlinkAtBlobNameIsNotFollowed) {
  const auto store = Ready();
  const Bytes data = TestBytes(64);
  const blob::PutResult put = store->Put(data);
  ASSERT_TRUE(put.ok()) << put.error;
  fs::rename(BlobPath(put.digest), root_ / "elsewhere");
  fs::create_symlink(root_ / "elsewhere", BlobPath(put.digest));

  EXPECT_EQ(store->Read(put.digest, put.size).status, BlobStatus::kInvalid);
}

TEST_F(FsBlobStore, PutRepairsCorruptCopy) {
  const auto store = Ready();
  const Bytes data = TestBytes(4096);
  const blob::PutResult put = store->Put(data);
  ASSERT_TRUE(put.ok()) << put.error;
  fs::resize_file(BlobPath(put.digest), 7);

  const blob::PutResult again = store->Put(data);
  ASSERT_TRUE(again.ok()) << again.error;
  EXPECT_EQ(again.digest, put.digest);
  EXPECT_EQ(store->Read(put.digest, put.size).data, data);
}

TEST_F(FsBlobStore, OpenWithoutMarkerFails) {
  const auto before = Snapshot();
  const blob::OpenResult open = Store::Open(root_, std::nullopt, options_);
  EXPECT_EQ(open.status, BlobStatus::kNotInitialized);
  EXPECT_EQ(open.store, nullptr);
  EXPECT_EQ(Snapshot(), before);

  const fs::path missing = root_ / "missing";
  EXPECT_EQ(Store::Open(missing, std::nullopt, options_).status,
            BlobStatus::kNotInitialized);
  EXPECT_FALSE(fs::exists(missing));
}

TEST_F(FsBlobStore, IdentityMismatchFails) {
  ASSERT_TRUE(Store::Initialize(root_, kIdentity).ok());
  const auto before = Snapshot();
  const blob::OpenResult open = Store::Open(root_, "another", options_);
  EXPECT_EQ(open.status, BlobStatus::kIdentityMismatch);
  EXPECT_EQ(open.store, nullptr);
  EXPECT_EQ(Store::Initialize(root_, "another").status,
            BlobStatus::kIdentityMismatch);
  EXPECT_EQ(Snapshot(), before);
  // A worker does not know the identity.
  EXPECT_TRUE(Store::Open(root_, std::nullopt, options_).ok());
}

TEST_F(FsBlobStore, OpenFailsWhenTmpIsNotWritable) {
  if (::geteuid() == 0) GTEST_SKIP() << "root ignores directory permissions";
  ASSERT_TRUE(Store::Initialize(root_, kIdentity).ok());
  fs::permissions(root_ / "tmp", fs::perms::owner_write,
                  fs::perm_options::remove);
  const blob::OpenResult open = Store::Open(root_, kIdentity, options_);
  fs::permissions(root_ / "tmp", fs::perms::owner_write,
                  fs::perm_options::add);
  EXPECT_EQ(open.status, BlobStatus::kIoError);
  EXPECT_EQ(open.store, nullptr);
}

TEST_F(FsBlobStore, OpenFailsWhenAShardIsMissing) {
  ASSERT_TRUE(Store::Initialize(root_, kIdentity).ok());
  ASSERT_TRUE(fs::remove(root_ / "sha256" / "a7"));
  const blob::OpenResult open = Store::Open(root_, kIdentity, options_);
  EXPECT_EQ(open.status, BlobStatus::kIoError);
  EXPECT_EQ(open.store, nullptr);
  EXPECT_FALSE(fs::exists(root_ / "sha256" / "a7"));
}

TEST_F(FsBlobStore, PutReturnsDigestOfWrittenBytes) {
  Bytes data = TestBytes();
  const Digest before = blob::Sha256Of(data);
  BlobStoreOptions options = options_;
  bool changed = false;
  options.hooks.at_step = [&](PutStep step) {
    if (step == PutStep::kMidWrite && !changed) {
      data.back() ^= std::byte{1};  // not written yet
      changed = true;
    }
  };
  const auto store = Ready(options);

  const blob::PutResult put = store->Put(data);
  ASSERT_TRUE(put.ok()) << put.error;
  ASSERT_TRUE(changed);
  EXPECT_NE(put.digest, before);
  EXPECT_EQ(put.digest, blob::Sha256Of(FileBytes(BlobPath(put.digest))));
}

TEST_F(FsBlobStore, CrashMidWriteLeavesNoPartialBlob) {
  ASSERT_TRUE(Store::Initialize(root_, kIdentity).ok());
  const Bytes data = TestBytes();
  const Digest digest = blob::Sha256Of(data);
  for (const PutStep point : {PutStep::kTempCreated, PutStep::kMidWrite,
                              PutStep::kBeforeRename, PutStep::kAfterRename}) {
    SCOPED_TRACE(static_cast<int>(point));
    fs::remove(BlobPath(digest));
    const pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
      BlobStoreOptions options = options_;
      options.hooks.at_step = [point](PutStep step) {
        if (step == point) ::raise(SIGKILL);
      };
      blob::OpenResult open = Store::Open(root_, kIdentity, options);
      if (open.ok()) open.store->Put(data);
      ::_exit(1);  // the kill did not happen
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);

    const blob::OpenResult open = Store::Open(root_, kIdentity, options_);
    ASSERT_TRUE(open.ok()) << open.error;
    const blob::ReadResult read = open.store->Read(digest, data.size());
    if (point == PutStep::kAfterRename) {
      ASSERT_TRUE(read.ok()) << read.error;
      EXPECT_EQ(read.data, data);
    } else {
      EXPECT_EQ(read.status, BlobStatus::kNotFound);
    }
  }
}

TEST_F(FsBlobStore, ConcurrentProcessesNeverExposeWrongBytes) {
  constexpr int kWriters = 4;
  constexpr int kPuts = 25;
  const auto store = Ready();
  const Bytes data = TestBytes(256 * 1024);
  const Digest digest = blob::Sha256Of(data);

  std::vector<pid_t> writers;
  for (int i = 0; i < kWriters; ++i) {
    const pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
      for (int put = 0; put < kPuts; ++put) {
        if (!store->Put(data).ok()) ::_exit(1);
      }
      ::_exit(0);
    }
    writers.push_back(child);
  }
  while (!writers.empty()) {
    const blob::ReadResult read = store->Read(digest, data.size());
    // Not ASSERT: the writers must still be reaped.
    if (read.ok()) {
      EXPECT_TRUE(read.data == data);
    } else {
      EXPECT_EQ(read.status, BlobStatus::kNotFound) << read.error;
    }
    int status = 0;
    if (::waitpid(writers.back(), &status, WNOHANG) != 0) {
      EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
      writers.pop_back();
    }
  }
  const blob::ReadResult read = store->Read(digest, data.size());
  ASSERT_TRUE(read.ok()) << read.error;
  EXPECT_TRUE(read.data == data);
  EXPECT_TRUE(TempIsEmpty());
}

TEST_F(FsBlobStore, DiskFullFailsPutCleanly) {
  BlobStoreOptions options = options_;
  int writes = 0;
  options.hooks.write_error = [&] { return ++writes == 2 ? ENOSPC : 0; };
  const auto store = Ready(options);
  const Bytes data = TestBytes();

  const blob::PutResult put = store->Put(data);
  EXPECT_EQ(put.status, BlobStatus::kNoSpace);
  EXPECT_TRUE(TempIsEmpty());
  EXPECT_FALSE(fs::exists(BlobPath(blob::Sha256Of(data))));
}

TEST_F(FsBlobStore, FsyncFailureFailsPut) {
  const Bytes data = TestBytes(4096);
  const fs::path final_path = BlobPath(blob::Sha256Of(data));
  {
    BlobStoreOptions options = options_;
    int syncs = 0;
    options.hooks.fsync_error = [&] {
      ++syncs;
      return EIO;
    };
    const auto store = Ready(options);
    EXPECT_EQ(store->Put(data).status, BlobStatus::kIoError);
    EXPECT_EQ(syncs, 1) << "a failed sync is not retried";
    EXPECT_TRUE(TempIsEmpty());
    EXPECT_FALSE(fs::exists(final_path));
  }
  {
    BlobStoreOptions options = options_;
    int syncs = 0;
    options.hooks.dir_fsync_error = [&](const fs::path&) {
      ++syncs;
      return EIO;
    };
    const auto store = Ready(options);
    EXPECT_EQ(store->Put(data).status, BlobStatus::kIoError);
    EXPECT_EQ(syncs, 1) << "a failed sync is not retried";
    EXPECT_TRUE(TempIsEmpty());
  }
}

TEST_F(FsBlobStore, RejectsSplitDevices) {
  ASSERT_TRUE(Store::Initialize(root_, kIdentity).ok());
  BlobStoreOptions options = options_;
  options.hooks.device = [&](const fs::path& dir, dev_t real) {
    return dir == root_ / "sha256" / "a7" ? real + 1 : real;
  };
  const blob::OpenResult open = Store::Open(root_, kIdentity, options);
  EXPECT_EQ(open.status, BlobStatus::kSplitDevices);
  EXPECT_EQ(open.store, nullptr);
}

TEST_F(FsBlobStore, RefusesWriteBelowReserve) {
  const Bytes data = TestBytes(4096);
  BlobStoreOptions options = options_;
  options.reserve_bytes = 1 << 20;
  int writes = 0;
  options.hooks.write_error = [&] {
    ++writes;
    return 0;
  };
  std::uint64_t free = options.reserve_bytes + data.size() - 1;
  fs::path queried;
  options.hooks.free_bytes = [&](const fs::path& dir) {
    queried = dir;
    return free;
  };
  const auto store = Ready(options);
  const auto before = Snapshot();

  EXPECT_EQ(store->Put(data).status, BlobStatus::kNoSpace);
  free = 0;  // less than the reserve itself: no unsigned wrap-around
  EXPECT_EQ(store->Put(data).status, BlobStatus::kNoSpace);
  EXPECT_EQ(writes, 0);
  EXPECT_EQ(queried, root_ / "tmp") << "the filesystem that takes the write";
  EXPECT_EQ(Snapshot(), before);
}

TEST_F(FsBlobStore, WritesAboveReserve) {
  const Bytes data = TestBytes(4096);
  BlobStoreOptions options = options_;
  options.reserve_bytes = 1 << 20;
  options.hooks.free_bytes = [&](const fs::path&) {
    return options.reserve_bytes + data.size();
  };
  const auto store = Ready(options);
  const blob::PutResult put = store->Put(data);
  EXPECT_TRUE(put.ok()) << put.error;
}

TEST_F(FsBlobStore, StatChecksTypeAndSizeWithoutReading) {
  const auto store = Ready(options_);
  const blob::PutResult put = store->Put(std::as_bytes(std::span(std::string_view("abc"))));
  ASSERT_TRUE(put.ok()) << put.error;
  const std::string name = blob::ToHex(put.digest);
  const fs::path path = root_ / "sha256" / name.substr(0, 2) / name;

  EXPECT_TRUE(store->Stat(put.digest, 3).ok());
  EXPECT_EQ(store->Stat(put.digest, 4).status, BlobStatus::kInvalid);
  Digest absent = put.digest;
  absent[0] ^= 1;
  EXPECT_EQ(store->Stat(absent, 3).status, BlobStatus::kNotFound);

  const fs::path moved = root_ / "moved";
  fs::rename(path, moved);
  fs::create_symlink(moved, path);
  EXPECT_EQ(store->Stat(put.digest, 3).status, BlobStatus::kInvalid);
  fs::remove(path);
  fs::create_directory(path);
  EXPECT_EQ(store->Stat(put.digest, 3).status, BlobStatus::kInvalid);
}

// Both processes pass the "no marker yet" check before either publishes: the
// hook holds each at its sync of the root, the last step before the marker.
TEST_F(FsBlobStore, ConcurrentInitializersCannotBothSucceed) {
  int ready[2];
  int go[2];
  ASSERT_EQ(::pipe(ready), 0);
  ASSERT_EQ(::pipe(go), 0);
  const std::string identities[2] = {"store-a", "store-b"};
  pid_t children[2];
  for (int i = 0; i < 2; ++i) {
    children[i] = ::fork();
    ASSERT_GE(children[i], 0);
    if (children[i] == 0) {
      BlobStoreOptions options = options_;
      bool waited = false;
      options.hooks.dir_fsync_error = [&](const fs::path& dir) {
        if (dir == root_ && !waited) {
          waited = true;
          char byte = 0;
          if (::write(ready[1], &byte, 1) != 1 || ::read(go[0], &byte, 1) != 1) ::_exit(100);
        }
        return 0;
      };
      ::_exit(static_cast<int>(Store::Initialize(root_, identities[i], options).status));
    }
  }
  char bytes[2] = {};
  ASSERT_EQ(::read(ready[0], bytes, 1), 1);
  ASSERT_EQ(::read(ready[0], bytes, 1), 1);
  ASSERT_EQ(::write(go[1], bytes, 2), 2);

  BlobStatus results[2];
  for (int i = 0; i < 2; ++i) {
    int status = 0;
    ASSERT_EQ(::waitpid(children[i], &status, 0), children[i]);
    ASSERT_TRUE(WIFEXITED(status));
    results[i] = static_cast<BlobStatus>(WEXITSTATUS(status));
  }
  for (const int fd : {ready[0], ready[1], go[0], go[1]}) ::close(fd);

  const int winner = results[0] == BlobStatus::kOk ? 0 : 1;
  EXPECT_EQ(results[winner], BlobStatus::kOk);
  EXPECT_EQ(results[1 - winner], BlobStatus::kIdentityMismatch);
  EXPECT_TRUE(Store::Open(root_, identities[winner], options_).ok());
}

// Garbage collection must not unlink a file that was replaced after it was
// listed: a re-Put renames a new file over the name.
TEST(FsBlobStoreListing, RemovesOnlyTheFileThatWasListed) {
  TempDir dir;
  ASSERT_TRUE(Store::Initialize(dir.path(), "id").ok());
  const auto opened = Store::Open(dir.path(), "id");
  ASSERT_TRUE(opened.ok()) << opened.error;
  const Store& store = *opened.store;
  const auto data = std::as_bytes(std::span(std::string_view("state")));
  const auto put = store.Put(data);
  ASSERT_TRUE(put.ok()) << put.error;

  const auto before = store.ListBlobs();
  ASSERT_TRUE(before.ok()) << before.error;
  ASSERT_EQ(before.files.size(), 1u);
  EXPECT_EQ(before.files[0].name, blob::ToHex(put.digest));

  ASSERT_TRUE(store.Put(data).ok());  // same content, another file
  EXPECT_EQ(store.RemoveBlob(before.files[0]).status, BlobStatus::kNotFound);
  EXPECT_TRUE(store.Stat(put.digest, put.size).ok());

  const auto after = store.ListBlobs();
  ASSERT_EQ(after.files.size(), 1u);
  EXPECT_TRUE(store.RemoveBlob(after.files[0]).ok());
  EXPECT_EQ(store.Stat(put.digest, put.size).status, BlobStatus::kNotFound);
  EXPECT_EQ(store.RemoveBlob(after.files[0]).status, BlobStatus::kNotFound);
  EXPECT_EQ(store.RemoveBlob({.name = "../../epochflow-blobstore"}).status, BlobStatus::kInvalid);
  EXPECT_EQ(store.RemoveTemp({.name = "../epochflow-blobstore"}).status, BlobStatus::kInvalid);
  EXPECT_TRUE(store.ListTemps().files.empty());
}

}  // namespace
}  // namespace epochflow::testing
