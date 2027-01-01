/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "chain/storage/leveldb.h"

#include <glog/logging.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <filesystem>

namespace resdb {
namespace storage {
namespace {

enum class CacheConfig { DISABLED, ENABLED };

class TestableResLevelDB : public ResLevelDB {
 public:
  using ResLevelDB::block_cache_;
  using ResLevelDB::global_stats_;
  using ResLevelDB::ResLevelDB;
};

class LevelDBTest : public ::testing::TestWithParam<CacheConfig> {
 protected:
  LevelDBTest() {
    LevelDBInfo config;
    config.set_path(::testing::TempDir() + "leveldb_cache_test");
    std::filesystem::remove_all(config.path());
    if (GetParam() == CacheConfig::ENABLED) {
      config.set_enable_block_cache(true);
      config.set_block_cache_capacity(1000);
    }
    storage = std::make_unique<TestableResLevelDB>(config);
  }

 protected:
  std::unique_ptr<TestableResLevelDB> storage;
};

TEST(LevelDBSnapshotTest, PendingWritesSurviveFailureButNotReplacement) {
  LevelDBInfo config;
  config.set_path(::testing::TempDir() + "snapshot_pending_writes");
  config.set_write_batch_size(1 << 20);
  config.set_enable_block_cache(true);
  {
    ResLevelDB db(config);
    ASSERT_EQ(db.SetValueWithSeq("old", "pending", 9), 0);
    EXPECT_FALSE(db.ReplaceSnapshot(
        {{"new", "value"}, {"leveldb_checkpoint", "bad"}}, false));
    EXPECT_EQ(db.GetLastCheckpoint(), 9u);
    EXPECT_EQ(db.GetValueWithSeq("old", 9).first, "pending");
    ASSERT_TRUE(db.Flush(true));
    EXPECT_EQ(db.GetValue("new"), "");
    ASSERT_EQ(db.SetValue("buffered", "stale"), 0);
    ASSERT_TRUE(db.ReplaceSnapshot({{"new", "value"}}, false));
    ASSERT_TRUE(db.Flush(true));
    EXPECT_EQ(db.GetLastCheckpoint(), 0u);
    EXPECT_EQ(db.GetValue("old"), "");
    EXPECT_EQ(db.GetValue("buffered"), "");
  }
  {
    ResLevelDB reopened(config);
    EXPECT_EQ(reopened.GetValue("old"), "");
    EXPECT_EQ(reopened.GetValue("buffered"), "");
    EXPECT_EQ(reopened.GetValue("new"), "value");
  }
  std::filesystem::remove_all(config.path());
}

TEST_P(LevelDBTest, BlockCacheEnabled) {
  if (GetParam() == CacheConfig::ENABLED) {
    EXPECT_TRUE(storage->block_cache_ != nullptr);
    EXPECT_TRUE(storage->block_cache_->GetCapacity() == 1000);
  } else {
    EXPECT_TRUE(storage->block_cache_ == nullptr);
    EXPECT_FALSE(storage->UpdateMetrics());
  }
}

TEST_P(LevelDBTest, AddValueAndCheckCache) {
  if (GetParam() == CacheConfig::ENABLED) {
    // Add a value
    std::string key = "test_key";
    std::string value = "test_value";
    EXPECT_EQ(storage->SetValue(key, value), 0);

    // Check if CacheHit is incremented in the Stats class
    EXPECT_TRUE(storage->block_cache_->Get(key) == "test_value");
    EXPECT_EQ(storage->block_cache_->GetCacheHits(), 1);
  }
}

TEST_P(LevelDBTest, CacheEvictionPolicy) {
  if (GetParam() == CacheConfig::ENABLED) {
    // Insert 1000 values
    for (int i = 1; i <= 1000; ++i) {
      std::string key = "key_" + std::to_string(i);
      std::string value = "value_" + std::to_string(i);
      EXPECT_EQ(storage->SetValue(key, value), 0);
    }

    // Insert the 1001st value
    std::string key_1001 = "key_1001";
    std::string value_1001 = "value_1001";
    EXPECT_EQ(storage->SetValue(key_1001, value_1001), 0);

    // Opening the DB already reads the checkpoint. Count only this lookup.
    const int misses = storage->block_cache_->GetCacheMisses();
    // The first key was evicted and must be read from disk.
    EXPECT_TRUE(storage->GetValue("key_1") == "value_1");
    EXPECT_EQ(storage->block_cache_->GetCacheMisses(), misses + 1);

    // Expect key_2 to be present in cache and hence a cache hit
    EXPECT_TRUE(storage->GetValue("key_2") == "value_2");
    EXPECT_EQ(storage->block_cache_->GetCacheHits(), 1);

    EXPECT_TRUE(storage->UpdateMetrics());
  }
}

TEST_P(LevelDBTest, Clear) {
  std::string key1 = "clear_key_1";
  std::string value1 = "clear_value_1";
  std::string key2 = "clear_key_2";
  std::string value2 = "clear_value_2";

  EXPECT_EQ(storage->SetValue(key1, value1), 0);
  EXPECT_EQ(storage->SetValue(key2, value2), 0);

  EXPECT_TRUE(storage->Flush(true));

  EXPECT_EQ(storage->GetValue(key1), value1);
  EXPECT_EQ(storage->GetValue(key2), value2);

  storage->Clear();

  EXPECT_TRUE(storage->GetValue(key1).empty());
  EXPECT_TRUE(storage->GetValue(key2).empty());
  EXPECT_TRUE(storage->GetAllItems().empty());
}

INSTANTIATE_TEST_CASE_P(LevelDBTest, LevelDBTest,
                        ::testing::Values(CacheConfig::ENABLED,
                                          CacheConfig::DISABLED));

}  // namespace
}  // namespace storage
}  // namespace resdb