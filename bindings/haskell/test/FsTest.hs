-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

module FsTest (fsTests) where

import Control.Exception (bracket)
import qualified Data.HashMap.Strict as HashMap
import OpenDAL
import System.IO (hClose, openTempFile)
import Test.Tasty
import Test.Tasty.HUnit

fsTests :: TestTree
fsTests =
  testGroup
    "Filesystem Tests"
    [ testCase "testWriterAppend" testWriterAppend,
      testCase "testCopyRename" testCopyRename,
      testCase "testCopyNonExistentFile" $ testMissingSource copyOpRaw,
      testCase "testRenameNonExistentFile" $ testMissingSource renameOpRaw
    ]

newFsOperator :: IO Operator
newFsOperator =
  newOperator "fs" {ocConfig = HashMap.singleton "root" "."} >>= either (assertFailure . show) pure

withTempFile :: Operator -> (FilePath -> Assertion) -> Assertion
withTempFile op = bracket create cleanup
  where
    create = do
      (path, handle) <- openTempFile "." "opendal.tmp"
      hClose handle
      -- The operator is rooted at ".". Keep native directory and drive prefixes out of its keys.
      pure $ reverse $ takeWhile (`notElem` ['/', '\\', ':']) $ reverse path
    cleanup path = deleteOpRaw op path >>= (@?= Right ())

testWriterAppend :: Assertion
testWriterAppend = do
  op <- newFsOperator
  withTempFile op $ \path -> do
    writeOpRaw op path "Initial content" >>= (@?= Right ())
    writer <- writerOpRaw op path appendWriterOption >>= either (assertFailure . show) pure
    writerWrite writer " appended" >>= (@?= Right ())
    meta <- writerClose writer >>= either (assertFailure . show) pure
    mContentLength meta @?= 24
    readOpRaw op path >>= (@?= Right "Initial content appended")

testCopyRename :: Assertion
testCopyRename = do
  op <- newFsOperator
  withTempFile op $ \source ->
    withTempFile op $ \destination -> do
      writeOpRaw op source "test content" >>= (@?= Right ())
      copyOpRaw op source destination >>= (@?= Right ())
      readOpRaw op destination >>= (@?= Right "test content")
      readOpRaw op source >>= (@?= Right "test content")
      deleteOpRaw op destination >>= (@?= Right ())
      renameOpRaw op source destination >>= (@?= Right ())
      readOpRaw op destination >>= (@?= Right "test content")
      isExistOpRaw op source >>= (@?= Right False)

testMissingSource :: (Operator -> FilePath -> FilePath -> IO (Either OpenDALError ())) -> Assertion
testMissingSource operation = do
  op <- newFsOperator
  withTempFile op $ \source ->
    withTempFile op $ \destination -> do
      deleteOpRaw op source >>= (@?= Right ())
      operation op source destination >>= \case
        Left err -> errorCode err @?= NotFound
        Right () -> assertFailure "Expected NotFound for a missing source"
