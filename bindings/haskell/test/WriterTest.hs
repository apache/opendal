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

module WriterTest (writerTests) where

import Control.Monad.IO.Class (MonadIO, liftIO)
import qualified Data.ByteString.Char8 as BS8
import OpenDAL
import Test.Tasty
import Test.Tasty.HUnit

writerTests :: TestTree
writerTests =
  testGroup
    "Writer Tests"
    [ testCase "testWriterSequentialWrites" testWriterSequentialWrites,
      testCase "testWriterLargeData" testWriterLargeData,
      testCase "testWriterEmptyData" testWriterEmptyData,
      testCase "testWriterBinaryData" testWriterBinaryData
    ]

testWriterSequentialWrites :: Assertion
testWriterSequentialWrites = do
  Right op <- newOperator "memory"
  isExistOpRaw op "sequential-test" ?= Right False
  Right writer <- writerOpRaw op "sequential-test" defaultWriterOption
  
  -- Write in multiple chunks
  writerWrite writer "Line 1\n" ?= Right ()
  writerWrite writer "Line 2\n" ?= Right ()
  writerWrite writer "Line 3\n" ?= Right ()
  
  Right meta <- writerClose writer
  mContentLength meta @?= 21
  
  -- Verify content
  isExistOpRaw op "sequential-test" ?= Right True
  readOpRaw op "sequential-test" ?= Right "Line 1\nLine 2\nLine 3\n"

testWriterLargeData :: Assertion
testWriterLargeData = do
  Right op <- newOperator "memory"
  Right writer <- writerOpRaw op "large-data-test" defaultWriterOption
  
  let chunks = [BS8.replicate 1024 c | c <- take 1024 (cycle ['A' .. 'Z'])]
      expected = BS8.concat chunks
  mapM_ (\chunk -> writerWrite writer chunk ?= Right ()) chunks
  Right meta <- writerClose writer
  mContentLength meta @?= 1024 * 1024
  Right content <- readOpRaw op "large-data-test"
  assertBool "chunked write changed the payload" (content == expected)
  writeOpRaw op "direct-test" expected ?= Right ()
  Right direct <- readOpRaw op "direct-test"
  assertBool "direct write changed the payload" (direct == expected)

testWriterEmptyData :: Assertion
testWriterEmptyData = do
  Right op <- newOperator "memory"
  Right writer <- writerOpRaw op "empty-test" defaultWriterOption
  
  -- Write empty data
  writerWrite writer "" ?= Right ()
  
  Right meta <- writerClose writer
  mContentLength meta @?= 0
  
  -- Verify content
  readOpRaw op "empty-test" ?= Right ""

testWriterBinaryData :: Assertion
testWriterBinaryData = do
  Right op <- newOperator "memory"
  Right writer <- writerOpRaw op "binary-test" defaultWriterOption
  
  -- Write binary data (all bytes 0-255)
  let binaryData = BS8.pack ['\0'..'\255']
  writerWrite writer binaryData ?= Right ()
  
  Right meta <- writerClose writer
  mContentLength meta @?= 256
  
  -- Verify content
  Right content <- readOpRaw op "binary-test"
  content @?= binaryData

-- helper function

(?=) :: (MonadIO m, Eq a, Show a) => m a -> a -> m ()
result ?= except = result >>= liftIO . (@?= except) 