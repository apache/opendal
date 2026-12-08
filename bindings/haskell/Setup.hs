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

{-# LANGUAGE CPP #-}

import Data.Maybe
import qualified Distribution.PackageDescription as PD
import Distribution.Simple
import Distribution.Simple.LocalBuildInfo
import Distribution.Simple.Setup
import Distribution.Simple.Utils
#if MIN_VERSION_Cabal(3,14,0)
import Distribution.Utils.Path (makeSymbolicPath)
#endif
import Distribution.System
import Distribution.Verbosity (Verbosity)
import System.Directory
import System.FilePath ((</>), takeDirectory)
import System.Process

main :: IO ()
main =
  defaultMainWithHooks
    simpleUserHooks
      { confHook = rustConfHook,
        buildHook = rustBuildHook,
        postCopy = rustCopyHook
      }

rustConfHook :: (PD.GenericPackageDescription, PD.HookedBuildInfo) -> ConfigFlags -> IO LocalBuildInfo
rustConfHook (description, buildInfo) flags = do
  localBuildInfo <- confHook simpleUserHooks (description, buildInfo) flags
  let packageDescription = localPkgDescr localBuildInfo
      library = fromJust $ PD.library packageDescription
      libraryBuildInfo = PD.libBuildInfo library
      installDir = dynlibdir $ absoluteInstallDirs packageDescription localBuildInfo NoCopyDest
  -- Cabal checks the native dependency when configuration completes.
  buildRust (fromFlag $ configVerbosity flags) localBuildInfo
  dir <- getLibDir (withProfLib localBuildInfo)
  let rpathOptions = case hostPlatform localBuildInfo of
        Platform _ Windows -> []
        _ -> map ("-Wl,-rpath," ++) [dir, installDir]
  return
    localBuildInfo
      { localPkgDescr =
          packageDescription
            { PD.library =
                Just $
                  library
                    { PD.libBuildInfo =
                        libraryBuildInfo
                          { PD.extraLibDirs =
#if MIN_VERSION_Cabal(3,14,0)
                              makeSymbolicPath dir : PD.extraLibDirs libraryBuildInfo,
#else
                              dir : PD.extraLibDirs libraryBuildInfo,
#endif
                            PD.extraLibs = "opendal_hs" : PD.extraLibs libraryBuildInfo,
                            PD.ldOptions = rpathOptions ++ PD.ldOptions libraryBuildInfo
                          }
                    }
            }
      }

rustBuildHook :: PD.PackageDescription -> LocalBuildInfo -> UserHooks -> BuildFlags -> IO ()
rustBuildHook pkg_descr lbi hooks flags = do
  buildRust (fromFlag $ buildVerbosity flags) lbi
  buildHook simpleUserHooks pkg_descr lbi hooks flags

rustCopyHook :: Args -> CopyFlags -> PD.PackageDescription -> LocalBuildInfo -> IO ()
rustCopyHook _ flags pkg_descr lbi = do
  buildLibDir <- getLibDir (withProfLib lbi)
  let installDir = dynlibdir $ absoluteInstallDirs pkg_descr lbi (fromFlag $ copyDest flags)
      libraryName = getDynamicLibName lbi
  createDirectoryIfMissing True installDir
  copyFile (buildLibDir </> libraryName) (installDir </> libraryName)

buildRust :: Verbosity -> LocalBuildInfo -> IO ()
buildRust verbosity lbi = do
  let profileArgs = if withProfLib lbi then ["--release"] else []
      cargoArgs = case hostPlatform lbi of
        -- Cabal copies the dylib to the store. Its install name must resolve there.
        Platform _ OSX ->
          ["rustc"] ++ profileArgs ++ ["--", "-Clink-arg=-Wl,-install_name,@rpath/" ++ getDynamicLibName lbi]
        _ -> "build" : profileArgs
#if MIN_VERSION_Cabal(3,14,0)
  rawSystemExit verbosity Nothing "cargo" cargoArgs
#else
  rawSystemExit verbosity "cargo" cargoArgs
#endif

getLibDir :: Bool -> IO FilePath
getLibDir isRelease = do
  cargoPath <- readProcess "cargo" ["locate-project", "--workspace", "--message-format=plain"] ""
  let profile = if isRelease then "release" else "debug"
  return $ takeDirectory cargoPath </> "target" </> profile

getDynamicLibName :: LocalBuildInfo -> FilePath
getDynamicLibName lbi =
  let Platform _ os = hostPlatform lbi
   in case os of
        OSX -> "libopendal_hs.dylib"
        Linux -> "libopendal_hs.so"
        Windows -> "opendal_hs.dll"
        _ -> error "Unsupported OS"
