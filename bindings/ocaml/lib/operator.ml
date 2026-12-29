(*
   Licensed to the Apache Software Foundation (ASF) under one
   or more contributor license agreements.  See the NOTICE file
   distributed with this work for additional information
   regarding copyright ownership.  The ASF licenses this file
   to you under the Apache License, Version 2.0 (the
   "License")you may not use this file except in compliance
   with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing,
   software distributed under the License is distributed on an
   "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
   KIND, either express or implied.  See the License for the
   specific language governing permissions and limitations
   under the License.
*)

(** Core operator functions *)
let new_operator = Opendal_core.Operator.operator

let from_uri ?(options = []) uri = new_operator uri options
let list = Opendal_core.Operator.blocking_list
let lister = Opendal_core.Operator.blocking_lister
let stat = Opendal_core.Operator.blocking_stat
let is_exist = Opendal_core.Operator.blocking_is_exist
let create_dir = Opendal_core.Operator.blocking_create_dir
let read = Opendal_core.Operator.blocking_read
let reader = Opendal_core.Operator.blocking_reader
let write = Opendal_core.Operator.blocking_write
let writer = Opendal_core.Operator.blocking_writer
let copy = Opendal_core.Operator.blocking_copy
let rename = Opendal_core.Operator.blocking_rename

let delete ?(recursive = false) operator path =
  Opendal_core.Operator.blocking_delete operator path recursive

let remove = Opendal_core.Operator.blocking_remove
let check = Opendal_core.Operator.blocking_check
let info = Opendal_core.Operator.operator_info

(** Reader module for reading data *)
module Reader = struct
  let pread = Opendal_core.Operator.reader_pread
end

(** Writer module for writing data *)
module Writer = struct
  let write = Opendal_core.Operator.writer_write
  let close = Opendal_core.Operator.writer_close
end

(** Lister module for streaming directory listings *)
module Lister = struct
  let next = Opendal_core.Operator.lister_next
end

module Metadata = Metadata
(** Metadata module for file/directory information *)

(** Entry module for directory entry information *)
module Entry = struct
  let path = Opendal_core.Operator.entry_path
  let name = Opendal_core.Operator.entry_name
  let metadata = Opendal_core.Operator.entry_metadata
end

(** OperatorInfo module for operator information *)
module OperatorInfo = struct
  let name = Opendal_core.Operator.operator_info_name
  let scheme = Opendal_core.Operator.operator_info_scheme
  let root = Opendal_core.Operator.operator_info_root
  let capability = Opendal_core.Operator.operator_info_capability
  let hints = Opendal_core.Operator.operator_info_hints
end

module Capability = Capability
(** Capability module for checking supported operations *)

module Hints = Hints
(** Storage properties of the composed operator. *)
