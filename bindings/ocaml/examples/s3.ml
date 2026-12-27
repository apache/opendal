(*
   Licensed to the Apache Software Foundation (ASF) under one
   or more contributor license agreements.  See the NOTICE file
   distributed with this work for additional information
   regarding copyright ownership.  The ASF licenses this file
   to you under the Apache License, Version 2.0 (the
   "License"); you may not use this file except in compliance
   with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing,
   software distributed under the License is distributed on an
   "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
   KIND, either express or implied.  See the License for the
   specific language governing permissions and limitations
   under the License.
*)

(* ANCHOR: quickstart *)
open Opendal

let or_fail = function Ok value -> value | Error message -> failwith message

let () =
  let options = [ ("region", "us-east-1") ] in
  let op =
    or_fail (Operator.from_uri ~options "s3://my-bucket/opendal-quickstart/")
  in
  let path = "hello.txt" in
  or_fail (Operator.write op path (Bytes.of_string "Hello, OpenDAL!"));
  let content = or_fail (Operator.read op path) in
  content |> Array.to_seq |> Bytes.of_seq |> Bytes.to_string |> print_endline
(* ANCHOR_END: quickstart *)
