// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::io::IsTerminal;

use logforth::filter::rustlog::RustLogFilterBuilder;
use logforth::layout::TextLayout;
use logforth::starter_log::LogStarter;

/// Install a logging preset with the workspace harnesses' terminal and filter behavior.
pub fn init(starter: LogStarter) {
    let spec = std::env::var("RUST_LOG").unwrap_or_default();
    // Keep valid directives when Logforth rejects part of the specification.
    let filter = RustLogFilterBuilder::from_spec(&spec).unwrap_or_else(|_| {
        let mut directives = Vec::new();
        for directive in spec.split(',') {
            match RustLogFilterBuilder::from_spec(directive) {
                Ok(_) => directives.push(directive),
                Err(err) => eprintln!("warning: {err}, ignoring it"),
            }
        }
        RustLogFilterBuilder::from_spec(directives.join(",")).expect("validated log directives")
    });

    // Logforth 0.30 used stdout to detect color support, including for stderr logs.
    let force_color = std::env::var("CLICOLOR_FORCE").is_ok_and(|value| value != "0");
    let color = force_color
        || (std::io::stdout().is_terminal()
            && std::env::var("NO_COLOR").is_err()
            && !std::env::var("CLICOLOR").is_ok_and(|value| value == "0"));
    let layout = TextLayout::default();
    let layout = if color { layout } else { layout.no_color() };

    let _ = starter.filter(filter.build()).layout(layout).try_install();
}
