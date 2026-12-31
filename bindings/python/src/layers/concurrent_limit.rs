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

use super::Layer;
use super::PythonLayer;
use crate::*;
use opendal::Operator;

/// A layer that limits the number of concurrent operations.
///
/// Notes
/// -----
/// Operators that reuse this layer share its permits. Operations with a
/// dedicated limit use only their own permits. All other operations share
/// the default permits, so total concurrency can exceed ``limit``.
#[pyclass(module = "opendal.layers", extends = Layer)]
#[derive(Clone)]
pub struct ConcurrentLimitLayer(ocore::layers::ConcurrentLimitLayer);

impl PythonLayer for ConcurrentLimitLayer {
    fn layer(&self, op: Operator) -> Operator {
        op.layer(self.0.clone())
    }
}
#[pymethods]
impl ConcurrentLimitLayer {
    /// Create a new ConcurrentLimitLayer.
    ///
    /// Parameters
    /// ----------
    /// limit : int
    ///     Number of permits shared by operations without a dedicated limit.
    /// read_permits : Optional[int]
    ///     Dedicated read permits. If omitted, reads share ``limit``.
    /// write_permits : Optional[int]
    ///     Dedicated write permits. If omitted, writes share ``limit``.
    /// list_permits : Optional[int]
    ///     Dedicated list permits. If omitted, listings share ``limit``.
    ///
    /// Returns
    /// -------
    /// ConcurrentLimitLayer
    ///
    /// Raises
    /// ------
    /// ConfigInvalid
    ///     If ``limit`` or any supplied permit count is ``0``.
    #[new]
    #[pyo3(signature = (
        limit,
        read_permits = None,
        write_permits = None,
        list_permits = None
    ))]
    fn new(
        py: Python,
        limit: usize,
        read_permits: Option<usize>,
        write_permits: Option<usize>,
        list_permits: Option<usize>,
    ) -> PyResult<PyClassInitializer<Self>> {
        for (name, permits) in [
            ("limit", Some(limit)),
            ("read_permits", read_permits),
            ("write_permits", write_permits),
            ("list_permits", list_permits),
        ] {
            if permits == Some(0) {
                return Err(ConfigInvalid::new_err(format!(
                    "{name} must be greater than 0"
                )));
            }
        }

        let mut layer = ocore::layers::ConcurrentLimitLayer::new(limit);
        if let Some(permits) = read_permits {
            layer = layer.with_read_concurrent_limit(permits);
        }
        if let Some(permits) = write_permits {
            layer = layer.with_write_concurrent_limit(permits);
        }
        if let Some(permits) = list_permits {
            layer = layer.with_list_concurrent_limit(permits);
        }

        let constructor_args = match (read_permits, write_permits, list_permits) {
            (None, None, None) => (limit,).into_pyobject(py)?.unbind(),
            _ => (limit, read_permits, write_permits, list_permits)
                .into_pyobject(py)?
                .unbind(),
        };
        let concurrent_limit = Self(layer);
        let class = PyClassInitializer::from(Layer {
            inner: Box::new(concurrent_limit.clone()),
            constructor_args,
        })
        .add_subclass(concurrent_limit);

        Ok(class)
    }
}
