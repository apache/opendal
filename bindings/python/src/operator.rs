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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyTypeError;
use pyo3::exceptions::PyValueError;
use pyo3::types::PyBytes;
use pyo3::types::PyDelta;
use pyo3::types::PyDict;
use pyo3::types::PyFloat;
use pyo3::types::PyList;
use pyo3::types::PySequence;
use pyo3::types::PyString;
use pyo3::types::PyTuple;
use pyo3::types::PyType;

use crate::options::parse_write_checksum;
use crate::runtime::{check_runtime_process, future_into_py, get_runtime};
use crate::*;

enum OpenMode {
    Read,
    Write,
    Append,
    Create,
}

impl OpenMode {
    fn parse(mode: &str, abort_on_error: bool) -> PyResult<Self> {
        match mode {
            "r" | "rb" | "br" if abort_on_error => Err(PyTypeError::new_err(
                "abort_on_error=True requires a write, append, or create mode",
            )),
            "r" | "rb" | "br" => Ok(Self::Read),
            "w" | "wb" | "bw" => Ok(Self::Write),
            "a" | "ab" | "ba" => Ok(Self::Append),
            "x" | "xb" | "bx" => Ok(Self::Create),
            _ => Err(PyValueError::new_err(format!(
                "unsupported file mode {mode:?}. Use 'r', 'w', 'a', or 'x' with an optional 'b' for binary I/O"
            ))),
        }
    }

    fn apply_write_options(&self, options: &mut WriteOptions) -> PyResult<()> {
        match self {
            Self::Read | Self::Write => {}
            Self::Append => {
                if options.append == Some(false) {
                    return Err(PyValueError::new_err(
                        "append file mode cannot be combined with append=False",
                    ));
                }
                if options.if_not_exists == Some(true) {
                    return Err(PyValueError::new_err(
                        "append file mode cannot be combined with if_not_exists=True",
                    ));
                }
                options.append = Some(true);
            }
            Self::Create => {
                if options.if_not_exists == Some(false) {
                    return Err(PyValueError::new_err(
                        "create file mode cannot be combined with if_not_exists=False",
                    ));
                }
                if options.append == Some(true) {
                    return Err(PyValueError::new_err(
                        "create file mode cannot be combined with append=True",
                    ));
                }
                options.if_not_exists = Some(true);
            }
        }
        Ok(())
    }
}

fn build_operator(scheme: &str, map: HashMap<String, String>) -> PyResult<ocore::Operator> {
    let op = ocore::Operator::via_iter(scheme, map).map_err(format_pyerr)?;
    Ok(op)
}

fn build_blocking_operator(
    scheme: &str,
    map: HashMap<String, String>,
) -> PyResult<ocore::blocking::Operator> {
    let op = ocore::Operator::via_iter(scheme, map).map_err(format_pyerr)?;

    let runtime = get_runtime()?;
    let _guard = runtime.enter();
    let op = ocore::blocking::Operator::new(op).map_err(format_pyerr)?;
    Ok(op)
}

fn build_operator_from_uri(uri: &str, map: HashMap<String, String>) -> PyResult<ocore::Operator> {
    let op = ocore::Operator::from_uri((uri, map)).map_err(format_pyerr)?;
    Ok(op)
}

fn build_blocking_operator_from_uri(
    uri: &str,
    map: HashMap<String, String>,
) -> PyResult<ocore::blocking::Operator> {
    let op = build_operator_from_uri(uri, map)?;

    let runtime = get_runtime()?;
    let _guard = runtime.enter();
    let op = ocore::blocking::Operator::new(op).map_err(format_pyerr)?;
    Ok(op)
}

fn normalize_scheme(raw: &str) -> String {
    raw.trim().to_ascii_lowercase().replace('_', "-")
}

fn type_defines_fspath(ty: &Bound<'_, PyType>) -> PyResult<bool> {
    // Python's implicit special method lookup searches the MRO before binding
    // the descriptor. Read type's built-in descriptors to bypass metaclass hooks.
    let type_namespace = ty.py().get_type::<PyType>().getattr("__dict__")?;
    let mro = type_namespace
        .get_item("__mro__")?
        .call_method1("__get__", (ty,))?
        .cast_into::<PyTuple>()?;
    let dict = type_namespace.get_item("__dict__")?;
    for base in mro {
        let namespace = dict.call_method1("__get__", (base,))?;
        if namespace.contains("__fspath__")? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn extract_delete_entries(
    paths: &Bound<'_, PyAny>,
) -> PyResult<Vec<(String, ocore::options::DeleteOptions)>> {
    // A scalar path must not become an iterable of characters or components.
    if paths.is_instance_of::<PyString>()
        || paths.is_instance_of::<PyBytes>()
        || paths.hasattr("__fspath__")?
    {
        return Err(PyTypeError::new_err(
            "delete_many requires an iterable of paths, not a single path",
        ));
    }

    paths
        .try_iter()?
        .map(|entry| {
            let entry = entry?;
            let is_pair = entry.is_exact_instance_of::<PyTuple>()
                || (entry.is_instance_of::<PyTuple>() && !type_defines_fspath(&entry.get_type())?);
            let (path, opts) = if is_pair {
                let (path, opts): (PathBuf, Bound<'_, PyDict>) = entry.extract()?;
                (path, DeleteOptions::from_entry(&opts)?.into())
            } else {
                (entry.extract::<PathBuf>()?, Default::default())
            };
            Ok((path.to_string_lossy().into_owned(), opts))
        })
        .collect()
}

fn extract_compose_sources(
    sources: &Bound<'_, PyAny>,
) -> PyResult<Vec<(String, ocore::options::ComposeSourceOptions)>> {
    // A single source must not become an iterable of characters, components,
    // or keys.
    if sources.is_instance_of::<PyString>()
        || sources.is_instance_of::<PyBytes>()
        || sources.is_instance_of::<PyDict>()
        || sources.hasattr("__fspath__")?
    {
        return Err(PyTypeError::new_err(
            "compose requires an iterable of sources, not a single source",
        ));
    }

    sources
        .try_iter()?
        .map(|source| {
            let source = source?;
            let is_source_dict = source.is_exact_instance_of::<PyDict>()
                || (source.is_instance_of::<PyDict>() && !type_defines_fspath(&source.get_type())?);
            let (path, opts) = if is_source_dict {
                let (path, opts) = ComposeSourceOptions::from_source(source.cast::<PyDict>()?)?;
                (path, opts.into())
            } else {
                (source.extract::<PathBuf>()?, Default::default())
            };
            Ok((path.to_string_lossy().into_owned(), opts))
        })
        .collect()
}

fn config_scalar_to_string(value: &Bound<PyAny>) -> PyResult<String> {
    let py = value.py();
    // `bool` must be checked before `i128` because a Python `bool` also
    // extracts as an integer.
    if let Ok(s) = value.extract::<String>() {
        Ok(s)
    } else if let Ok(b) = value.extract::<bool>() {
        Ok(if b { "true" } else { "false" }.to_string())
    } else if let Ok(i) = value.extract::<i128>() {
        Ok(i.to_string())
    } else if let Ok(float) = value.cast::<PyFloat>() {
        let float = float.value();
        if !float.is_finite() {
            return Err(ConfigInvalid::new_err("config floats must be finite"));
        }
        Ok(float.to_string())
    } else if let Ok(delta) = value.cast::<PyDelta>() {
        // Use the base descriptors so the stable ABI reads the stored components
        // even if a timedelta subclass overrides the attributes.
        let delta_type = py.get_type::<PyDelta>();
        let component = |name: &str| -> PyResult<i128> {
            delta_type
                .getattr(name)?
                .call_method1("__get__", (delta,))?
                .extract()
        };
        let micros = component("days")? * 86_400_000_000
            + component("seconds")? * 1_000_000
            + component("microseconds")?;
        Ok(format!("{micros}us"))
    } else if value.cast::<PyDict>().is_ok() {
        Err(Unsupported::new_err(
            "a dict config value is accepted only for a service's map-valued options, such as S3Config.assume_role_session_tags",
        ))
    } else if value.hasattr(pyo3::intern!(py, "__fspath__"))? {
        let fspath = py
            .import(pyo3::intern!(py, "os"))?
            .getattr(pyo3::intern!(py, "fspath"))?
            .call1((value,))?;
        if let Ok(path) = fspath.extract::<String>() {
            Ok(path)
        } else {
            Err(Unsupported::new_err(
                "unsupported config value type; pass a str, bool, int, finite float, datetime.timedelta, os.PathLike, or list of those",
            ))
        }
    } else {
        Err(Unsupported::new_err(
            "unsupported config value type; pass a str, bool, int, finite float, datetime.timedelta, os.PathLike, or list of those",
        ))
    }
}

/// Convert a `dict` given for a service's map-valued option into the JSON
/// object string core parses for map options. Keys are sorted so equal dicts
/// store the same string.
fn config_map_to_json(dict: &Bound<PyDict>) -> PyResult<String> {
    let mut map = BTreeMap::new();
    for (key, value) in dict.iter() {
        let (Ok(key), Ok(value)) = (key.extract::<String>(), value.extract::<String>()) else {
            return Err(Unsupported::new_err(
                "a dict config value must map str keys to str values",
            ));
        };
        // Only reachable with `str` subclasses whose `__eq__`/`__hash__`
        // differ from their string content.
        if map.insert(key, value).is_some() {
            return Err(ConfigInvalid::new_err("a dict config value repeats a key"));
        }
    }
    serde_json::to_string(&map).map_err(|e| Unexpected::new_err(e.to_string()))
}

/// Convert a config value into the string form core's config deserializer
/// consumes.
///
/// Accepts the native types the `opendal.config` TypedDicts declare: `str`,
/// `bool`, `int`, finite `float`, `datetime.timedelta`, `os.PathLike[str]`,
/// and flat `list`/`tuple` of those (`,`-joined, as core parses `Vec`). Nested
/// collections and mappings have no flat-map form and are rejected; a service's
/// map-valued options go through [`config_map_to_json`] instead.
fn config_value_to_string(value: &Bound<PyAny>) -> PyResult<String> {
    if let Ok(list) = value.cast::<PyList>() {
        let parts = list
            .iter()
            .map(|item| config_scalar_to_string(&item))
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(parts.join(","));
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        let parts = tuple
            .iter()
            .map(|item| config_scalar_to_string(&item))
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(parts.join(","));
    }
    config_scalar_to_string(value)
}

/// Lower the service dict, context providers, and ordered layer configs to the
/// same flat map used for registry loading and pickle reconstruction.
fn extract_typed_config(
    config: &Bound<PyAny>,
    context: Option<&Bound<PyDict>>,
    layers: Option<&Bound<PySequence>>,
) -> PyResult<(String, HashMap<String, String>)> {
    let dict = config.cast::<PyDict>().map_err(|_| {
        Unsupported::new_err(
            "from_config expects an opendal.config.ServiceConfig \
             (a dict with a 'scheme' key, e.g. S3Config(scheme=\"s3\", ...))",
        )
    })?;

    let scheme = dict
        .get_item("scheme")?
        .ok_or_else(|| Unsupported::new_err("config is missing the required 'scheme' key"))?
        .extract::<String>()?;

    // Core matches the scheme and option keys case-insensitively.
    let map_fields = crate::services::map_config_fields(&normalize_scheme(&scheme));
    let mut map = HashMap::with_capacity(dict.len());
    for (k, v) in dict.iter() {
        let key = k.extract::<String>()?;
        if key != "scheme" {
            let value = match v.cast::<PyDict>() {
                Ok(field) if map_fields.contains(&key.to_ascii_lowercase().as_str()) => {
                    config_map_to_json(field)?
                }
                _ => config_value_to_string(&v)?,
            };
            map.insert(key, value);
        }
    }

    if let Some(context) = context {
        for (name, options) in context.iter() {
            let name = name.extract::<String>()?;
            for (key, value) in options.cast::<PyDict>()?.iter() {
                let key = key.extract::<String>()?;
                map.insert(
                    format!("context.{name}.{key}"),
                    config_value_to_string(&value)?,
                );
            }
        }
    }

    if let Some(layers) = layers {
        if layers.is_instance_of::<PyString>() || layers.is_instance_of::<PyBytes>() {
            return Err(PyTypeError::new_err(
                "layers must be a sequence of config dicts",
            ));
        }
        let mut names = Vec::new();
        for layer in layers.try_iter()? {
            let layer = layer?;
            let options = layer.cast::<PyDict>()?;
            let name = options
                .get_item("name")?
                .ok_or_else(|| ConfigInvalid::new_err("layer config requires a 'name' key"))?
                .extract::<String>()?;
            let name = name.trim_ascii();
            if name.is_empty() || name.contains(',') {
                return Err(ConfigInvalid::new_err("expected one name per layer config"));
            }
            for (key, value) in options.iter() {
                let key = key.extract::<String>()?;
                if key != "name" {
                    map.insert(
                        format!("layer.{name}.{key}"),
                        config_value_to_string(&value)?,
                    );
                }
            }
            names.push(name.to_owned());
        }
        map.insert("layers".to_string(), names.join(","));
    }

    Ok((scheme, map))
}

// Only pickle reconstruction accepts the pre-0.49 schemes. Store the migrated
// options so a subsequent pickle no longer depends on the legacy spelling.
fn migrate_pickled_s3_preset(
    base: &str,
    map: HashMap<String, String>,
) -> PyResult<(String, HashMap<String, String>)> {
    let scheme = base
        .split_once("://")
        .map_or(base, |(scheme, _)| scheme)
        .to_ascii_lowercase();
    let provider = match scheme.as_str() {
        "b2-s3" | "cos-s3" | "obs-s3" | "oss-s3" => scheme.trim_end_matches("-s3"),
        "swift-s3api" => "swift",
        "ceph-rgw" | "garage" | "minio" | "rustfs" | "seaweedfs" | "exoscale" | "hetzner"
        | "ionos" | "ovhcloud" | "qingstor" | "scaleway" | "spaces" | "wasabi" => &scheme,
        "akamai" | "gcs-s3" | "ibm-cos" | "idrive-e2" | "lakefs-s3" | "neon" | "storj"
        | "tigris" | "tos-s3" => "custom",
        _ => return Ok((base.to_owned(), map)),
    };
    let uri = ocore::OperatorUri::new(base, map).map_err(format_pyerr)?;
    let mut options = uri.options().clone();
    // The old configs decoded empty optional values as None. Apply that rule
    // after keyword arguments override the URI and before choosing defaults.
    for key in [
        "endpoint",
        "region",
        "location",
        "datacenter",
        "enable_virtual_host_style",
    ] {
        if options.get(key).is_some_and(String::is_empty) {
            options.remove(key);
        }
    }
    if let Some(bucket) = uri.name() {
        options.insert("bucket".into(), bucket.into());
    }
    if let Some(root) = uri.root() {
        options.insert("root".into(), root.into());
    }
    options.insert("provider".into(), provider.into());
    match scheme.as_str() {
        "exoscale" | "qingstor" => {
            if let Some(zone) = options.remove("zone") {
                options.insert("region".into(), zone);
            }
        }
        "hetzner" | "spaces" => {
            let (field, suffix) = if scheme == "hetzner" {
                ("location", "your-objectstorage.com")
            } else {
                ("datacenter", "digitaloceanspaces.com")
            };
            if let Some(location) = options.remove(field) {
                if !options.contains_key("endpoint") && !options.contains_key("region") {
                    options.insert("region".into(), location);
                    return Ok(("s3".into(), options));
                }
                if !options.contains_key("endpoint") {
                    if !location
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                        || location.is_empty()
                        || location.len() > 63
                        || location.starts_with('-')
                        || location.ends_with('-')
                    {
                        return Err(PyValueError::new_err("invalid storage location"));
                    }
                    options.insert("endpoint".into(), format!("https://{location}.{suffix}"));
                }
                options.entry("region".into()).or_insert_with(|| {
                    if scheme == "spaces" {
                        "us-east-1".into()
                    } else {
                        location
                    }
                });
            } else if scheme == "spaces" {
                options
                    .entry("region".into())
                    .or_insert_with(|| "us-east-1".into());
            }
        }
        _ if provider == "custom" => {
            if matches!(scheme.as_str(), "akamai" | "tos-s3" | "tigris") {
                options
                    .entry("enable_virtual_host_style".into())
                    .or_insert_with(|| "true".into());
            }
            let region = match scheme.as_str() {
                "gcs-s3" | "tigris" => {
                    let endpoint = if scheme == "gcs-s3" {
                        "https://storage.googleapis.com"
                    } else {
                        "https://t3.storage.dev"
                    };
                    options
                        .entry("endpoint".into())
                        .or_insert_with(|| endpoint.into());
                    "auto"
                }
                "ibm-cos" => "us-standard",
                "neon" | "tos-s3" => {
                    if scheme == "neon"
                        && !options.contains_key("region")
                        && let Some(endpoint) = options.get("endpoint")
                    {
                        let endpoint =
                            ocore::raw::parse_http_endpoint_url(endpoint).map_err(format_pyerr)?;
                        if endpoint.scheme() == "https"
                            && let Some(region) = endpoint
                                .host_str()
                                .and_then(|host| host.strip_suffix(".aws.neon.tech"))
                                .and_then(|host| host.split_once(".storage."))
                                .and_then(|(_, suffix)| suffix.split_once('.'))
                                .map(|(_, region)| region)
                        {
                            options.insert("region".into(), region.into());
                        }
                    }
                    return Ok(("s3".into(), options));
                }
                _ => "us-east-1",
            };
            options
                .entry("region".into())
                .or_insert_with(|| region.into());
        }
        _ => {}
    }
    Ok(("s3".into(), options))
}

/// Rebuild a blocking [`Operator`] while unpickling.
///
/// Routes through `from_uri`, not the scheme-based `__new__`, whose scheme
/// normalization would corrupt a URI held in `__scheme`. Bare schemes work too:
/// the core resolves both through the same path.
#[pyfunction(signature = (scheme, map, layers=Vec::new()))]
pub fn _reconstruct_operator(
    py: Python,
    scheme: &str,
    map: HashMap<String, String>,
    layers: Vec<Py<Layer>>,
) -> PyResult<Operator> {
    _reconstruct_async_operator(py, scheme, map, layers)?.to_operator(py)
}

/// Rebuild an `AsyncOperator` from its configuration and dynamic layers.
///
/// Older pickles supply only the scheme and map. Apply dynamic layers after
/// the declared layers, preserving repeated instances and their order.
#[pyfunction(signature = (scheme, map, layers=Vec::new()))]
pub fn _reconstruct_async_operator(
    py: Python,
    scheme: &str,
    map: HashMap<String, String>,
    layers: Vec<Py<Layer>>,
) -> PyResult<AsyncOperator> {
    let (scheme, map) = migrate_pickled_s3_preset(scheme, map)?;
    let mut core = build_operator_from_uri(&scheme, map.clone())?;
    for layer in &layers {
        core = layer.borrow(py).inner.layer(core);
    }
    Ok(AsyncOperator {
        core,
        __scheme: scheme,
        __map: map,
        layers,
    })
}

/// The blocking equivalent of `AsyncOperator`.
///
/// `Operator` is the entry point for all blocking APIs.
///
/// See also
/// --------
/// AsyncOperator
#[pyclass(module = "opendal.operator")]
pub struct Operator {
    core: ocore::blocking::Operator,
    __scheme: String,
    __map: HashMap<String, String>,
    // Python memoizes these objects across operators in the same pickle or
    // deepcopy, preserving the identity of shared concurrency limits.
    layers: Vec<Py<Layer>>,
}
#[pymethods]
impl Operator {
    /// Create a new blocking `Operator`.
    ///
    /// Parameters
    /// ----------
    /// scheme : str | Scheme
    ///     The scheme of the service.
    /// **kwargs : dict
    ///     The options for the service. Path-like values are converted to strings.
    ///
    /// Returns
    /// -------
    /// Operator
    ///     The new operator.
    #[new]
    #[pyo3(signature = (scheme: "str | Scheme", *, **kwargs: "str | PathLike[str]"))]
    pub fn new(
        scheme: Bound<PyAny>,
        kwargs: Option<HashMap<String, Bound<PyAny>>>,
    ) -> PyResult<Self> {
        let scheme = if let Ok(scheme_str) = scheme.extract::<&str>() {
            scheme_str.to_string()
        } else if let Ok(py_scheme) = scheme.extract::<Scheme>() {
            String::from(py_scheme)
        } else {
            return Err(Unsupported::new_err(
                "Invalid type for scheme, expected str or Scheme",
            ));
        };
        let scheme = normalize_scheme(&scheme);
        let map = kwargs
            .unwrap_or_default()
            .into_iter()
            .map(|(key, value)| {
                let value = value.extract::<String>().or_else(|_| {
                    value
                        .py()
                        .import("os")?
                        .getattr("fspath")?
                        .call1((&value,))?
                        .extract::<String>()
                })?;
                Ok((key, value))
            })
            .collect::<PyResult<HashMap<_, _>>>()?;

        Ok(Operator {
            core: build_blocking_operator(&scheme, map.clone())?,
            __scheme: scheme,
            __map: map,
            layers: Vec::new(),
        })
    }

    /// Create a new blocking `Operator` from a URI string.
    ///
    /// The URI encodes the scheme and configuration in a single string, e.g.
    /// ``memory://`` or ``s3://bucket/path?region=us-east-1``. The scheme must
    /// belong to a service enabled in this build. Encode service options as
    /// query parameters; use ``urllib.parse.urlencode`` when building the URI
    /// dynamically.
    ///
    /// Parameters
    /// ----------
    /// uri : str
    ///     The URI of the service, including any options as query parameters.
    /// **kwargs : dict
    ///     Overrides for URI options. Prefer the URI query string.
    ///
    /// Returns
    /// -------
    /// Operator
    ///     The new operator.
    ///
    /// Examples
    /// --------
    /// .. code-block:: python
    ///
    ///     from urllib.parse import urlencode
    ///     import opendal
    ///
    ///     op = opendal.Operator.from_uri("memory://")
    ///     query = urlencode({"region": "us-east-1"})
    ///     op = opendal.Operator.from_uri(f"s3://bucket/path?{query}")
    #[classmethod]
    #[pyo3(signature = (uri, **kwargs: "str"))]
    pub fn from_uri(
        _cls: &Bound<PyType>,
        uri: &str,
        kwargs: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let map = kwargs.unwrap_or_default();

        Ok(Operator {
            core: build_blocking_operator_from_uri(uri, map.clone())?,
            __scheme: uri.to_string(),
            __map: map,
            layers: Vec::new(),
        })
    }

    /// Create a new blocking `Operator` from typed configuration.
    ///
    /// A static type checker validates the service scheme and the options for
    /// the service, context, and layers. The binding converts non-string values
    /// such as booleans, integers, finite floats, durations, paths, and flat
    /// lists or tuples to the strings the registry consumes. For a service
    /// option that takes a map, such as ``S3Config.assume_role_session_tags``,
    /// a ``dict`` with ``str`` keys and values becomes a JSON object string.
    /// A ``dict`` for any other option, and values such as bytes, other
    /// mappings, and nested sequences, raise ``Unsupported``.
    ///
    /// Construction options are stored when pickling the operator and may
    /// include credentials. Pickle and copy restore these options before
    /// replaying layers added via ``.layer()`` in order.
    ///
    /// Parameters
    /// ----------
    /// config : ServiceConfig
    ///     A service configuration such as ``opendal.config.S3Config``.
    /// context : ContextConfig | None
    ///     Optional per-operator runtime settings, such as an HTTP proxy.
    /// layers : Sequence[LayerConfig] | None
    ///     Optional declarative layers, applied in sequence order.
    ///
    /// Returns
    /// -------
    /// Operator
    ///     The new operator.
    ///
    /// Examples
    /// --------
    /// .. code-block:: python
    ///
    ///     import opendal
    ///     from opendal.config import S3Config
    ///
    ///     op = opendal.Operator.from_config(
    ///         S3Config(scheme="s3", bucket="my-bucket")
    ///     )
    #[classmethod]
    #[pyo3(signature = (config: "ServiceConfig", *, context: "ContextConfig | None" = None, layers: "collections.abc.Sequence[LayerConfig] | None" = None))]
    pub fn from_config(
        _cls: &Bound<PyType>,
        config: &Bound<PyAny>,
        context: Option<&Bound<PyDict>>,
        layers: Option<&Bound<PySequence>>,
    ) -> PyResult<Self> {
        let (scheme, map) = extract_typed_config(config, context, layers)?;
        let scheme = normalize_scheme(&scheme);

        Ok(Operator {
            core: build_blocking_operator(&scheme, map.clone())?,
            __scheme: scheme,
            __map: map,
            layers: Vec::new(),
        })
    }

    /// Add a new layer to this operator.
    ///
    /// Pickle and copy preserve the order of all layers, including repeats.
    /// A shallow copy shares dynamic concurrency limits with the original.
    /// Operators pickled or deep-copied together share fresh limits if they
    /// shared them before. Spawned workers have separate counters.
    ///
    /// Parameters
    /// ----------
    /// layer : Layer
    ///     The layer to add.
    ///
    /// Returns
    /// -------
    /// Operator
    ///     A new operator with the layer added.
    pub fn layer(&self, py: Python, layer: Py<Layer>) -> PyResult<Self> {
        let op = layer.borrow(py).inner.layer(self.core.clone().into());
        let mut layers: Vec<_> = self.layers.iter().map(|l| l.clone_ref(py)).collect();
        layers.push(layer);

        let runtime = get_runtime()?;
        let _guard = runtime.enter();
        let op = ocore::blocking::Operator::new(op).map_err(format_pyerr)?;
        Ok(Self {
            core: op,
            __scheme: self.__scheme.clone(),
            __map: self.__map.clone(),
            layers,
        })
    }

    /// Open a file-like object for the given path.
    ///
    /// The returned file is a context manager and reads or writes bytes.
    /// Use `read()` to supply response header overrides when reading.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// mode : str
    ///     `"r"` to read, `"w"` to write (overwrite by default), `"a"` to append,
    ///     or `"x"` to create a new file. An optional `"b"` can appear before or
    ///     after the letter. All supported modes are binary; text modes such as
    ///     `"rt"` raise `ValueError`. Wrap the returned file with
    ///     `io.TextIOWrapper` to read or write text.
    /// abort_on_error : bool, optional
    ///     In write, append, or create mode, an exception escaping the `with`
    ///     block closes the handle and discards pending buffers. Set `True`
    ///     to also ask the service to abort the write.
    ///     Unsupported cleanup is ignored. Other cleanup errors add a note to
    ///     the original exception. Already visible data may remain. Normal exit
    ///     commits an unfinished write. Call `close()` to commit or `abort()`
    ///     to request cleanup explicitly.
    /// **kwargs
    ///     Additional options for the underlying reader or writer. In write and
    ///     create modes, `checksum` takes a `WriteChecksum`: `"any"`, a
    ///     `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
    ///     raw digest bytes. Omit `checksum` or pass `None` to use the service
    ///     default.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If `**kwargs` contains an unknown keyword argument, an option with a
    ///     non-`None` value that does not apply to `mode` or, like `limit`, to
    ///     `open()`, or a value that the option cannot take, such as a negative
    ///     `chunk` or `expires`.
    /// ValueError
    ///     If the mode is invalid or unsupported, including text (`"t"`) and
    ///     update (`"+"`) modes, or if the mode conflicts with `append` or
    ///     `if_not_exists` in `**kwargs`, or if `checksum` names an unknown
    ///     algorithm.
    /// ConfigInvalid
    ///     If the `checksum` digest has the wrong length for its algorithm.
    /// ConditionNotMatch
    ///     If create mode (`"x"`) targets an existing file, or another write
    ///     condition fails. The failure can surface from `write()`, `flush()`,
    ///     or `close()`.
    /// Unsupported
    ///     If the service does not support the requested read or write options,
    ///     including the requested checksum. Append writes cannot request an
    ///     algorithm name or a tuple.
    /// ChecksumMismatch
    ///     If the checksum fails verification. The failure can surface from
    ///     `write()`, `flush()`, or `close()`.
    /// OSError
    ///     In read mode, if reading fails, for example because the file is
    ///     missing or a condition fails. The failure surfaces from the file's
    ///     read methods, or from `seek()` when seeking from the end needs the
    ///     file size. With a positive `chunk`, no `size`, and no
    ///     `content_length_hint`, `open()` stats the file first and raises such
    ///     errors as `opendal.exceptions` classes itself.
    ///     In write, append, or create mode, if writing fails other than by a
    ///     failed condition. The failure surfaces from the file's `write()` or
    ///     `flush()`, while `close()` raises such errors as `opendal.exceptions`
    ///     classes.
    ///
    /// Returns
    /// -------
    /// File
    ///     A file-like object.
    #[pyo3(signature = (path, mode, *, abort_on_error=false, **kwargs: "Unpack[OpenKwargs]"))]
    pub fn open(
        &self,
        py: Python<'_>,
        path: PathBuf,
        mode: String,
        abort_on_error: bool,
        kwargs: Option<&Bound<PyDict>>,
    ) -> PyResult<File> {
        let mode = OpenMode::parse(&mode, abort_on_error)?;
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();

        if matches!(mode, OpenMode::Read) {
            let reader_opts = kwargs
                .map(ReadOptions::from_open_kwargs)
                .transpose()?
                .unwrap_or_default();
            check_runtime_process()?;
            let range = reader_opts.make_range();
            let r = py
                .detach(move || {
                    let reader = this.reader_options(&path, reader_opts.into())?;
                    reader.into_std_read(range)
                })
                .map_err(format_pyerr)?;
            Ok(File::new_reader(r))
        } else {
            let mut writer_opts = kwargs
                .map(WriteOptions::from_open_kwargs)
                .transpose()?
                .unwrap_or_default();
            mode.apply_write_options(&mut writer_opts)?;
            // Keep small writes coalesced without the std::io adapter when
            // neither the caller nor the service supplies a nonzero chunk size.
            if matches!(writer_opts.chunk, None | Some(0))
                && this.info().capability().write_multi_min_size().is_none()
            {
                writer_opts.chunk = Some(256 * 1024);
            }
            let runtime = get_runtime()?;
            let writer = py
                .detach(move || {
                    let op: ocore::Operator = this.into();
                    runtime
                        .handle()
                        .block_on(op.writer_options(&path, writer_opts.into()))
                })
                .map_err(format_pyerr)?;
            Ok(File::new_writer(writer, abort_on_error))
        }
    }

    /// Read all or a selected range of bytes from a file.
    ///
    /// A positive `prefetch` cannot be combined with `limit`, `content_type`,
    /// `cache_control`, or `content_disposition`. Combining them raises
    /// `ValueError`.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version of the file.
    /// concurrent : int, optional
    ///     The number of chunks to read concurrently. Has no effect without
    ///     `chunk`.
    /// chunk : int, optional
    ///     The size of each chunk.
    /// offset : int, optional
    ///     The byte offset to start reading from. Defaults to the start of
    ///     the file.
    /// prefetch : int, optional
    ///     The number of completed chunks that stop counting against
    ///     `concurrent` while they wait to be consumed, in a read with `chunk`
    ///     and a `concurrent` above one.
    /// size : int, optional
    ///     The number of bytes to read from `offset`. Defaults to the rest of
    ///     the file.
    /// limit : int, optional
    ///     The maximum number of bytes to return from `offset`. The read accepts
    ///     the end of the file before `limit` bytes. Raises `ConfigInvalid` with
    ///     a positive `chunk` or a `concurrent` above one.
    /// if_match : str, optional
    ///     The ETag of the file.
    /// if_none_match : str, optional
    ///     The ETag of the file.
    /// if_version_match : str, optional
    ///     Read only when the file has this exact version.
    /// if_version_not_match : str, optional
    ///     Read only when the file does not have this version.
    /// if_modified_since : datetime, optional
    ///     The last modified time of the file.
    /// if_unmodified_since : datetime, optional
    ///     The last modified time of the file.
    /// content_length_hint : int, optional
    ///     The known size of the file. A read with `chunk` and no `size` uses it
    ///     instead of first stating the file, so a hint below the real size
    ///     returns fewer bytes.
    /// content_type : str, optional
    ///     The Content-Type response header override, where supported.
    /// cache_control : str, optional
    ///     The Cache-Control response header override, where supported.
    /// content_disposition : str, optional
    ///     The Content-Disposition response header override, where supported.
    ///
    /// Returns
    /// -------
    /// bytes
    ///     The contents of the file as bytes.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        version=None,
        concurrent=None,
        chunk=None,
        offset=None,
        prefetch=None,
        size=None,
        limit=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_length_hint=None,
        content_type=None,
        cache_control=None,
        content_disposition=None) -> "bytes")]
    pub fn read<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        version: Option<String>,
        concurrent: Option<usize>,
        chunk: Option<usize>,
        offset: Option<u64>,
        prefetch: Option<usize>,
        size: Option<u64>,
        limit: Option<u64>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_length_hint: Option<u64>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let path = path.to_string_lossy().to_string();
        let opts = ReadOptions {
            version,
            concurrent,
            chunk,
            offset,
            prefetch,
            size,
            limit,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_modified_since,
            if_unmodified_since,
            content_length_hint,
            content_type,
            cache_control,
            content_disposition,
        };
        let use_prefetch_reader = opts.use_prefetch_reader()?;
        check_runtime_process()?;
        let this = self.core.clone();
        let buffer = py
            .detach(move || {
                if use_prefetch_reader {
                    let range = opts.make_range();
                    this.reader_options(&path, opts.into())?.read(range)
                } else {
                    this.read_options(&path, opts.into())
                }
            })
            .map_err(format_pyerr)?;

        Ok(buffer_into_py_bytes(py, buffer)?.into_any())
    }

    /// Write bytes to a file at the given path.
    ///
    /// This function will create a file if it does not exist, and will
    /// overwrite its contents if it does.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// bs : bytes
    ///     The contents to write to the file.
    /// append : bool, optional
    ///     Whether to append to the file instead of overwriting it.
    /// chunk : int, optional
    ///     The chunk size to use when writing the file.
    /// concurrent : int, optional
    ///     The number of writes to run concurrently. Without `chunk`, `write()`
    ///     passes its bytes to the service writer as one write, which only a
    ///     service that splits it internally can write concurrently.
    /// cache_control : str, optional
    ///     The cache control header to set on the file.
    /// content_type : str, optional
    ///     The content type header to set on the file.
    /// content_disposition : str, optional
    ///     The content disposition header to set on the file.
    /// content_encoding : str, optional
    ///     The content encoding header to set on the file.
    /// content_language : str, optional
    ///     The content language to set on the file, such as `fr-CA, en`.
    /// if_match : str, optional
    ///     The ETag to match when writing the file.
    /// if_none_match : str, optional
    ///     The ETag to not match when writing the file.
    /// if_version_match : str, optional
    ///     The version to match when writing the file.
    /// if_version_not_match : str, optional
    ///     The version to not match when writing the file.
    /// if_not_exists : bool, optional
    ///     Whether to fail if the file already exists.
    /// if_not_changed : Metadata, optional
    ///     Write only when the file still has the version or ETag that this
    ///     `Metadata` from `stat()` or `list()` recorded.
    /// user_metadata : dict, optional
    ///     The user metadata to set on the file.
    ///     Supplying a dictionary, including an empty one, requires
    ///     `op.capability().write_with_user_metadata`.
    /// expires : datetime.timedelta, optional
    ///     How long the file lives after the write commits. It overrides the
    ///     service's default TTL.
    /// checksum : WriteChecksum | None, optional
    ///     The checksum verification for this write: `"any"`, a
    ///     `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
    ///     raw digest bytes. See `WriteChecksum` for each form. Omit it or pass
    ///     `None` to use the service default.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If `checksum` is neither a str nor an `(algorithm, digest)` tuple.
    /// ValueError
    ///     If `checksum` names an unknown algorithm, or if `expires` is negative.
    /// ConfigInvalid
    ///     If `expires` is zero or too large for the service, if
    ///     `if_not_changed` holds neither a version nor a non-weak ETag, or if
    ///     the `checksum` digest has the wrong length for its algorithm.
    /// ConditionNotMatch
    ///     If `if_match`, `if_none_match`, `if_version_match`,
    ///     `if_version_not_match`, `if_not_exists`, or `if_not_changed` fails.
    /// Unsupported
    ///     If the service does not support `append`, `expires`, `user_metadata`,
    ///     a requested condition, or the requested checksum. Append writes
    ///     cannot request an algorithm name or a tuple.
    /// ChecksumMismatch
    ///     If the checksum fails verification.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, bs: "bytes", *,
        append= None,
        chunk = None,
        concurrent = None,
        cache_control = None,
        content_type = None,
        content_disposition = None,
        content_encoding = None,
        content_language = None,
        if_match = None,
        if_none_match = None,
        if_version_match = None,
        if_version_not_match = None,
        if_not_exists = None,
        if_not_changed = None,
        user_metadata = None,
        expires = None,
        checksum: "WriteChecksum | None" = None))]
    pub fn write(
        &self,
        py: Python<'_>,
        path: PathBuf,
        bs: &Bound<PyAny>,
        append: Option<bool>,
        chunk: Option<usize>,
        concurrent: Option<usize>,
        cache_control: Option<String>,
        content_type: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        content_language: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_exists: Option<bool>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        user_metadata: Option<HashMap<String, String>>,
        expires: Option<Duration>,
        checksum: Option<&Bound<PyAny>>,
    ) -> PyResult<()> {
        let path = path.to_string_lossy().to_string();
        let bs = py_bytes_like_into_buffer(bs)?;
        let opts = WriteOptions {
            append,
            chunk,
            concurrent,
            cache_control,
            content_type,
            content_disposition,
            content_encoding,
            content_language,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_exists,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            user_metadata,
            expires,
            checksum: checksum.map(parse_write_checksum).transpose()?,
        };

        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.write_options(&path, bs, opts.into()))
            .map(|_| ())
            .map_err(format_pyerr)
    }

    /// Get the metadata of a file at the given path.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version of the file.
    /// if_match : str, optional
    ///     The ETag of the file.
    /// if_none_match : str, optional
    ///     The ETag of the file.
    /// if_version_match : str, optional
    ///     Stat only when the file has this exact version.
    /// if_version_not_match : str, optional
    ///     Stat only when the file does not have this version.
    /// if_modified_since : datetime, optional
    ///     The last modified time of the file.
    /// if_unmodified_since : datetime, optional
    ///     The last modified time of the file.
    /// content_type : str, optional
    ///     The content type of the file.
    /// cache_control : str, optional
    ///     The cache control of the file.
    /// content_disposition : str, optional
    ///     The content disposition of the file.
    /// checksum : bool, optional
    ///     Request the service's full-object checksum when available.
    ///     Defaults to False. See `Metadata.checksum` for the returned value.
    ///
    /// Returns
    /// -------
    /// Metadata
    ///     The metadata of the file.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        version=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_type=None,
        cache_control=None,
        content_disposition=None,
        checksum=false))]
    pub fn stat(
        &self,
        py: Python<'_>,
        path: PathBuf,
        version: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
        checksum: bool,
    ) -> PyResult<Metadata> {
        let path = path.to_string_lossy().to_string();
        let opts = StatOptions {
            version,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_modified_since,
            if_unmodified_since,
            content_type,
            cache_control,
            content_disposition,
            checksum,
        };
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.stat_options(&path, opts.into()))
            .map_err(format_pyerr)
            .map(Metadata::new)
    }

    /// Copy a file from one path to another.
    ///
    /// Parameters
    /// ----------
    /// source : str
    ///     The path to the source file.
    /// target : str
    ///     The path to the target file.
    /// if_not_exists : bool, optional
    ///     If True, require `copy_with_if_not_exists` and raise `Unsupported`
    ///     if the service lacks it. Raise `ConditionNotMatch` if the target
    ///     already exists. Defaults to False, which allows overwriting.
    /// if_match : str, optional
    ///     Copy only when the target has this ETag.
    /// if_none_match : str, optional
    ///     Copy only when the target does not have this ETag.
    /// if_version_match : str, optional
    ///     Copy only when the target has this version.
    /// if_version_not_match : str, optional
    ///     Copy only when the target does not have this version.
    /// if_not_changed : Metadata, optional
    ///     Copy only when the target still has the version or ETag that this
    ///     `Metadata` from `stat()` or `list()` recorded.
    /// source_version : str, optional
    ///     The version of the source file to copy.
    /// replace_metadata : bool, optional
    ///     Replace the target's metadata set and allow same-path copy. Defaults
    ///     to False. Set True to supply metadata options or to clear all copied
    ///     metadata. Requires `copy_with_replace_metadata`.
    /// user_metadata : dict, optional
    ///     The complete user metadata of the target. Requires
    ///     `replace_metadata` and `copy_with_user_metadata`.
    /// content_type : str, optional
    ///     The requested Content-Type when replacing metadata (best effort).
    /// content_language : str, optional
    ///     The requested Content-Language when replacing metadata (best effort).
    /// content_disposition : str, optional
    ///     The requested Content-Disposition when replacing metadata (best effort).
    /// content_encoding : str, optional
    ///     The requested Content-Encoding when replacing metadata (best effort).
    ///     Copy does not re-encode the bytes.
    /// cache_control : str, optional
    ///     The requested Cache-Control when replacing metadata (best effort).
    /// source_content_length_hint : int, optional
    ///     The known size of the source file. Set it only when the source
    ///     cannot change, for example with `source_version`.
    /// concurrent : int, optional
    ///     The number of copy steps to run concurrently, where supported.
    /// chunk : int, optional
    ///     The size of each copy step, where the service copies in steps.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (source, target, *,
        if_not_exists=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_not_changed=None,
        source_version=None,
        replace_metadata=None,
        user_metadata=None,
        content_type=None,
        content_language=None,
        content_disposition=None,
        content_encoding=None,
        cache_control=None,
        source_content_length_hint=None,
        concurrent=None,
        chunk=None))]
    pub fn copy(
        &self,
        py: Python<'_>,
        source: PathBuf,
        target: PathBuf,
        if_not_exists: Option<bool>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        source_version: Option<String>,
        replace_metadata: Option<bool>,
        user_metadata: Option<HashMap<String, String>>,
        content_type: Option<String>,
        content_language: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        cache_control: Option<String>,
        source_content_length_hint: Option<u64>,
        concurrent: Option<usize>,
        chunk: Option<usize>,
    ) -> PyResult<()> {
        let source = source.to_string_lossy().to_string();
        let target = target.to_string_lossy().to_string();
        let opts = CopyOptions {
            if_not_exists,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            source_version,
            replace_metadata,
            user_metadata,
            content_type,
            content_language,
            content_disposition,
            content_encoding,
            cache_control,
            source_content_length_hint,
            concurrent,
            chunk,
        };
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.copy_options(&source, &target, opts.into()))
            .map(|_| ())
            .map_err(format_pyerr)
    }

    /// Compose complete source objects into `target` in iteration order.
    ///
    /// `sources` must not be empty, and `target` must not be one of the
    /// sources. Composition preserves every source object. It does not read
    /// source bytes through the client when the service supports native
    /// composition.
    ///
    /// Notes
    /// -----
    /// This method collects `sources` and converts each source before
    /// composition starts. A single path or `ComposeSource` is not accepted.
    ///
    /// Parameters
    /// ----------
    /// sources : Iterable[str | PathLike[str] | ComposeSource]
    ///     The source objects, in order. A `ComposeSource` dict holds a
    ///     `path` and the options of that source, such as
    ///     `{"path": path, "version": version}`, and raises `TypeError` for
    ///     an unknown key.
    /// target : str
    ///     The path of the composed object.
    /// cache_control : str, optional
    ///     The Cache-Control metadata of the target.
    /// content_type : str, optional
    ///     The Content-Type metadata of the target.
    /// content_disposition : str, optional
    ///     The Content-Disposition metadata of the target.
    /// content_encoding : str, optional
    ///     The Content-Encoding metadata of the target.
    /// user_metadata : dict, optional
    ///     The user metadata of the target.
    /// if_match : str, optional
    ///     Compose only when the target has this ETag.
    /// if_none_match : str, optional
    ///     Compose only when the target does not have this ETag.
    /// if_version_match : str, optional
    ///     Compose only when the target has this version.
    /// if_version_not_match : str, optional
    ///     Compose only when the target does not have this version.
    /// if_not_exists : bool, optional
    ///     Compose only when no target exists.
    /// if_not_changed : Metadata, optional
    ///     Compose only when the target still has the version or ETag that
    ///     this `Metadata` from `stat()` or `list()` recorded.
    /// concurrent : int, optional
    ///     The maximum number of backend composition tasks. Defaults to 1.
    ///
    /// Returns
    /// -------
    /// Metadata
    ///     The metadata of the composed object.
    ///
    /// Raises
    /// ------
    /// Unsupported
    ///     If the service does not support compose or an option that is set.
    /// ConfigInvalid
    ///     If `sources` is empty, or if an `if_not_changed` has neither a
    ///     version nor a non-weak ETag.
    /// ConditionNotMatch
    ///     If a target condition is false, or if an `if_not_changed`
    ///     conflicts with an explicit condition.
    /// IsSameFile
    ///     If `target` is one of the sources.
    /// IsADirectory
    ///     If `target` or a source is a directory path.
    ///
    /// Examples
    /// --------
    /// The examples keep scratch objects under a unique prefix. In `finally`,
    /// they delete the listed version of each scratch object, so neither a
    /// failure nor a versioned bucket leaves scratch data behind.
    ///
    /// Upload parts in parallel, then compose them into one object:
    ///
    /// .. code-block:: python
    ///
    ///     from concurrent.futures import ThreadPoolExecutor
    ///     from uuid import uuid4
    ///
    ///     scratch = f"upload/{uuid4()}/"
    ///     parts = [f"{scratch}{i:05}" for i in range(len(chunks))]
    ///     try:
    ///         with ThreadPoolExecutor() as pool:
    ///             list(pool.map(op.write, parts, chunks))
    ///         op.compose(parts, "data.bin")
    ///     finally:
    ///         listed = [e for e in op.list(scratch) if e.metadata.is_file]
    ///         op.delete_many([(e.path, {"version": e.metadata.version}) for e in listed])
    ///
    /// Compact small objects. `if_not_changed` composes the version that
    /// `list()` returned, and `version` deletes only that version, so a newer
    /// write to a source survives:
    ///
    /// .. code-block:: python
    ///
    ///     entries = [e for e in op.list("logs/day/") if e.metadata.is_file]
    ///     op.compose(
    ///         [{"path": e.path, "if_not_changed": e.metadata} for e in entries],
    ///         "logs/day.log",
    ///     )
    ///     op.delete_many([(e.path, {"version": e.metadata.version}) for e in entries])
    ///
    /// Append to an object. `target` cannot be a source, so compose a copy of
    /// the current version with the new bytes. `if_version_match` raises
    /// `ConditionNotMatch` if another writer changed the object first. It
    /// needs a version, because `None` composes without a condition:
    ///
    /// .. code-block:: python
    ///
    ///     from uuid import uuid4
    ///
    ///     version = op.stat("log").version
    ///     if version is None:
    ///         raise ValueError("append needs a service that reports versions")
    ///     scratch = f"tmp/{uuid4()}/"
    ///     try:
    ///         op.write(f"{scratch}tail", chunk)
    ///         op.copy("log", f"{scratch}head", source_version=version)
    ///         sources = [f"{scratch}head", f"{scratch}tail"]
    ///         version = op.compose(sources, "log", if_version_match=version).version
    ///     finally:
    ///         listed = [e for e in op.list(scratch) if e.metadata.is_file]
    ///         op.delete_many([(e.path, {"version": e.metadata.version}) for e in listed])
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (sources: "collections.abc.Iterable[str | PathLike[str] | ComposeSource]", target, *,
        cache_control=None,
        content_type=None,
        content_disposition=None,
        content_encoding=None,
        user_metadata=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_not_exists=None,
        if_not_changed=None,
        concurrent=None))]
    pub fn compose(
        &self,
        py: Python<'_>,
        sources: &Bound<'_, PyAny>,
        target: PathBuf,
        cache_control: Option<String>,
        content_type: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        user_metadata: Option<HashMap<String, String>>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_exists: Option<bool>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        concurrent: Option<usize>,
    ) -> PyResult<Metadata> {
        let sources = extract_compose_sources(sources)?;
        let target = target.to_string_lossy().to_string();
        let opts = ComposeOptions {
            cache_control,
            content_type,
            content_disposition,
            content_encoding,
            user_metadata,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_exists,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            concurrent,
        };
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.compose_options(sources, &target, opts.into()))
            .map_err(format_pyerr)
            .map(Metadata::new)
    }

    /// Rename (move) a file from one path to another.
    ///
    /// Parameters
    /// ----------
    /// source : str
    ///     The path to the source file.
    /// target : str
    ///     The path to the target file.
    /// if_not_exists : bool, optional
    ///     If True, require `rename_with_if_not_exists` and raise `Unsupported`
    ///     if the service lacks it. Raise `ConditionNotMatch` if the target
    ///     already exists, leaving both files unchanged. Defaults to False,
    ///     which allows overwriting.
    #[pyo3(signature = (source, target, *, if_not_exists=None))]
    pub fn rename(
        &self,
        py: Python<'_>,
        source: PathBuf,
        target: PathBuf,
        if_not_exists: Option<bool>,
    ) -> PyResult<()> {
        let source = source.to_string_lossy().to_string();
        let target = target.to_string_lossy().to_string();
        check_runtime_process()?;
        let this = self.core.clone();
        let opts = RenameOptions { if_not_exists };
        py.detach(move || this.rename_options(&source, &target, opts.into()))
            .map_err(format_pyerr)
    }

    /// Recursively remove all files and directories at the given path.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to remove.
    pub fn remove_all(&self, py: Python<'_>, path: PathBuf) -> PyResult<()> {
        use ocore::options::DeleteOptions;
        let path = path.to_string_lossy().to_string();
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || {
            this.delete_options(&path, {
                let mut options = DeleteOptions::default();
                options.recursive = true;
                options
            })
        })
        .map_err(format_pyerr)
    }

    /// Create a directory at the given path.
    ///
    /// Notes
    /// -----
    /// To indicate that a path is a directory, it must end with a `/`.
    /// This operation is always recursive, like `mkdir -p`.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the directory.
    pub fn create_dir(&self, py: Python<'_>, path: PathBuf) -> PyResult<()> {
        let path = path.to_string_lossy().to_string();
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.create_dir(&path))
            .map_err(format_pyerr)
    }

    /// Delete a file at the given path.
    ///
    /// Notes
    /// -----
    /// Deleting a path that does not exist succeeds only when the supplied
    /// options are valid and supported and all supplied conditions hold.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version of the file to delete. Only supported on version-aware backends.
    /// recursive : bool, optional
    ///     If True, delete the path recursively.
    ///     Only supported on backends that support recursive delete.
    /// if_match : str, optional
    ///     If set, only delete when the existing object's ETag matches.
    /// if_none_match : str, optional
    ///     If set, only delete when the existing object's ETag does not match.
    /// if_version_match : str, optional
    ///     If set, only delete when the existing object has this version.
    /// if_version_not_match : str, optional
    ///     If set, only delete when the existing object does not have this
    ///     version.
    /// if_not_changed : Metadata, optional
    ///     If set, only delete when the object still has the version or ETag
    ///     that this `Metadata` from `stat()` or `list()` recorded.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        version=None,
        recursive=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_not_changed=None))]
    pub fn delete(
        &self,
        py: Python<'_>,
        path: PathBuf,
        version: Option<String>,
        recursive: Option<bool>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
    ) -> PyResult<()> {
        let path = path.to_string_lossy().to_string();
        let opts = DeleteOptions {
            version,
            recursive,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
        };
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.delete_options(&path, opts.into()))
            .map_err(format_pyerr)
    }

    /// Delete a collection of paths, each with its own or default options.
    ///
    /// Notes
    /// -----
    /// This method collects the iterable and converts its Python path objects
    /// before deletion starts, using memory proportional to the number of paths.
    /// Empty collections do nothing. Paths that do not exist are ignored.
    /// Storage or path-validation errors can leave some paths deleted; this
    /// operation is not atomic and does not guarantee a single remote request.
    /// Use `remove_all` to recursively delete a path prefix.
    ///
    /// Parameters
    /// ----------
    /// paths : Iterable[DeleteEntry]
    ///     The paths to delete. A `(path, options)` pair deletes `path` with
    ///     the `delete()` keyword arguments in `options`, such as
    ///     `{"if_not_changed": metadata}`, and raises `TypeError` for an
    ///     unknown key. A single path is not accepted.
    /// concurrent : int, optional
    ///     The maximum number of backend delete tasks in flight. Each task
    ///     deletes one path, or one batch where the service deletes in
    ///     batches. Defaults to one task at a time.
    #[pyo3(signature = (paths: "collections.abc.Iterable[DeleteEntry]", *, concurrent=None))]
    pub fn delete_many(
        &self,
        py: Python<'_>,
        paths: &Bound<'_, PyAny>,
        concurrent: Option<usize>,
    ) -> PyResult<()> {
        let paths = extract_delete_entries(paths)?;
        if paths.is_empty() {
            return Ok(());
        }
        let opts = DeleterOptions { concurrent };
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || {
            let mut deleter = this.deleter_options(opts.into())?;
            deleter.delete_iter(paths)?;
            deleter.close()
        })
        .map_err(format_pyerr)
    }

    /// Restore a file from its latest deleted state, or restore a version.
    ///
    /// Restoring a path that is already live succeeds. Without a live file or
    /// a recoverable deleted state, `restore()` raises `NotFound`.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version to restore as the current version. Requires
    ///     `restore_with_version`.
    /// if_not_exists : bool, optional
    ///     If True, restore only when no file exists at `path`. Requires
    ///     `version` and `restore_with_if_not_exists`.
    ///
    /// Raises
    /// ------
    /// ConfigInvalid
    ///     If `if_not_exists` is set without `version`.
    /// ConditionNotMatch
    ///     If `if_not_exists` is True and a file exists at `path`.
    /// NotFound
    ///     If neither a live file nor a recoverable deleted state exists.
    /// Unsupported
    ///     If the service does not support restore, `version`, or
    ///     `if_not_exists`.
    #[pyo3(signature = (path, *, version=None, if_not_exists=None))]
    pub fn restore(
        &self,
        py: Python<'_>,
        path: PathBuf,
        version: Option<String>,
        if_not_exists: Option<bool>,
    ) -> PyResult<()> {
        let path = path.to_string_lossy().to_string();
        let opts = RestoreOptions {
            version,
            if_not_exists,
        };
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.restore_options(&path, opts.into()))
            .map_err(format_pyerr)
    }

    /// Check if a path exists.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to check.
    ///
    /// Returns
    /// -------
    /// bool
    ///     True if the path exists, False otherwise.
    pub fn exists(&self, py: Python<'_>, path: PathBuf) -> PyResult<bool> {
        let path = path.to_string_lossy().to_string();
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.exists(&path)).map_err(format_pyerr)
    }

    /// List entries in the given directory.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the directory.
    /// limit : int, optional
    ///     The maximum number of entries the service returns per request, as
    ///     a hint. It does not cap the total: iteration continues across
    ///     pages until every entry is returned. Some services, such as fs
    ///     and memory, ignore it.
    /// start_after : str, optional
    ///     The entry to start after.
    /// recursive : bool, optional
    ///     Whether to list recursively.
    /// versions : bool, optional
    ///     Whether to list versions.
    /// deleted : bool, optional
    ///     Whether to list deleted entries.
    /// glob : str, optional
    ///     Filter entries with a case-sensitive Unix shell style glob pattern.
    ///     `opendal.options.ListKwargs` describes the pattern syntax.
    ///
    /// Returns
    /// -------
    /// BlockingLister
    ///     An iterator over the entries in the directory.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        limit=None,
        start_after=None,
        recursive=None,
        versions=None,
        deleted=None,
        glob=None) -> "collections.abc.Iterable[Entry]")]
    pub fn list(
        &self,
        py: Python<'_>,
        path: PathBuf,
        limit: Option<usize>,
        start_after: Option<String>,
        recursive: Option<bool>,
        versions: Option<bool>,
        deleted: Option<bool>,
        glob: Option<String>,
    ) -> PyResult<BlockingLister> {
        let path = path.to_string_lossy().to_string();

        let opts = ListOptions {
            limit,
            start_after,
            recursive,
            versions,
            deleted,
            glob,
        };

        check_runtime_process()?;
        let this = self.core.clone();
        let l = py
            .detach(move || this.lister_options(&path, opts.into()))
            .map_err(format_pyerr)?;
        Ok(BlockingLister::new(l))
    }

    /// Recursively list entries in the given directory.
    ///
    /// Notes
    /// -----
    /// This method is deprecated. Use `list()` with `recursive=True` instead.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the directory.
    /// limit : int, optional
    ///     The maximum number of entries the service returns per request, as
    ///     a hint. It does not cap the total: iteration continues across
    ///     pages until every entry is returned. Some services, such as fs
    ///     and memory, ignore it.
    /// start_after : str, optional
    ///     The entry to start after.
    /// versions : bool, optional
    ///     Whether to list versions.
    /// deleted : bool, optional
    ///     Whether to list deleted entries.
    ///
    /// Returns
    /// -------
    /// BlockingLister
    ///     An iterator over the entries in the directory.
    #[pyo3(signature = (path, *,
        limit=None,
        start_after=None,
        versions=None,
        deleted=None) -> "collections.abc.Iterable[Entry]")]
    pub fn scan(
        &self,
        py: Python<'_>,
        path: PathBuf,
        limit: Option<usize>,
        start_after: Option<String>,
        versions: Option<bool>,
        deleted: Option<bool>,
    ) -> PyResult<BlockingLister> {
        self.list(
            py,
            path,
            limit,
            start_after,
            Some(true),
            versions,
            deleted,
            None,
        )
    }

    /// Create a presigned request for a stat operation.
    ///
    /// Parameters
    /// ----------
    /// path
    ///     The path of the object to stat.
    /// expire_second
    ///     The number of seconds until the presigned URL expires.
    /// version
    ///     The version of the file.
    /// if_match
    ///     The ETag to match.
    /// if_none_match
    ///     The ETag to not match.
    /// if_modified_since
    ///     Only return if modified since this time.
    /// if_unmodified_since
    ///     Only return if unmodified since this time.
    /// content_type
    ///     Override the content type in the presigned response.
    /// cache_control
    ///     Override the cache control in the presigned response.
    /// content_disposition
    ///     Override the content disposition in the presigned response.
    ///
    /// Returns
    /// -------
    /// PresignedRequest
    ///     The presigned request.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, expire_second, *,
        version=None,
        if_match=None,
        if_none_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_type=None,
        cache_control=None,
        content_disposition=None))]
    pub fn presign_stat(
        &self,
        py: Python<'_>,
        path: PathBuf,
        expire_second: u64,
        version: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
    ) -> PyResult<PresignedRequest> {
        let op: ocore::Operator = self.core.clone().into();
        let path = path.to_string_lossy().to_string();
        let opts = StatOptions {
            version,
            if_match,
            if_none_match,
            if_modified_since,
            if_unmodified_since,
            content_type,
            cache_control,
            content_disposition,
            ..Default::default()
        };
        let runtime = get_runtime()?;
        py.detach(move || {
            runtime
                .handle()
                .block_on(op.presign_stat_options(
                    &path,
                    Duration::from_secs(expire_second),
                    opts.into(),
                ))
                .map_err(format_pyerr)
                .map(PresignedRequest)
        })
    }

    /// Create a presigned request for a read operation.
    ///
    /// Parameters
    /// ----------
    /// path
    ///     The path of the object to read.
    /// expire_second
    ///     The number of seconds until the presigned URL expires.
    /// version
    ///     The version of the file.
    /// if_match
    ///     The ETag to match.
    /// if_none_match
    ///     The ETag to not match.
    /// if_modified_since
    ///     Only return if modified since this time.
    /// if_unmodified_since
    ///     Only return if unmodified since this time.
    /// content_type
    ///     Override the content type in the presigned response.
    /// cache_control
    ///     Override the cache control in the presigned response.
    /// content_disposition
    ///     Override the content disposition in the presigned response.
    /// offset
    ///     The starting byte offset, defaulting to zero.
    /// size
    ///     The number of bytes to request. Omit it to read through the end.
    /// if_version_match
    ///     Read only when the object matches this version. Use `version` to
    ///     select the version to read.
    ///
    /// Returns
    /// -------
    /// PresignedRequest
    ///     The presigned request. Send its returned headers, including Range
    ///     for a partial read.
    ///
    /// Raises
    /// ------
    /// RangeNotSatisfied
    ///     If the size is zero or the end offset exceeds the unsigned 64-bit limit.
    /// Unsupported
    ///     If the service does not support the requested condition.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, expire_second, *,
        version=None,
        if_match=None,
        if_none_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_type=None,
        cache_control=None,
        content_disposition=None,
        offset=None,
        size=None,
        if_version_match=None))]
    pub fn presign_read(
        &self,
        py: Python<'_>,
        path: PathBuf,
        expire_second: u64,
        version: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
        offset: Option<u64>,
        size: Option<u64>,
        if_version_match: Option<String>,
    ) -> PyResult<PresignedRequest> {
        let op: ocore::Operator = self.core.clone().into();
        let path = path.to_string_lossy().to_string();
        let opts = ReadOptions {
            version,
            if_match,
            if_none_match,
            if_modified_since,
            if_unmodified_since,
            content_type,
            cache_control,
            content_disposition,
            offset,
            size,
            if_version_match,
            ..Default::default()
        };
        opts.validate_presign_range()?;
        let runtime = get_runtime()?;
        py.detach(move || {
            runtime
                .handle()
                .block_on(op.presign_read_options(
                    &path,
                    Duration::from_secs(expire_second),
                    opts.into(),
                ))
                .map_err(format_pyerr)
                .map(PresignedRequest)
        })
    }

    /// Create a presigned request for a write operation.
    ///
    /// Parameters
    /// ----------
    /// path
    ///     The path of the object to write to.
    /// expire_second
    ///     The number of seconds until the presigned URL expires.
    /// content_type
    ///     The content type header to set on the file.
    /// content_disposition
    ///     The content disposition header to set on the file.
    /// content_encoding
    ///     The content encoding header to set on the file.
    /// cache_control
    ///     The cache control header to set on the file.
    /// if_match
    ///     The ETag to match when writing the file.
    /// if_none_match
    ///     The ETag to not match when writing the file.
    /// if_not_exists
    ///     Whether to fail if the file already exists.
    /// user_metadata
    ///     The user metadata to set on the file.
    /// content_language
    ///     The content language to set on the file when supported by the service.
    /// if_version_match
    ///     Write only when the current object matches this version.
    /// if_not_changed
    ///     Write only when the current object matches the identity in this
    ///     metadata. Prefer a supported version match, otherwise use a strong ETag.
    /// checksum
    ///     A precomputed `(algorithm, digest)` tuple with the raw digest bytes.
    ///     The service verifies the checksum when the client sends the upload.
    ///
    /// Returns
    /// -------
    /// PresignedRequest
    ///     The presigned request. Send its returned headers with the upload.
    ///
    /// Raises
    /// ------
    /// ConfigInvalid
    ///     If the checksum digest has the wrong length or the metadata lacks
    ///     a version and a strong ETag.
    /// ConditionNotMatch
    ///     If the metadata identity conflicts with an explicit condition.
    /// Unsupported
    ///     If the service cannot enforce the requested condition or checksum
    ///     on a presigned upload. Providing a checksum name without its digest
    ///     also raises this error.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, expire_second, *,
        content_type=None,
        content_disposition=None,
        content_encoding=None,
        cache_control=None,
        if_match=None,
        if_none_match=None,
        if_not_exists=None,
        user_metadata=None,
        content_language=None,
        if_version_match=None,
        if_not_changed=None,
        checksum: "tuple[ChecksumAlgorithm, bytes] | None" = None))]
    pub fn presign_write(
        &self,
        py: Python<'_>,
        path: PathBuf,
        expire_second: u64,
        content_type: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        cache_control: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_not_exists: Option<bool>,
        user_metadata: Option<HashMap<String, String>>,
        content_language: Option<String>,
        if_version_match: Option<String>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        checksum: Option<&Bound<PyAny>>,
    ) -> PyResult<PresignedRequest> {
        let op: ocore::Operator = self.core.clone().into();
        let path = path.to_string_lossy().to_string();
        let opts = WriteOptions {
            content_type,
            content_disposition,
            content_encoding,
            cache_control,
            if_match,
            if_none_match,
            if_not_exists,
            user_metadata,
            content_language,
            if_version_match,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            checksum: checksum.map(parse_write_checksum).transpose()?,
            ..Default::default()
        };
        let runtime = get_runtime()?;
        py.detach(move || {
            runtime
                .handle()
                .block_on(op.presign_write_options(
                    &path,
                    Duration::from_secs(expire_second),
                    opts.into(),
                ))
                .map_err(format_pyerr)
                .map(PresignedRequest)
        })
    }

    /// Create a presigned request for a delete operation.
    ///
    /// Parameters
    /// ----------
    /// path
    ///     The path of the object to delete.
    /// expire_second
    ///     The number of seconds until the presigned URL expires.
    /// version
    ///     The version of the file to delete.
    ///
    /// Returns
    /// -------
    /// PresignedRequest
    ///     The presigned request.
    #[pyo3(signature = (path, expire_second, *, version=None))]
    pub fn presign_delete(
        &self,
        py: Python<'_>,
        path: PathBuf,
        expire_second: u64,
        version: Option<String>,
    ) -> PyResult<PresignedRequest> {
        let op: ocore::Operator = self.core.clone().into();
        let path = path.to_string_lossy().to_string();
        let opts = DeleteOptions {
            version,
            ..Default::default()
        };
        let runtime = get_runtime()?;
        py.detach(move || {
            runtime
                .handle()
                .block_on(op.presign_delete_options(
                    &path,
                    Duration::from_secs(expire_second),
                    opts.into(),
                ))
                .map_err(format_pyerr)
                .map(PresignedRequest)
        })
    }

    /// Get all capabilities of this operator.
    ///
    /// Returns
    /// -------
    /// Capability
    ///     The capability of the operator.
    pub fn capability(&self) -> PyResult<capability::Capability> {
        Ok(capability::Capability::new(self.core.info().capability()))
    }

    /// Get the storage properties of the composed operator.
    pub fn hints(&self) -> Hints {
        Hints::new(self.core.info().hints())
    }

    /// Check if the operator is able to work correctly.
    ///
    /// Raises
    /// ------
    /// Exception
    ///     If the operator is not able to work correctly.
    pub fn check(&self, py: Python<'_>) -> PyResult<()> {
        check_runtime_process()?;
        let this = self.core.clone();
        py.detach(move || this.check()).map_err(format_pyerr)
    }

    /// Create a new `AsyncOperator` from this blocking operator.
    ///
    /// Returns
    /// -------
    /// AsyncOperator
    ///     The async operator.
    pub fn to_async_operator(&self, py: Python) -> PyResult<AsyncOperator> {
        Ok(AsyncOperator {
            core: self.core.clone().into(),
            __scheme: self.__scheme.clone(),
            __map: self.__map.clone(),
            layers: self.layers.iter().map(|l| l.clone_ref(py)).collect(),
        })
    }

    fn __repr__(&self) -> String {
        let info = self.core.info();
        let name = info.name();
        if name.is_empty() {
            format!("Operator(\"{}\", root=\"{}\")", info.scheme(), info.root())
        } else {
            format!(
                "Operator(\"{}\", root=\"{}\", name=\"{name}\")",
                info.scheme(),
                info.root()
            )
        }
    }
    fn __reduce__(&self, py: Python) -> PyResult<Py<PyAny>> {
        let reconstructor = py
            .import("opendal._opendal")?
            .getattr("_reconstruct_operator")?;
        let args = if self.layers.is_empty() {
            (&self.__scheme, &self.__map).into_py_any(py)?
        } else {
            (&self.__scheme, &self.__map, &self.layers).into_py_any(py)?
        };
        PyTuple::new(py, [reconstructor.into_py_any(py)?, args])?.into_py_any(py)
    }
}

/// The async equivalent of `Operator`.
///
/// `AsyncOperator` is the entry point for all async APIs.
///
/// See also
/// --------
/// Operator
#[pyclass(module = "opendal.operator")]
pub struct AsyncOperator {
    core: ocore::Operator,
    __scheme: String,
    __map: HashMap<String, String>,
    layers: Vec<Py<Layer>>,
}
#[pymethods]
impl AsyncOperator {
    /// Create a new `AsyncOperator`.
    ///
    /// Parameters
    /// ----------
    /// scheme : str | Scheme
    ///     The scheme of the service.
    /// **kwargs : dict
    ///     The options for the service. Path-like values are converted to strings.
    ///
    /// Returns
    /// -------
    /// AsyncOperator
    ///     The new async operator.
    #[new]
    #[pyo3(signature = (scheme: "str | Scheme", *, **kwargs: "str | PathLike[str]"))]
    pub fn new(
        scheme: Bound<PyAny>,
        kwargs: Option<HashMap<String, Bound<PyAny>>>,
    ) -> PyResult<Self> {
        let scheme = if let Ok(scheme_str) = scheme.extract::<&str>() {
            scheme_str.to_string()
        } else if let Ok(py_scheme) = scheme.extract::<Scheme>() {
            String::from(py_scheme)
        } else {
            return Err(Unsupported::new_err(
                "Invalid type for scheme, expected str or Scheme",
            ));
        };
        let scheme = normalize_scheme(&scheme);

        let map = kwargs
            .unwrap_or_default()
            .into_iter()
            .map(|(key, value)| {
                let value = value.extract::<String>().or_else(|_| {
                    value
                        .py()
                        .import("os")?
                        .getattr("fspath")?
                        .call1((&value,))?
                        .extract::<String>()
                })?;
                Ok((key, value))
            })
            .collect::<PyResult<HashMap<_, _>>>()?;

        Ok(AsyncOperator {
            core: build_operator(&scheme, map.clone())?,
            __scheme: scheme,
            __map: map,
            layers: Vec::new(),
        })
    }

    /// Create a new `AsyncOperator` from a URI string.
    ///
    /// The URI encodes the scheme and configuration in a single string, e.g.
    /// ``memory://`` or ``s3://bucket/path?region=us-east-1``. The scheme must
    /// belong to a service enabled in this build. Encode service options as
    /// query parameters; use ``urllib.parse.urlencode`` when building the URI
    /// dynamically.
    ///
    /// Parameters
    /// ----------
    /// uri : str
    ///     The URI of the service, including any options as query parameters.
    /// **kwargs : dict
    ///     Overrides for URI options. Prefer the URI query string.
    ///
    /// Returns
    /// -------
    /// AsyncOperator
    ///     The new async operator.
    ///
    /// Examples
    /// --------
    /// .. code-block:: python
    ///
    ///     from urllib.parse import urlencode
    ///     import opendal
    ///
    ///     op = opendal.AsyncOperator.from_uri("memory://")
    ///     query = urlencode({"region": "us-east-1"})
    ///     op = opendal.AsyncOperator.from_uri(f"s3://bucket/path?{query}")
    #[classmethod]
    #[pyo3(signature = (uri, **kwargs: "str"))]
    pub fn from_uri(
        _cls: &Bound<PyType>,
        uri: &str,
        kwargs: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let map = kwargs.unwrap_or_default();

        Ok(AsyncOperator {
            core: build_operator_from_uri(uri, map.clone())?,
            __scheme: uri.to_string(),
            __map: map,
            layers: Vec::new(),
        })
    }

    /// Create a new `AsyncOperator` from typed configuration.
    ///
    /// A static type checker validates the service scheme and the options for
    /// the service, context, and layers. The binding converts non-string values
    /// such as booleans, integers, finite floats, durations, paths, and flat
    /// lists or tuples to the strings the registry consumes. For a service
    /// option that takes a map, such as ``S3Config.assume_role_session_tags``,
    /// a ``dict`` with ``str`` keys and values becomes a JSON object string.
    /// A ``dict`` for any other option, and values such as bytes, other
    /// mappings, and nested sequences, raise ``Unsupported``.
    ///
    /// Construction options are stored when pickling the operator and may
    /// include credentials. Pickle and copy restore these options before
    /// replaying layers added via ``.layer()`` in order.
    ///
    /// Parameters
    /// ----------
    /// config : ServiceConfig
    ///     A service configuration such as ``opendal.config.S3Config``.
    /// context : ContextConfig | None
    ///     Optional per-operator runtime settings, such as an HTTP proxy.
    /// layers : Sequence[LayerConfig] | None
    ///     Optional declarative layers, applied in sequence order.
    ///
    /// Returns
    /// -------
    /// AsyncOperator
    ///     The new async operator.
    ///
    /// Examples
    /// --------
    /// .. code-block:: python
    ///
    ///     import opendal
    ///     from opendal.config import S3Config
    ///
    ///     op = opendal.AsyncOperator.from_config(
    ///         S3Config(scheme="s3", bucket="my-bucket")
    ///     )
    #[classmethod]
    #[pyo3(signature = (config: "ServiceConfig", *, context: "ContextConfig | None" = None, layers: "collections.abc.Sequence[LayerConfig] | None" = None))]
    pub fn from_config(
        _cls: &Bound<PyType>,
        config: &Bound<PyAny>,
        context: Option<&Bound<PyDict>>,
        layers: Option<&Bound<PySequence>>,
    ) -> PyResult<Self> {
        let (scheme, map) = extract_typed_config(config, context, layers)?;
        let scheme = normalize_scheme(&scheme);

        Ok(AsyncOperator {
            core: build_operator(&scheme, map.clone())?,
            __scheme: scheme,
            __map: map,
            layers: Vec::new(),
        })
    }

    /// Add a new layer to the operator.
    ///
    /// Pickle and copy preserve the order of all layers, including repeats.
    /// A shallow copy shares dynamic concurrency limits with the original.
    /// Operators pickled or deep-copied together share fresh limits if they
    /// shared them before. Spawned workers have separate counters.
    ///
    /// Parameters
    /// ----------
    /// layer : Layer
    ///     The layer to add.
    ///
    /// Returns
    /// -------
    /// AsyncOperator
    ///     A new operator with the layer added.
    pub fn layer(&self, py: Python, layer: Py<Layer>) -> PyResult<Self> {
        let op = layer.borrow(py).inner.layer(self.core.clone());
        let mut layers: Vec<_> = self.layers.iter().map(|l| l.clone_ref(py)).collect();
        layers.push(layer);
        Ok(Self {
            core: op,
            __scheme: self.__scheme.clone(),
            __map: self.__map.clone(),
            layers,
        })
    }

    /// Open an async file-like object for the given path.
    ///
    /// The returned file is an async context manager and reads or writes bytes.
    /// Use `read()` to supply response header overrides when reading.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// mode : str
    ///     `"r"` to read, `"w"` to write (overwrite by default), `"a"` to append,
    ///     or `"x"` to create a new file. An optional `"b"` can appear before or
    ///     after the letter. All supported modes are binary; text modes such as
    ///     `"rt"` raise `ValueError`. `AsyncFile` writes bytes, so encode text
    ///     with `str.encode()` and decode reads with `bytes.decode()`.
    /// abort_on_error : bool, optional
    ///     In write, append, or create mode, an exception escaping the
    ///     `async with` block, including `asyncio.CancelledError`, closes the
    ///     handle and discards pending buffers. Set `True` to also ask the
    ///     service to abort the write. Unsupported cleanup is ignored.
    ///     Other cleanup errors add a note to the original exception. Already
    ///     visible data may remain. Normal exit commits an unfinished write.
    ///     Use `await file.close()` to commit or `await file.abort()` to request
    ///     cleanup explicitly.
    /// **kwargs : dict
    ///     Additional options for the underlying reader or writer. In write and
    ///     create modes, `checksum` takes a `WriteChecksum`: `"any"`, a
    ///     `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
    ///     raw digest bytes. Omit `checksum` or pass `None` to use the service
    ///     default.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If `**kwargs` contains an unknown keyword argument, an option with a
    ///     non-`None` value that does not apply to `mode` or, like `limit`, to
    ///     `open()`, or a value that the option cannot take, such as a negative
    ///     `chunk` or `expires`.
    /// ValueError
    ///     If the mode is invalid or unsupported, including text (`"t"`) and
    ///     update (`"+"`) modes, or if the mode conflicts with `append` or
    ///     `if_not_exists` in `**kwargs`, or if `checksum` names an unknown
    ///     algorithm.
    /// ConfigInvalid
    ///     If the `checksum` digest has the wrong length for its algorithm.
    /// ConditionNotMatch
    ///     If create mode (`"x"`) targets an existing file, or another write
    ///     condition fails. The failure can surface from `write()` or `close()`.
    /// Unsupported
    ///     If the service does not support the requested read or write options,
    ///     including the requested checksum. Append writes cannot request an
    ///     algorithm name or a tuple.
    /// ChecksumMismatch
    ///     If the checksum fails verification. The failure can surface from
    ///     `write()` or `close()`.
    /// OSError
    ///     In read mode, if reading fails, for example because the file is
    ///     missing or a condition fails. The failure surfaces from the file's
    ///     read methods, or from `seek()` when seeking from the end needs the
    ///     file size. With a positive `chunk`, no `size`, and no
    ///     `content_length_hint`, `open()` stats the file first and raises such
    ///     errors as `opendal.exceptions` classes itself.
    ///     In write, append, or create mode, if writing fails other than by a
    ///     failed condition. The failure surfaces from the file's `write()`,
    ///     while `close()` raises such errors as `opendal.exceptions` classes.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns a file-like object.
    #[pyo3(signature = (path, mode, *, abort_on_error=false, **kwargs: "Unpack[OpenKwargs]") -> "collections.abc.Awaitable[AsyncFile]")]
    pub fn open<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        mode: String,
        abort_on_error: bool,
        kwargs: Option<&Bound<PyDict>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let mode = OpenMode::parse(&mode, abort_on_error)?;
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();

        if matches!(mode, OpenMode::Read) {
            let reader_opts = kwargs
                .map(ReadOptions::from_open_kwargs)
                .transpose()?
                .unwrap_or_default();

            future_into_py(py, async move {
                let range = reader_opts.make_range();
                let reader = this
                    .reader_options(&path, reader_opts.into())
                    .await
                    .map_err(format_pyerr)?;

                let r = reader
                    .into_futures_async_read(range)
                    .await
                    .map_err(format_pyerr)?;
                Ok(AsyncFile::new_reader(r))
            })
        } else {
            let mut writer_opts = kwargs
                .map(WriteOptions::from_open_kwargs)
                .transpose()?
                .unwrap_or_default();
            mode.apply_write_options(&mut writer_opts)?;

            future_into_py(py, async move {
                // Keep small writes coalesced when neither the caller nor the
                // service supplies a chunk size. The core treats zero as unset.
                if matches!(writer_opts.chunk, None | Some(0))
                    && this.info().capability().write_multi_min_size().is_none()
                {
                    writer_opts.chunk = Some(256 * 1024);
                }
                let writer = this
                    .writer_options(&path, writer_opts.into())
                    .await
                    .map_err(format_pyerr)?;
                Ok(AsyncFile::new_writer(writer, abort_on_error))
            })
        }
    }

    /// Read all or a selected range of bytes from a file.
    ///
    /// A positive `prefetch` cannot be combined with `limit`, `content_type`,
    /// `cache_control`, or `content_disposition`. Combining them raises
    /// `ValueError`.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version of the file.
    /// concurrent : int, optional
    ///     The number of chunks to read concurrently. Has no effect without
    ///     `chunk`.
    /// chunk : int, optional
    ///     The size of each chunk.
    /// offset : int, optional
    ///     The byte offset to start reading from. Defaults to the start of
    ///     the file.
    /// prefetch : int, optional
    ///     The number of completed chunks that stop counting against
    ///     `concurrent` while they wait to be consumed, in a read with `chunk`
    ///     and a `concurrent` above one.
    /// size : int, optional
    ///     The number of bytes to read from `offset`. Defaults to the rest of
    ///     the file.
    /// limit : int, optional
    ///     The maximum number of bytes to return from `offset`. The read accepts
    ///     the end of the file before `limit` bytes. Raises `ConfigInvalid` with
    ///     a positive `chunk` or a `concurrent` above one.
    /// if_match : str, optional
    ///     The ETag of the file.
    /// if_none_match : str, optional
    ///     The ETag of the file.
    /// if_version_match : str, optional
    ///     Read only when the file has this exact version.
    /// if_version_not_match : str, optional
    ///     Read only when the file does not have this version.
    /// if_modified_since : datetime, optional
    ///     The last modified time of the file.
    /// if_unmodified_since : datetime, optional
    ///     The last modified time of the file.
    /// content_length_hint : int, optional
    ///     The known size of the file. A read with `chunk` and no `size` uses it
    ///     instead of first stating the file, so a hint below the real size
    ///     returns fewer bytes.
    /// content_type : str, optional
    ///     The Content-Type response header override, where supported.
    /// cache_control : str, optional
    ///     The Cache-Control response header override, where supported.
    /// content_disposition : str, optional
    ///     The Content-Disposition response header override, where supported.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns the contents of the file as bytes.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        version=None,
        concurrent=None,
        chunk=None,
        offset=None,
        prefetch=None,
        size=None,
        limit=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_length_hint=None,
        content_type=None,
        cache_control=None,
        content_disposition=None) -> "collections.abc.Awaitable[bytes]")]
    pub fn read<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        version: Option<String>,
        concurrent: Option<usize>,
        chunk: Option<usize>,
        offset: Option<u64>,
        prefetch: Option<usize>,
        size: Option<u64>,
        limit: Option<u64>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_length_hint: Option<u64>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = ReadOptions {
            version,
            concurrent,
            chunk,
            offset,
            prefetch,
            size,
            limit,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_modified_since,
            if_unmodified_since,
            content_length_hint,
            content_type,
            cache_control,
            content_disposition,
        };
        future_into_py(py, async move {
            let buffer = if opts.use_prefetch_reader()? {
                let range = opts.make_range();
                this.reader_options(&path, opts.into())
                    .await
                    .map_err(format_pyerr)?
                    .read(range)
                    .await
            } else {
                this.read_options(&path, opts.into()).await
            }
            .map_err(format_pyerr)?;
            Ok(PyBytesBuffer(buffer))
        })
    }

    /// Write bytes to a file at the given path.
    ///
    /// This function will create a file if it does not exist, and will
    /// overwrite its contents if it does.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// bs : bytes
    ///     The contents to write to the file.
    /// append : bool, optional
    ///     Whether to append to the file instead of overwriting it.
    /// chunk : int, optional
    ///     The chunk size to use when writing the file.
    /// concurrent : int, optional
    ///     The number of writes to run concurrently. Without `chunk`, `write()`
    ///     passes its bytes to the service writer as one write, which only a
    ///     service that splits it internally can write concurrently.
    /// cache_control : str, optional
    ///     The cache control header to set on the file.
    /// content_type : str, optional
    ///     The content type header to set on the file.
    /// content_disposition : str, optional
    ///     The content disposition header to set on the file.
    /// content_encoding : str, optional
    ///     The content encoding header to set on the file.
    /// content_language : str, optional
    ///     The content language to set on the file, such as `fr-CA, en`.
    /// if_match : str, optional
    ///     The ETag to match when writing the file.
    /// if_none_match : str, optional
    ///     The ETag to not match when writing the file.
    /// if_version_match : str, optional
    ///     The version to match when writing the file.
    /// if_version_not_match : str, optional
    ///     The version to not match when writing the file.
    /// if_not_exists : bool, optional
    ///     Whether to fail if the file already exists.
    /// if_not_changed : Metadata, optional
    ///     Write only when the file still has the version or ETag that this
    ///     `Metadata` from `stat()` or `list()` recorded.
    /// user_metadata : dict, optional
    ///     The user metadata to set on the file.
    ///     Supplying a dictionary, including an empty one, requires
    ///     `op.capability().write_with_user_metadata`.
    /// expires : datetime.timedelta, optional
    ///     How long the file lives after the write commits. It overrides the
    ///     service's default TTL.
    /// checksum : WriteChecksum | None, optional
    ///     The checksum verification for this write: `"any"`, a
    ///     `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
    ///     raw digest bytes. See `WriteChecksum` for each form. Omit it or pass
    ///     `None` to use the service default.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If `checksum` is neither a str nor an `(algorithm, digest)` tuple.
    /// ValueError
    ///     If `checksum` names an unknown algorithm, or if `expires` is negative.
    /// ConfigInvalid
    ///     If `expires` is zero or too large for the service, if
    ///     `if_not_changed` holds neither a version nor a non-weak ETag, or if
    ///     the `checksum` digest has the wrong length for its algorithm.
    /// ConditionNotMatch
    ///     If `if_match`, `if_none_match`, `if_version_match`,
    ///     `if_version_not_match`, `if_not_exists`, or `if_not_changed` fails.
    /// Unsupported
    ///     If the service does not support `append`, `expires`, `user_metadata`,
    ///     a requested condition, or the requested checksum. Append writes
    ///     cannot request an algorithm name or a tuple.
    /// ChecksumMismatch
    ///     If the checksum fails verification.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the write is finished.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, bs: "bytes", *,
        append= None,
        chunk = None,
        concurrent = None,
        cache_control = None,
        content_type = None,
        content_disposition = None,
        content_encoding = None,
        content_language = None,
        if_match = None,
        if_none_match = None,
        if_version_match = None,
        if_version_not_match = None,
        if_not_exists = None,
        if_not_changed = None,
        user_metadata = None,
        expires = None,
        checksum: "WriteChecksum | None" = None) -> "collections.abc.Awaitable[None]")]
    pub fn write<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        bs: &Bound<PyAny>,
        append: Option<bool>,
        chunk: Option<usize>,
        concurrent: Option<usize>,
        cache_control: Option<String>,
        content_type: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        content_language: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_exists: Option<bool>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        user_metadata: Option<HashMap<String, String>>,
        expires: Option<Duration>,
        checksum: Option<&Bound<PyAny>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let opts = WriteOptions {
            append,
            chunk,
            concurrent,
            cache_control,
            content_type,
            content_disposition,
            content_encoding,
            content_language,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_exists,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            user_metadata,
            expires,
            checksum: checksum.map(parse_write_checksum).transpose()?,
        };
        let this = self.core.clone();
        let bs = py_bytes_like_into_buffer(bs)?;
        let path = path.to_string_lossy().to_string();
        future_into_py(py, async move {
            this.write_options(&path, bs, opts.into())
                .await
                .map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Get the metadata of a file at the given path.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version of the file.
    /// if_match : str, optional
    ///     The ETag of the file.
    /// if_none_match : str, optional
    ///     The ETag of the file.
    /// if_version_match : str, optional
    ///     Stat only when the file has this exact version.
    /// if_version_not_match : str, optional
    ///     Stat only when the file does not have this version.
    /// if_modified_since : datetime, optional
    ///     The last modified time of the file.
    /// if_unmodified_since : datetime, optional
    ///     The last modified time of the file.
    /// content_type : str, optional
    ///     The content type of the file.
    /// cache_control : str, optional
    ///     The cache control of the file.
    /// content_disposition : str, optional
    ///     The content disposition of the file.
    /// checksum : bool, optional
    ///     Request the service's full-object checksum when available.
    ///     Defaults to False. See `Metadata.checksum` for the returned value.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns the metadata of the file.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        version=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_type=None,
        cache_control=None,
        content_disposition=None,
        checksum=false) -> "collections.abc.Awaitable[Metadata]")]
    pub fn stat<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        version: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
        checksum: bool,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = StatOptions {
            version,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_modified_since,
            if_unmodified_since,
            content_type,
            cache_control,
            content_disposition,
            checksum,
        };

        future_into_py(py, async move {
            let res: Metadata = this
                .stat_options(&path, opts.into())
                .await
                .map_err(format_pyerr)
                .map(Metadata::new)?;

            Ok(res)
        })
    }

    /// Copy a file from one path to another.
    ///
    /// Parameters
    /// ----------
    /// source : str
    ///     The path to the source file.
    /// target : str
    ///     The path to the target file.
    /// if_not_exists : bool, optional
    ///     If True, require `copy_with_if_not_exists` and raise `Unsupported`
    ///     if the service lacks it. Raise `ConditionNotMatch` if the target
    ///     already exists. Defaults to False, which allows overwriting.
    /// if_match : str, optional
    ///     Copy only when the target has this ETag.
    /// if_none_match : str, optional
    ///     Copy only when the target does not have this ETag.
    /// if_version_match : str, optional
    ///     Copy only when the target has this version.
    /// if_version_not_match : str, optional
    ///     Copy only when the target does not have this version.
    /// if_not_changed : Metadata, optional
    ///     Copy only when the target still has the version or ETag that this
    ///     `Metadata` from `stat()` or `list()` recorded.
    /// source_version : str, optional
    ///     The version of the source file to copy.
    /// replace_metadata : bool, optional
    ///     Replace the target's metadata set and allow same-path copy. Defaults
    ///     to False. Set True to supply metadata options or to clear all copied
    ///     metadata. Requires `copy_with_replace_metadata`.
    /// user_metadata : dict, optional
    ///     The complete user metadata of the target. Requires
    ///     `replace_metadata` and `copy_with_user_metadata`.
    /// content_type : str, optional
    ///     The requested Content-Type when replacing metadata (best effort).
    /// content_language : str, optional
    ///     The requested Content-Language when replacing metadata (best effort).
    /// content_disposition : str, optional
    ///     The requested Content-Disposition when replacing metadata (best effort).
    /// content_encoding : str, optional
    ///     The requested Content-Encoding when replacing metadata (best effort).
    ///     Copy does not re-encode the bytes.
    /// cache_control : str, optional
    ///     The requested Cache-Control when replacing metadata (best effort).
    /// source_content_length_hint : int, optional
    ///     The known size of the source file. Set it only when the source
    ///     cannot change, for example with `source_version`.
    /// concurrent : int, optional
    ///     The number of copy steps to run concurrently, where supported.
    /// chunk : int, optional
    ///     The size of each copy step, where the service copies in steps.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the copy is finished.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (source, target, *,
        if_not_exists=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_not_changed=None,
        source_version=None,
        replace_metadata=None,
        user_metadata=None,
        content_type=None,
        content_language=None,
        content_disposition=None,
        content_encoding=None,
        cache_control=None,
        source_content_length_hint=None,
        concurrent=None,
        chunk=None) -> "collections.abc.Awaitable[None]")]
    pub fn copy<'p>(
        &'p self,
        py: Python<'p>,
        source: PathBuf,
        target: PathBuf,
        if_not_exists: Option<bool>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        source_version: Option<String>,
        replace_metadata: Option<bool>,
        user_metadata: Option<HashMap<String, String>>,
        content_type: Option<String>,
        content_language: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        cache_control: Option<String>,
        source_content_length_hint: Option<u64>,
        concurrent: Option<usize>,
        chunk: Option<usize>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let source = source.to_string_lossy().to_string();
        let target = target.to_string_lossy().to_string();
        let opts = CopyOptions {
            if_not_exists,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            source_version,
            replace_metadata,
            user_metadata,
            content_type,
            content_language,
            content_disposition,
            content_encoding,
            cache_control,
            source_content_length_hint,
            concurrent,
            chunk,
        };
        future_into_py(py, async move {
            this.copy_options(&source, &target, opts)
                .await
                .map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Compose complete source objects into `target` in iteration order.
    ///
    /// `sources` must not be empty, and `target` must not be one of the
    /// sources. Composition preserves every source object. It does not read
    /// source bytes through the client when the service supports native
    /// composition.
    ///
    /// Notes
    /// -----
    /// This method collects `sources` and converts each source before
    /// composition starts. A single path or `ComposeSource` is not accepted.
    ///
    /// Parameters
    /// ----------
    /// sources : Iterable[str | PathLike[str] | ComposeSource]
    ///     The source objects, in order. A `ComposeSource` dict holds a
    ///     `path` and the options of that source, such as
    ///     `{"path": path, "version": version}`, and raises `TypeError` for
    ///     an unknown key.
    /// target : str
    ///     The path of the composed object.
    /// cache_control : str, optional
    ///     The Cache-Control metadata of the target.
    /// content_type : str, optional
    ///     The Content-Type metadata of the target.
    /// content_disposition : str, optional
    ///     The Content-Disposition metadata of the target.
    /// content_encoding : str, optional
    ///     The Content-Encoding metadata of the target.
    /// user_metadata : dict, optional
    ///     The user metadata of the target.
    /// if_match : str, optional
    ///     Compose only when the target has this ETag.
    /// if_none_match : str, optional
    ///     Compose only when the target does not have this ETag.
    /// if_version_match : str, optional
    ///     Compose only when the target has this version.
    /// if_version_not_match : str, optional
    ///     Compose only when the target does not have this version.
    /// if_not_exists : bool, optional
    ///     Compose only when no target exists.
    /// if_not_changed : Metadata, optional
    ///     Compose only when the target still has the version or ETag that
    ///     this `Metadata` from `stat()` or `list()` recorded.
    /// concurrent : int, optional
    ///     The maximum number of backend composition tasks. Defaults to 1.
    ///
    /// Returns
    /// -------
    /// Awaitable[Metadata]
    ///     An awaitable that returns the metadata of the composed object.
    ///
    /// Raises
    /// ------
    /// Unsupported
    ///     If the service does not support compose or an option that is set.
    /// ConfigInvalid
    ///     If `sources` is empty, or if an `if_not_changed` has neither a
    ///     version nor a non-weak ETag.
    /// ConditionNotMatch
    ///     If a target condition is false, or if an `if_not_changed`
    ///     conflicts with an explicit condition.
    /// IsSameFile
    ///     If `target` is one of the sources.
    /// IsADirectory
    ///     If `target` or a source is a directory path.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (sources: "collections.abc.Iterable[str | PathLike[str] | ComposeSource]", target, *,
        cache_control=None,
        content_type=None,
        content_disposition=None,
        content_encoding=None,
        user_metadata=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_not_exists=None,
        if_not_changed=None,
        concurrent=None) -> "collections.abc.Awaitable[Metadata]")]
    pub fn compose<'p>(
        &'p self,
        py: Python<'p>,
        sources: &Bound<'_, PyAny>,
        target: PathBuf,
        cache_control: Option<String>,
        content_type: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        user_metadata: Option<HashMap<String, String>>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_exists: Option<bool>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        concurrent: Option<usize>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let sources = extract_compose_sources(sources)?;
        let target = target.to_string_lossy().to_string();
        let opts = ComposeOptions {
            cache_control,
            content_type,
            content_disposition,
            content_encoding,
            user_metadata,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_exists,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            concurrent,
        };
        let this = self.core.clone();
        future_into_py(py, async move {
            this.compose_options(sources, &target, opts.into())
                .await
                .map_err(format_pyerr)
                .map(Metadata::new)
        })
    }

    /// Rename (move) a file from one path to another.
    ///
    /// Parameters
    /// ----------
    /// source : str
    ///     The path to the source file.
    /// target : str
    ///     The path to the target file.
    /// if_not_exists : bool, optional
    ///     If True, require `rename_with_if_not_exists` and raise `Unsupported`
    ///     if the service lacks it. Raise `ConditionNotMatch` if the target
    ///     already exists, leaving both files unchanged. Defaults to False,
    ///     which allows overwriting.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the rename is finished.
    #[pyo3(signature = (source, target, *, if_not_exists=None) -> "collections.abc.Awaitable[None]")]
    pub fn rename<'p>(
        &'p self,
        py: Python<'p>,
        source: PathBuf,
        target: PathBuf,
        if_not_exists: Option<bool>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let source = source.to_string_lossy().to_string();
        let target = target.to_string_lossy().to_string();
        let opts = RenameOptions { if_not_exists };
        future_into_py(py, async move {
            this.rename_options(&source, &target, opts)
                .await
                .map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Recursively remove all files and directories at the given path.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to remove.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the removal is finished.
    #[pyo3(signature = (path) -> "collections.abc.Awaitable[None]")]
    pub fn remove_all<'p>(&'p self, py: Python<'p>, path: PathBuf) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        future_into_py(py, async move {
            this.delete_with(&path)
                .recursive(true)
                .await
                .map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Check if the operator is able to work correctly.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the check is finished.
    ///
    /// Raises
    /// ------
    /// Exception
    ///     If the operator is not able to work correctly.
    #[pyo3(signature = () -> "collections.abc.Awaitable[None]")]
    pub fn check<'p>(&'p self, py: Python<'p>) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        future_into_py(py, async move {
            this.check().await.map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Create a directory at the given path.
    ///
    /// Notes
    /// -----
    /// To indicate that a path is a directory, it must end with a `/`.
    /// This operation is always recursive, like `mkdir -p`.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the directory.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the directory is created.
    #[pyo3(signature = (path) -> "collections.abc.Awaitable[None]")]
    pub fn create_dir<'p>(&'p self, py: Python<'p>, path: PathBuf) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        future_into_py(py, async move {
            this.create_dir(&path).await.map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Delete a file at the given path.
    ///
    /// Notes
    /// -----
    /// Deleting a path that does not exist succeeds only when the supplied
    /// options are valid and supported and all supplied conditions hold.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version of the file to delete. Only supported on version-aware backends.
    /// recursive : bool, optional
    ///     If True, delete the path recursively.
    ///     Only supported on backends that support recursive delete.
    /// if_match : str, optional
    ///     If set, only delete when the existing object's ETag matches.
    /// if_none_match : str, optional
    ///     If set, only delete when the existing object's ETag does not match.
    /// if_version_match : str, optional
    ///     If set, only delete when the existing object has this version.
    /// if_version_not_match : str, optional
    ///     If set, only delete when the existing object does not have this
    ///     version.
    /// if_not_changed : Metadata, optional
    ///     If set, only delete when the object still has the version or ETag
    ///     that this `Metadata` from `stat()` or `list()` recorded.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the file is deleted.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        version=None,
        recursive=None,
        if_match=None,
        if_none_match=None,
        if_version_match=None,
        if_version_not_match=None,
        if_not_changed=None) -> "collections.abc.Awaitable[None]")]
    pub fn delete<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        version: Option<String>,
        recursive: Option<bool>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_version_match: Option<String>,
        if_version_not_match: Option<String>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = DeleteOptions {
            version,
            recursive,
            if_match,
            if_none_match,
            if_version_match,
            if_version_not_match,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
        };
        future_into_py(py, async move {
            this.delete_options(&path, opts.into())
                .await
                .map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Delete a collection of paths, each with its own or default options.
    ///
    /// Notes
    /// -----
    /// This method collects the iterable and converts its Python path objects
    /// before deletion starts, using memory proportional to the number of paths.
    /// Empty collections do nothing. Paths that do not exist are ignored.
    /// Storage or path-validation errors can leave some paths deleted; this
    /// operation is not atomic and does not guarantee a single remote request.
    /// Use `remove_all` to recursively delete a path prefix.
    ///
    /// Parameters
    /// ----------
    /// paths : Iterable[DeleteEntry]
    ///     The paths to delete. A `(path, options)` pair deletes `path` with
    ///     the `delete()` keyword arguments in `options`, such as
    ///     `{"if_not_changed": metadata}`, and raises `TypeError` for an
    ///     unknown key. A single path is not accepted.
    /// concurrent : int, optional
    ///     The maximum number of backend delete tasks in flight. Each task
    ///     deletes one path, or one batch where the service deletes in
    ///     batches. Defaults to one task at a time.
    ///
    /// Returns
    /// -------
    /// Awaitable[None]
    ///     An awaitable that completes when deletion finishes.
    #[pyo3(signature = (paths: "collections.abc.Iterable[DeleteEntry]", *, concurrent=None) -> "collections.abc.Awaitable[None]")]
    pub fn delete_many<'p>(
        &'p self,
        py: Python<'p>,
        paths: &Bound<'_, PyAny>,
        concurrent: Option<usize>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let paths = extract_delete_entries(paths)?;
        let opts = DeleterOptions { concurrent };
        let this = self.core.clone();
        future_into_py(py, async move {
            if paths.is_empty() {
                return Ok(None::<()>);
            }
            let mut deleter = this
                .deleter_options(opts.into())
                .await
                .map_err(format_pyerr)?;
            deleter.delete_iter(paths).await.map_err(format_pyerr)?;
            deleter.close().await.map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Restore a file from its latest deleted state, or restore a version.
    ///
    /// Restoring a path that is already live succeeds. Without a live file or
    /// a recoverable deleted state, `restore()` raises `NotFound`.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the file.
    /// version : str, optional
    ///     The version to restore as the current version. Requires
    ///     `restore_with_version`.
    /// if_not_exists : bool, optional
    ///     If True, restore only when no file exists at `path`. Requires
    ///     `version` and `restore_with_if_not_exists`.
    ///
    /// Raises
    /// ------
    /// ConfigInvalid
    ///     If `if_not_exists` is set without `version`.
    /// ConditionNotMatch
    ///     If `if_not_exists` is True and a file exists at `path`.
    /// NotFound
    ///     If neither a live file nor a recoverable deleted state exists.
    /// Unsupported
    ///     If the service does not support restore, `version`, or
    ///     `if_not_exists`.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that completes when the file is restored.
    #[pyo3(signature = (path, *, version=None, if_not_exists=None) -> "collections.abc.Awaitable[None]")]
    pub fn restore<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        version: Option<String>,
        if_not_exists: Option<bool>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = RestoreOptions {
            version,
            if_not_exists,
        };
        future_into_py(py, async move {
            this.restore_options(&path, opts)
                .await
                .map_err(format_pyerr)?;
            Ok(None::<()>)
        })
    }

    /// Check if a path exists.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to check.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns True if the path exists, False otherwise.
    #[pyo3(signature = (path) -> "collections.abc.Awaitable[bool]")]
    pub fn exists<'p>(&'p self, py: Python<'p>, path: PathBuf) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        future_into_py(
            py,
            async move { this.exists(&path).await.map_err(format_pyerr) },
        )
    }

    /// List entries in the given directory.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the directory.
    /// limit : int, optional
    ///     The maximum number of entries the service returns per request, as
    ///     a hint. It does not cap the total: iteration continues across
    ///     pages until every entry is returned. Some services, such as fs
    ///     and memory, ignore it.
    /// start_after : str, optional
    ///     The entry to start after.
    /// recursive : bool, optional
    ///     Whether to list recursively.
    /// versions : bool, optional
    ///     Whether to list versions.
    /// deleted : bool, optional
    ///     Whether to list deleted entries.
    /// glob : str, optional
    ///     Filter entries with a case-sensitive Unix shell style glob pattern.
    ///     `opendal.options.ListKwargs` describes the pattern syntax.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns an async iterator over the entries.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, *,
        limit=None,
        start_after=None,
        recursive=None,
        versions=None,
        deleted=None,
        glob=None) -> "collections.abc.Awaitable[collections.abc.AsyncIterable[Entry]]")]
    pub fn list<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        limit: Option<usize>,
        start_after: Option<String>,
        recursive: Option<bool>,
        versions: Option<bool>,
        deleted: Option<bool>,
        glob: Option<String>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = ListOptions {
            limit,
            start_after,
            recursive,
            versions,
            deleted,
            glob,
        };

        future_into_py(py, async move {
            let lister = this
                .lister_options(&path, opts.into())
                .await
                .map_err(format_pyerr)?;
            Ok(AsyncLister::new(lister))
        })
    }

    /// Recursively list entries in the given directory.
    ///
    /// Notes
    /// -----
    /// This method is deprecated. Use `list()` with `recursive=True` instead.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path to the directory.
    /// limit : int, optional
    ///     The maximum number of entries the service returns per request, as
    ///     a hint. It does not cap the total: iteration continues across
    ///     pages until every entry is returned. Some services, such as fs
    ///     and memory, ignore it.
    /// start_after : str, optional
    ///     The entry to start after.
    /// versions : bool, optional
    ///     Whether to list versions.
    /// deleted : bool, optional
    ///     Whether to list deleted entries.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns an async iterator over the entries.
    #[pyo3(signature = (path, *,
        limit=None,
        start_after=None,
        versions=None,
        deleted=None) -> "collections.abc.Awaitable[collections.abc.AsyncIterable[Entry]]")]
    pub fn scan<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        limit: Option<usize>,
        start_after: Option<String>,
        versions: Option<bool>,
        deleted: Option<bool>,
    ) -> PyResult<Bound<'p, PyAny>> {
        self.list(
            py,
            path,
            limit,
            start_after,
            Some(true),
            versions,
            deleted,
            None,
        )
    }

    /// Create a presigned request for a stat operation.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path of the object to stat.
    /// expire_second : int
    ///     The number of seconds until the presigned URL expires.
    /// version : str, optional
    ///     The version of the file.
    /// if_match : str, optional
    ///     The ETag to match.
    /// if_none_match : str, optional
    ///     The ETag to not match.
    /// if_modified_since : datetime, optional
    ///     Only return if modified since this time.
    /// if_unmodified_since : datetime, optional
    ///     Only return if unmodified since this time.
    /// content_type : str, optional
    ///     Override the content type in the presigned response.
    /// cache_control : str, optional
    ///     Override the cache control in the presigned response.
    /// content_disposition : str, optional
    ///     Override the content disposition in the presigned response.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns a presigned request object.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, expire_second, *,
        version=None,
        if_match=None,
        if_none_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_type=None,
        cache_control=None,
        content_disposition=None) -> "collections.abc.Awaitable[PresignedRequest]")]
    pub fn presign_stat<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        expire_second: u64,
        version: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = StatOptions {
            version,
            if_match,
            if_none_match,
            if_modified_since,
            if_unmodified_since,
            content_type,
            cache_control,
            content_disposition,
            ..Default::default()
        };
        future_into_py(py, async move {
            let res = this
                .presign_stat_options(&path, Duration::from_secs(expire_second), opts.into())
                .await
                .map_err(format_pyerr)
                .map(PresignedRequest)?;

            Ok(res)
        })
    }

    /// Create a presigned request for a read operation.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path of the object to read.
    /// expire_second : int
    ///     The number of seconds until the presigned URL expires.
    /// version : str, optional
    ///     The version of the file.
    /// if_match : str, optional
    ///     The ETag to match.
    /// if_none_match : str, optional
    ///     The ETag to not match.
    /// if_modified_since : datetime, optional
    ///     Only return if modified since this time.
    /// if_unmodified_since : datetime, optional
    ///     Only return if unmodified since this time.
    /// content_type : str, optional
    ///     Override the content type in the presigned response.
    /// cache_control : str, optional
    ///     Override the cache control in the presigned response.
    /// content_disposition : str, optional
    ///     Override the content disposition in the presigned response.
    /// offset : int, optional
    ///     The starting byte offset, defaulting to zero.
    /// size : int, optional
    ///     The number of bytes to request. Omit it to read through the end.
    /// if_version_match : str, optional
    ///     Read only when the object matches this version. Use `version` to
    ///     select the version to read.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns a presigned request. Send its returned
    ///     headers, including Range for a partial read.
    ///
    /// Raises
    /// ------
    /// RangeNotSatisfied
    ///     If the size is zero or the end offset exceeds the unsigned 64-bit limit.
    /// Unsupported
    ///     If the service does not support the requested condition.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, expire_second, *,
        version=None,
        if_match=None,
        if_none_match=None,
        if_modified_since=None,
        if_unmodified_since=None,
        content_type=None,
        cache_control=None,
        content_disposition=None,
        offset=None,
        size=None,
        if_version_match=None) -> "collections.abc.Awaitable[PresignedRequest]")]
    pub fn presign_read<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        expire_second: u64,
        version: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_modified_since: Option<jiff::Timestamp>,
        if_unmodified_since: Option<jiff::Timestamp>,
        content_type: Option<String>,
        cache_control: Option<String>,
        content_disposition: Option<String>,
        offset: Option<u64>,
        size: Option<u64>,
        if_version_match: Option<String>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = ReadOptions {
            version,
            if_match,
            if_none_match,
            if_modified_since,
            if_unmodified_since,
            content_type,
            cache_control,
            content_disposition,
            offset,
            size,
            if_version_match,
            ..Default::default()
        };
        future_into_py(py, async move {
            opts.validate_presign_range()?;
            let res = this
                .presign_read_options(&path, Duration::from_secs(expire_second), opts.into())
                .await
                .map_err(format_pyerr)
                .map(PresignedRequest)?;

            Ok(res)
        })
    }

    /// Create a presigned request for a write operation.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path of the object to write to.
    /// expire_second : int
    ///     The number of seconds until the presigned URL expires.
    /// content_type : str, optional
    ///     The content type header to set on the file.
    /// content_disposition : str, optional
    ///     The content disposition header to set on the file.
    /// content_encoding : str, optional
    ///     The content encoding header to set on the file.
    /// cache_control : str, optional
    ///     The cache control header to set on the file.
    /// if_match : str, optional
    ///     The ETag to match when writing the file.
    /// if_none_match : str, optional
    ///     The ETag to not match when writing the file.
    /// if_not_exists : bool, optional
    ///     Whether to fail if the file already exists.
    /// user_metadata : dict, optional
    ///     The user metadata to set on the file.
    /// content_language : str, optional
    ///     The content language to set on the file when supported by the service.
    /// if_version_match : str, optional
    ///     Write only when the current object matches this version.
    /// if_not_changed : Metadata, optional
    ///     Write only when the current object matches the identity in this
    ///     metadata. Prefer a supported version match, otherwise use a strong ETag.
    /// checksum : tuple[ChecksumAlgorithm, bytes], optional
    ///     A precomputed `(algorithm, digest)` tuple with the raw digest bytes.
    ///     The service verifies the checksum when the client sends the upload.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns a presigned request. Send its returned
    ///     headers with the upload.
    ///
    /// Raises
    /// ------
    /// ConfigInvalid
    ///     If the checksum digest has the wrong length or the metadata lacks
    ///     a version and a strong ETag.
    /// ConditionNotMatch
    ///     If the metadata identity conflicts with an explicit condition.
    /// Unsupported
    ///     If the service cannot enforce the requested condition or checksum
    ///     on a presigned upload. Providing a checksum name without its digest
    ///     also raises this error.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path, expire_second, *,
        content_type=None,
        content_disposition=None,
        content_encoding=None,
        cache_control=None,
        if_match=None,
        if_none_match=None,
        if_not_exists=None,
        user_metadata=None,
        content_language=None,
        if_version_match=None,
        if_not_changed=None,
        checksum: "tuple[ChecksumAlgorithm, bytes] | None" = None) -> "collections.abc.Awaitable[PresignedRequest]")]
    pub fn presign_write<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        expire_second: u64,
        content_type: Option<String>,
        content_disposition: Option<String>,
        content_encoding: Option<String>,
        cache_control: Option<String>,
        if_match: Option<String>,
        if_none_match: Option<String>,
        if_not_exists: Option<bool>,
        user_metadata: Option<HashMap<String, String>>,
        content_language: Option<String>,
        if_version_match: Option<String>,
        if_not_changed: Option<PyRef<'_, Metadata>>,
        checksum: Option<&Bound<PyAny>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = WriteOptions {
            content_type,
            content_disposition,
            content_encoding,
            cache_control,
            if_match,
            if_none_match,
            if_not_exists,
            user_metadata,
            content_language,
            if_version_match,
            if_not_changed: if_not_changed.map(|meta| meta.to_core()),
            checksum: checksum.map(parse_write_checksum).transpose()?,
            ..Default::default()
        };
        future_into_py(py, async move {
            let res = this
                .presign_write_options(&path, Duration::from_secs(expire_second), opts.into())
                .await
                .map_err(format_pyerr)
                .map(PresignedRequest)?;

            Ok(res)
        })
    }

    /// Create a presigned request for a delete operation.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     The path of the object to delete.
    /// expire_second : int
    ///     The number of seconds until the presigned URL expires.
    /// version : str, optional
    ///     The version of the file to delete.
    ///
    /// Returns
    /// -------
    /// coroutine
    ///     An awaitable that returns a presigned request object.
    #[pyo3(signature = (path, expire_second, *, version=None) -> "collections.abc.Awaitable[PresignedRequest]")]
    pub fn presign_delete<'p>(
        &'p self,
        py: Python<'p>,
        path: PathBuf,
        expire_second: u64,
        version: Option<String>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let this = self.core.clone();
        let path = path.to_string_lossy().to_string();
        let opts = DeleteOptions {
            version,
            ..Default::default()
        };
        future_into_py(py, async move {
            let res = this
                .presign_delete_options(&path, Duration::from_secs(expire_second), opts.into())
                .await
                .map_err(format_pyerr)
                .map(PresignedRequest)?;

            Ok(res)
        })
    }

    /// Get all capabilities of this operator.
    ///
    /// Returns
    /// -------
    /// Capability
    ///     The capability of the operator.
    pub fn capability(&self) -> PyResult<Capability> {
        Ok(capability::Capability::new(self.core.info().capability()))
    }

    /// Get the storage properties of the composed operator.
    pub fn hints(&self) -> Hints {
        Hints::new(self.core.info().hints())
    }

    /// Create a new blocking `Operator` from this async operator.
    ///
    /// Returns
    /// -------
    /// Operator
    ///     The blocking operator.
    pub fn to_operator(&self, py: Python) -> PyResult<Operator> {
        let runtime = get_runtime()?;
        let _guard = runtime.enter();
        let op = ocore::blocking::Operator::new(self.core.clone()).map_err(format_pyerr)?;

        Ok(Operator {
            core: op,
            __scheme: self.__scheme.clone(),
            __map: self.__map.clone(),
            layers: self.layers.iter().map(|l| l.clone_ref(py)).collect(),
        })
    }

    fn __repr__(&self) -> String {
        let info = self.core.info();
        let name = info.name();
        if name.is_empty() {
            format!(
                "AsyncOperator(\"{}\", root=\"{}\")",
                info.scheme(),
                info.root()
            )
        } else {
            format!(
                "AsyncOperator(\"{}\", root=\"{}\", name=\"{name}\")",
                info.scheme(),
                info.root()
            )
        }
    }
    fn __reduce__(&self, py: Python) -> PyResult<Py<PyAny>> {
        let reconstructor = py
            .import("opendal._opendal")?
            .getattr("_reconstruct_async_operator")?;
        let args = if self.layers.is_empty() {
            (&self.__scheme, &self.__map).into_py_any(py)?
        } else {
            (&self.__scheme, &self.__map, &self.layers).into_py_any(py)?
        };
        PyTuple::new(py, [reconstructor.into_py_any(py)?, args])?.into_py_any(py)
    }
}

/// A presigned request.
///
/// This contains the information required to make a request to the
/// underlying service, including the URL, method, and headers.
#[pyclass(module = "opendal.types")]
pub struct PresignedRequest(ocore::raw::PresignedRequest);
#[pymethods]
impl PresignedRequest {
    /// The URL of this request.
    #[getter]
    pub fn url(&self) -> String {
        self.0.uri().to_string()
    }

    /// The HTTP method of this request.
    #[getter]
    pub fn method(&self) -> &str {
        self.0.method().as_str()
    }

    /// The HTTP headers of this request.
    ///
    /// Returns
    /// -------
    /// dict
    ///     The HTTP headers of this request.
    #[getter]
    pub fn headers(&self) -> PyResult<HashMap<&str, &str>> {
        let mut headers = HashMap::new();
        for (k, v) in self.0.header().iter() {
            let k = k.as_str();
            let v = v
                .to_str()
                .map_err(|err| Unexpected::new_err(err.to_string()))?;
            if headers.insert(k, v).is_some() {
                return Err(Unexpected::new_err("duplicate header"));
            }
        }
        Ok(headers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_delete_entries_preserves_path_protocol() -> PyResult<()> {
        Python::initialize();
        Python::attach(|py| {
            let input = PyModule::from_code(
                py,
                c"
class InstancePath:
    def __get__(self, entry, owner):
        if entry is None:
            raise AttributeError('path method requires an instance')
        return entry.resolve_path

class PathTuple(tuple):
    __fspath__ = InstancePath()

    def resolve_path(self):
        if self[0] == 'unavailable':
            raise path_error
        return 'scoped/' + self[0]

class HiddenNamespace(type):
    def __getattribute__(cls, name):
        if name in ('__mro__', '__dict__'):
            raise AttributeError(name)
        return super().__getattribute__(name)

class InheritedPath(PathTuple, metaclass=HiddenNamespace):
    pass

class DeletePair(tuple):
    pass

path_error = OSError('path lookup failed')
paths = [
    InheritedPath(('item', {})),
    ('old', {'version': 'v1'}),
    DeletePair(('branch/', {'recursive': True})),
]
invalid_paths = ['earlier', InheritedPath(('unavailable', {}))]
",
                c"",
                c"test_delete_entries",
            )?;

            assert_eq!(
                extract_delete_entries(&input.getattr("paths")?)?,
                [
                    ("scoped/item".to_owned(), Default::default()),
                    ("old".to_owned(), {
                        let mut options = ocore::options::DeleteOptions::default();
                        options.version = Some("v1".to_owned());
                        options
                    },),
                    ("branch/".to_owned(), {
                        let mut options = ocore::options::DeleteOptions::default();
                        options.recursive = true;
                        options
                    },),
                ],
            );
            let error = extract_delete_entries(&input.getattr("invalid_paths")?).unwrap_err();
            assert!(error.value(py).is(&input.getattr("path_error")?));
            Ok(())
        })
    }
}
