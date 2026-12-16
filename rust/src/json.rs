//! A `json=` dict or list written straight to JSON, for the plain values almost every body is
//! made of, skipping the `serde_json::Value` tree `request.rs` otherwise builds first.
//!
//! The bytes are the tree's own: serde_json's serializer is driven with the calls `Value`'s
//! `Serialize` makes for what pythonize's `depythonize` would have built (a `dict`'s keys in
//! `BTreeMap` order, an `int` as `i64`/`u64`, a non-finite `float` as `null`). Anything else (a
//! subclass, a non-`str` key, an `int` beyond 64 bits, `bytes`, a set, any other object, a
//! nesting deeper than `MAX_DEPTH`) declines, and the caller takes the tree's path, so every
//! other value is accepted or refused exactly as before.
use std::cell::RefCell;

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use serde::ser::{Error, SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};

/// Deeper values go to the tree's path, which has no limit of its own to match.
const MAX_DEPTH: usize = 64;

struct Plain<'a, 'py> {
    value: &'a Bound<'py, PyAny>,
    depth: usize,
}

impl<'py> Plain<'_, 'py> {
    fn child<'a>(&self, value: &'a Bound<'py, PyAny>) -> Plain<'a, 'py> {
        Plain { value, depth: self.depth + 1 }
    }
}

fn declined<E: Error>() -> E {
    E::custom("not a plain JSON value")
}

impl Serialize for Plain<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let value = self.value;
        if value.is_none() {
            return serializer.serialize_unit();
        }
        if let Ok(text) = value.cast_exact::<PyString>() {
            return serializer.serialize_str(text.to_str().map_err(|_| declined())?);
        }
        if let Ok(flag) = value.cast_exact::<PyBool>() {
            return serializer.serialize_bool(flag.is_true());
        }
        if value.is_exact_instance_of::<PyInt>() {
            if let Ok(number) = value.extract::<i64>() {
                return serializer.serialize_i64(number);
            }
            return match value.extract::<u64>() {
                Ok(number) => serializer.serialize_u64(number),
                Err(_) => Err(declined()),
            };
        }
        if let Ok(number) = value.cast_exact::<PyFloat>() {
            return serializer.serialize_f64(number.value());
        }
        if self.depth == MAX_DEPTH {
            return Err(declined());
        }
        if let Ok(list) = value.cast_exact::<PyList>() {
            // No length: on a free-threaded build another thread can resize the list meanwhile,
            // and serde_json writes a `Some(0)` sequence as `[]` before its elements.
            let mut seq = serializer.serialize_seq(None)?;
            for item in list.iter() {
                seq.serialize_element(&self.child(&item))?;
            }
            return seq.end();
        }
        if let Ok(tuple) = value.cast_exact::<PyTuple>() {
            let mut seq = serializer.serialize_seq(Some(tuple.len()))?;
            for item in tuple.iter() {
                seq.serialize_element(&self.child(&item))?;
            }
            return seq.end();
        }
        let Ok(dict) = value.cast_exact::<PyDict>() else {
            return Err(declined());
        };
        // Read under the dict's lock: on a free-threaded build another thread resizing it
        // mid-read would make pyo3's iterator panic.
        let entries = RefCell::new(Vec::with_capacity(dict.len()));
        dict.locked_for_each(|key, value| {
            entries.borrow_mut().push((key, value));
            Ok(())
        })
        .map_err(|_| declined())?;
        let entries: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>)> = entries.into_inner();
        let mut keys = Vec::with_capacity(entries.len());
        for (index, (key, _)) in entries.iter().enumerate() {
            let key = key.cast_exact::<PyString>().map_err(|_| declined())?;
            keys.push((key.to_str().map_err(|_| declined())?, index));
        }
        // `BTreeMap<String, Value>`'s order: by the keys' bytes.
        keys.sort_unstable();
        let mut map = serializer.serialize_map(Some(keys.len()))?;
        for (key, index) in keys {
            map.serialize_entry(key, &self.child(&entries[index].1))?;
        }
        map.end()
    }
}

/// `body` as JSON, or `None` if it holds anything this doesn't write (see the module's doc).
fn plain(body: &Bound<'_, PyAny>) -> Option<Vec<u8>> {
    serde_json::to_vec(&Plain { value: body, depth: 0 }).ok()
}

/// A `json=` dict or list as its body: written directly when it's plain, else through the
/// `serde_json::Value` tree.
pub(crate) fn body(body: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Some(bytes) = plain(body) {
        return Ok(bytes);
    }
    let value: serde_json::Value = pythonize::depythonize(body)?;
    serde_json::to_vec(&value).map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}
