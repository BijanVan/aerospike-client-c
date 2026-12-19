/*
 * Copyright 2008-2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
#pragma once

#include <aerospike/as_module.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * WebAssembly UDF module singleton for client-side stream aggregation.
 *
 * Registered alongside `mod_lua` using the shared `as_module` / `as_module_hooks` interface
 * (`apply_record` is `NULL`; record UDFs execute server-side only).
 *
 * Supported `as_module` hooks and events (when built with `USE_WASM=1` / `AS_USE_WASM`):
 * - `update` events:
 *   - `AS_MODULE_EVENT_CONFIGURE`: applies `as_config_wasm*` (or defaults if NULL) and swaps the
 *     lazy refcounted runtime without blocking in-flight queries.
 *   - `AS_MODULE_EVENT_FILE_SCAN`: scans `user_path` (or `AS_CONFIG_WASM_USER_PATH` then
 *     `lua.user_path`) and registers discovered `.wasm` modules on a best-effort basis
 *     (individual registration failures are logged while scanning continues; returning `0` does not
 *     guarantee every discovered module compiled successfully).
 *   - `AS_MODULE_EVENT_FILE_ADD`: expects a filename with `.wasm` suffix (e.g., `"my.wasm"`),
 *     locates it on disk, and registers it under its stem.
 *   - `AS_MODULE_EVENT_FILE_REMOVE`: expects a filename with `.wasm` suffix and unpublishes its stem.
 *   - `AS_MODULE_EVENT_CLEAR_CACHE`: renews live module generations and retries failed modules.
 * - `validate`: compiles and probes `.wasm` bytes without publishing them.
 * - `apply_stream`: takes a module stem (without `.wasm`) and runs `StreamScope::kClient` stream
 *   aggregation over `istream` / `ostream`. Destroys every non-`AS_STREAM_END` `as_val*` popped
 *   from `istream` (including on timeout), transfers ownership of each emitted `as_val*` to
 *   `ostream`, writes `AS_STREAM_END` on success, and treats a non-`AS_STREAM_OK` return from
 *   `ostream` write as early termination (matching `mod_lua`) rather than a UDF execution error.
 * - `destroy`: releases the global runtime reference and cleans up the calling thread's worker.
 *
 * Disabled-stub behavior (when built with `USE_WASM=0`, i.e., `AS_USE_WASM` undefined):
 * `mod_wasm` remains linkable with `source == NULL`; `update` and `destroy` are no-ops returning
 * `0`; `validate` and `apply_stream` fail closed returning `1` with
 * `"WASM support not enabled in this build"`.
 */
AS_EXTERN extern as_module mod_wasm;

#ifdef __cplusplus
} // end extern "C"
#endif
