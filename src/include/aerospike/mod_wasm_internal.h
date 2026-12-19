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

#include <aerospike/as_list.h>
#include <aerospike/as_result.h>
#include <aerospike/as_status.h>
#include <aerospike/as_stream.h>
#include <aerospike/as_udf_context.h>
#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct mod_wasm_client_call_s mod_wasm_client_call_t;

void
mod_wasm_client_set_lua_fallback_path(const char* lua_user_path);

bool
mod_wasm_client_prepare_stream(const char* module_name, as_list* args,
	mod_wasm_client_call_t** out_call);

as_status
mod_wasm_client_call_prep_status(const mod_wasm_client_call_t* call);

const char*
mod_wasm_client_call_prep_error(const mod_wasm_client_call_t* call);

uint64_t
mod_wasm_client_call_deadline_ns(const mod_wasm_client_call_t* call,
	uint64_t start_ns, uint32_t total_timeout_ms);

as_status
mod_wasm_client_execute_stream(mod_wasm_client_call_t* call,
	as_udf_context* ctx, const char* filename, const char* function,
	as_stream* istream, as_stream* ostream, uint64_t deadline_ns,
	uint32_t* abort_flag, as_result* res);

void
mod_wasm_client_call_destroy(mod_wasm_client_call_t* call);

#ifdef __cplusplus
} // end extern "C"
#endif
