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

#include <aerospike/mod_wasm.h>
#include <aerospike/mod_wasm_internal.h>

#include <aerospike/as_aerospike.h>
#include <aerospike/as_arraylist.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_boolean.h>
#include <aerospike/as_bytes.h>
#include <aerospike/as_config.h>
#include <aerospike/as_dir.h>
#include <aerospike/as_double.h>
#include <aerospike/as_geojson.h>
#include <aerospike/as_integer.h>
#include <aerospike/as_list.h>
#include <aerospike/as_log_macros.h>
#include <aerospike/as_map.h>
#include <aerospike/as_module.h>
#include <aerospike/as_nil.h>
#include <aerospike/as_orderedmap.h>
#include <aerospike/as_result.h>
#include <aerospike/as_string.h>
#include <aerospike/as_timer.h>
#include <aerospike/as_udf_context.h>
#include <aerospike/as_val.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>

#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#if defined(AS_USE_WASM)
#include <pthread.h>
#include <sys/stat.h>
#include "mod_wasm_runtime.h"
#endif

//==========================================================
// Constants & Types.
//

// Match aerospike::wasm wire frame limits (modules/mod-wasm/shared/inc/plugin_abi.h).
#define MOD_WASM_MAX_WIRE_DEPTH 32U
#define MOD_WASM_MAX_WIRE_ELEMENTS 65536U
#define MOD_WASM_MAX_WIRE_BYTES (4U * 1024U * 1024U)
#define MOD_WASM_ERR_BUF_SZ 1024U
#define MOD_WASM_LOG_MSG_MAX 1024U
#define MOD_WASM_STEM_MAX_SZ 128U
#define MOD_WASM_FILE_PATH_MAX_SZ (AS_CONFIG_PATH_MAX_SIZE + MOD_WASM_STEM_MAX_SZ + 8U)
#define MOD_WASM_CLIENT_DEFAULT_CALL_TIMEOUT_MS 30000U

#if defined(AS_USE_WASM)

typedef struct mod_wasm_rt_box_s {
	mod_wasm_runtime_t* runtime;
	uint32_t refcount;
} mod_wasm_rt_box;

struct mod_wasm_client_call_s {
	mod_wasm_rt_box* rt_box;
	mod_wasm_val_t* args;
	uint32_t call_timeout_ms;
	as_status prep_status;
	char prep_error[MOD_WASM_ERR_BUF_SZ];
};

typedef struct mod_wasm_client_state_s {
	mod_wasm_rt_box* rt_box;
	as_config_wasm cfg;
	uint64_t config_gen;
	char lua_fallback_path[AS_CONFIG_PATH_MAX_SIZE];
	char init_error[MOD_WASM_ERR_BUF_SZ];
} mod_wasm_client_state;

typedef struct mod_wasm_client_call_ctx_s {
	as_udf_context* udf_ctx;
	as_stream* istream;
	as_stream* ostream;
	uint64_t deadline_ns;
	uint32_t* abort_flag;
	bool ostream_aborted;
} mod_wasm_client_call_ctx;

typedef struct wasm_conv_budget_s {
	size_t remaining_elements;
	size_t remaining_bytes;
	bool limit_exceeded;
} wasm_conv_budget;

typedef struct as_list_to_wasm_ctx_s {
	mod_wasm_val_t* list;
	wasm_conv_budget* budget;
	uint32_t depth;
	bool ok;
} as_list_to_wasm_ctx;

typedef struct as_map_to_wasm_ctx_s {
	mod_wasm_val_t* map;
	wasm_conv_budget* budget;
	uint32_t depth;
	bool ok;
} as_map_to_wasm_ctx;

typedef struct wasm_list_to_as_ctx_s {
	as_arraylist* list;
	uint32_t depth;
	bool ok;
} wasm_list_to_as_ctx;

typedef struct wasm_map_to_as_ctx_s {
	as_orderedmap* map;
	uint32_t depth;
	bool ok;
} wasm_map_to_as_ctx;

//==========================================================
// Forward declarations.
//

static int hook_destroy(as_module* m);
static int hook_update(as_module* m, as_module_event* e);
static int hook_validate(as_module* m, as_aerospike* as, const char* filename,
	const char* content, uint32_t size, as_module_error* err);
static int hook_apply_stream(as_module* m, as_udf_context* ctx,
	const char* filename, const char* function, as_stream* istream,
	as_list* args, as_stream* ostream, as_result* res);

static mod_wasm_val_t* as_val_to_wasm(const as_val* val, uint32_t depth,
	wasm_conv_budget* budget);
static as_val* wasm_to_as_val(const mod_wasm_val_t* val, uint32_t depth);

//==========================================================
// Globals.
//

// g_state_lock protects g_wasm_state configuration, rt_box swap, and module loads.
// It is NEVER held during WASM execution, validation, or external application callbacks,
// preventing reentrant reconfiguration deadlocks while rt_box refcounting keeps active runtimes alive.
static pthread_mutex_t g_state_lock = PTHREAD_MUTEX_INITIALIZER;

static mod_wasm_client_state g_wasm_state = {
	.rt_box = NULL,
	.cfg = { .cache_enabled = true },
	.config_gen = 0,
	.lua_fallback_path = { 0 },
	.init_error = { 0 },
};

static const as_map_hooks* g_orderedmap_hooks = NULL;
static pthread_once_t g_orderedmap_hooks_once = PTHREAD_ONCE_INIT;

static void
init_orderedmap_hooks(void)
{
	as_orderedmap sample;
	as_orderedmap_init(&sample, 0);
	g_orderedmap_hooks = sample._.hooks;
	as_orderedmap_destroy(&sample);
}

static inline mod_wasm_rt_box*
rt_box_retain(mod_wasm_rt_box* box)
{
	if (box != NULL) {
		__atomic_fetch_add(&box->refcount, 1U, __ATOMIC_RELAXED);
	}
	return box;
}

static void
rt_box_release(mod_wasm_rt_box* box)
{
	if (box == NULL) {
		return;
	}

	if (__atomic_sub_fetch(&box->refcount, 1U, __ATOMIC_ACQ_REL) == 0U) {
		if (box->runtime != NULL) {
			mod_wasm_runtime_destroy(box->runtime);
		}
		cf_free(box);
	}
}

static const as_module_hooks g_mod_wasm_hooks = {
	.destroy = hook_destroy,
	.update = hook_update,
	.validate = hook_validate,
	.apply_record = NULL,
	.apply_stream = hook_apply_stream,
};

as_module mod_wasm = {
	.source = &g_wasm_state,
	.hooks = &g_mod_wasm_hooks,
};

//==========================================================
// Helpers - naming & paths.
//

static bool
is_valid_stem(const char* stem)
{
	if (stem == NULL || stem[0] == '\0') {
		return false;
	}

	if (strcmp(stem, ".") == 0 || strcmp(stem, "..") == 0) {
		return false;
	}

	size_t len = 0;

	for (const char* p = stem; *p != '\0'; p++) {
		if (*p == '/' || *p == '\\') {
			return false;
		}
		len++;
		if (len >= MOD_WASM_STEM_MAX_SZ) {
			return false;
		}
	}

	return true;
}

static bool
extract_wasm_stem(const char* filename, char* out_stem, size_t out_cap)
{
	if (filename == NULL || out_stem == NULL || out_cap == 0) {
		return false;
	}

	size_t len = strlen(filename);

	if (len <= 5 || strcmp(filename + len - 5, ".wasm") != 0) {
		return false;
	}

	size_t stem_len = len - 5;

	if (stem_len == 0 || stem_len >= out_cap) {
		return false;
	}

	memcpy(out_stem, filename, stem_len);
	out_stem[stem_len] = '\0';
	return is_valid_stem(out_stem);
}

static bool
build_wasm_path(const char* dir, const char* stem, char* out_path, size_t out_cap)
{
	if (dir == NULL || dir[0] == '\0' || ! is_valid_stem(stem) ||
		out_path == NULL || out_cap == 0) {
		return false;
	}

	size_t dir_len = strlen(dir);

	while (dir_len > 1 && dir[dir_len - 1] == '/') {
		dir_len--;
	}

	int n;

	if (dir_len == 1 && dir[0] == '/') {
		n = snprintf(out_path, out_cap, "/%s.wasm", stem);
	}
	else {
		n = snprintf(out_path, out_cap, "%.*s/%s.wasm", (int)dir_len, dir, stem);
	}

	return n > 0 && (size_t)n < out_cap;
}

static bool
is_regular_file(const char* path)
{
	struct stat st;
	return path != NULL && stat(path, &st) == 0 && S_ISREG(st.st_mode);
}

// Resolves <stem>.wasm on disk under g_state_lock.
// If cfg.user_path is explicitly configured (non-empty), searches only cfg.user_path.
// Otherwise searches AS_CONFIG_WASM_USER_PATH then lua_fallback_path (never implicit ".").
static bool
find_wasm_file_locked(const mod_wasm_client_state* state, const char* stem,
	char* out_path, size_t out_cap)
{
	if (! is_valid_stem(stem)) {
		return false;
	}

	if (state->cfg.user_path[0] != '\0') {
		return build_wasm_path(state->cfg.user_path, stem, out_path, out_cap) &&
			is_regular_file(out_path);
	}

	const char* candidates[2] = {
		AS_CONFIG_WASM_USER_PATH,
		state->lua_fallback_path,
	};

	for (size_t i = 0; i < 2; i++) {
		if (candidates[i][0] == '\0') {
			continue;
		}
		if (build_wasm_path(candidates[i], stem, out_path, out_cap) &&
			is_regular_file(out_path)) {
			return true;
		}
	}

	return false;
}

//==========================================================
// Helpers - budgets, timing, and value bridge.
//

static inline bool
budget_take_bytes(wasm_conv_budget* budget, size_t n)
{
	if (n > budget->remaining_bytes) {
		budget->limit_exceeded = true;
		return false;
	}

	budget->remaining_bytes -= n;
	return true;
}

static inline bool
budget_take_elements(wasm_conv_budget* budget, size_t count)
{
	if (count > budget->remaining_elements) {
		budget->limit_exceeded = true;
		return false;
	}

	budget->remaining_elements -= count;
	return true;
}

static bool
is_supported_blob_subtype(uint8_t subtype)
{
	switch (subtype) {
	case AS_BYTES_BLOB:
	case AS_BYTES_JAVA:
	case AS_BYTES_CSHARP:
	case AS_BYTES_PYTHON:
	case AS_BYTES_RUBY:
	case AS_BYTES_PHP:
	case AS_BYTES_ERLANG:
	case AS_BYTES_VECTOR:
	case AS_BYTES_HLL:
	case AS_BYTES_MAP:
	case AS_BYTES_LIST:
		return true;
	default:
		return false;
	}
}

static inline bool
ctx_is_timed_out(const mod_wasm_client_call_ctx* c)
{
	if (c == NULL) {
		return false;
	}

	if (c->deadline_ns != 0 && cf_getns() >= c->deadline_ns) {
		return true;
	}

	if (c->udf_ctx != NULL && c->udf_ctx->timer != NULL &&
		as_timer_timedout(c->udf_ctx->timer)) {
		return true;
	}

	return false;
}

static int64_t
compute_timeout_ns(const as_udf_context* ctx, uint64_t deadline_ns)
{
	if (deadline_ns != 0) {
		uint64_t now = cf_getns();

		if (now >= deadline_ns) {
			return -1;
		}

		uint64_t rem = deadline_ns - now;
		return (rem > (uint64_t)INT64_MAX) ? INT64_MAX : (int64_t)rem;
	}

	if (ctx != NULL && ctx->timer != NULL) {
		if (as_timer_timedout(ctx->timer)) {
			return -1;
		}

		uint64_t ms = as_timer_timeslice(ctx->timer);

		if (ms > (uint64_t)(INT64_MAX / 1000000ULL)) {
			return INT64_MAX;
		}

		return (int64_t)(ms * 1000000ULL);
	}

	return 0;
}

static void
set_wasm_failure(as_result* res, const char* msg)
{
	if (res == NULL) {
		return;
	}

	const char* text = (msg != NULL && msg[0] != '\0')
		? msg
		: "WASM client execution error";
	as_string* s = as_string_new_strdup(text);

	if (s != NULL) {
		as_result_setfailure(res, (as_val*)s);
	}
	else {
		as_result_setfailure(res, NULL);
	}
}

static bool
as_list_to_wasm_cb(as_val* val, void* udata)
{
	as_list_to_wasm_ctx* ctx = (as_list_to_wasm_ctx*)udata;
	mod_wasm_val_t* elem = as_val_to_wasm(val, ctx->depth + 1, ctx->budget);

	if (elem == NULL) {
		ctx->ok = false;
		return false;
	}

	if (! mod_wasm_val_list_push(ctx->list, elem)) {
		ctx->ok = false;
		return false;
	}

	return true;
}

static bool
as_map_to_wasm_cb(const as_val* key, const as_val* val, void* udata)
{
	as_map_to_wasm_ctx* ctx = (as_map_to_wasm_ctx*)udata;
	mod_wasm_val_t* wk = as_val_to_wasm(key, ctx->depth + 1, ctx->budget);

	if (wk == NULL) {
		ctx->ok = false;
		return false;
	}

	mod_wasm_val_t* wv = as_val_to_wasm(val, ctx->depth + 1, ctx->budget);

	if (wv == NULL) {
		mod_wasm_val_destroy(wk);
		ctx->ok = false;
		return false;
	}

	mod_wasm_map_entry_t entry = { .key = wk, .value = wv };

	if (! mod_wasm_val_map_put(ctx->map, entry)) {
		ctx->ok = false;
		return false;
	}

	return true;
}

// Read-only traversal of as_orderedmap without triggering as_orderedmap_merge().
static bool
orderedmap_foreach_readonly(const as_orderedmap* om, as_map_to_wasm_ctx* cb_ctx)
{
	uint32_t src_ix = 0;

	for (uint32_t h = 0; h < om->hold_count; h++) {
		uint32_t loc = om->hold_locations[h];

		while (src_ix < loc && src_ix < om->count) {
			if (! as_map_to_wasm_cb(om->table[src_ix].key,
					om->table[src_ix].value, cb_ctx)) {
				return false;
			}
			src_ix++;
		}

		if (! as_map_to_wasm_cb(om->hold_table[h].key, om->hold_table[h].value,
				cb_ctx)) {
			return false;
		}
	}

	while (src_ix < om->count) {
		if (! as_map_to_wasm_cb(om->table[src_ix].key, om->table[src_ix].value,
				cb_ctx)) {
			return false;
		}
		src_ix++;
	}

	return true;
}

static mod_wasm_val_t*
as_val_to_wasm(const as_val* val, uint32_t depth, wasm_conv_budget* budget)
{
	if (depth > MOD_WASM_MAX_WIRE_DEPTH) {
		budget->limit_exceeded = true;
		return NULL;
	}

	if (val == NULL) {
		if (! budget_take_bytes(budget, 1)) {
			return NULL;
		}
		return mod_wasm_val_new_null();
	}

	switch (as_val_type(val)) {
	case AS_NIL:
		if (! budget_take_bytes(budget, 1)) {
			return NULL;
		}
		return mod_wasm_val_new_null();

	case AS_BOOLEAN:
		if (! budget_take_bytes(budget, 2)) {
			return NULL;
		}
		return mod_wasm_val_new_bool(as_boolean_get(as_boolean_fromval(val)));

	case AS_INTEGER:
		if (! budget_take_bytes(budget, 9)) {
			return NULL;
		}
		return mod_wasm_val_new_int64(as_integer_get(as_integer_fromval(val)));

	case AS_DOUBLE:
		if (! budget_take_bytes(budget, 9)) {
			return NULL;
		}
		return mod_wasm_val_new_float64(as_double_get(as_double_fromval(val)));

	case AS_STRING: {
		const as_string* s = as_string_fromval(val);
		const char* ptr = as_string_get(s);
		size_t len = (ptr != NULL)
			? (s->len == SIZE_MAX ? strlen(ptr) : s->len)
			: 0;

		if (! budget_take_bytes(budget, 5) || ! budget_take_bytes(budget, len)) {
			return NULL;
		}

		return mod_wasm_val_new_string(ptr != NULL ? ptr : "", len);
	}

	case AS_GEOJSON: {
		const as_geojson* g = as_geojson_fromval(val);
		const char* ptr = as_geojson_get(g);
		size_t len = (ptr != NULL)
			? (g->len == SIZE_MAX ? strlen(ptr) : g->len)
			: 0;

		if (! budget_take_bytes(budget, 5) || ! budget_take_bytes(budget, len)) {
			return NULL;
		}

		return mod_wasm_val_new_geojson(ptr != NULL ? ptr : "", len);
	}

	case AS_BYTES: {
		as_bytes* b = as_bytes_fromval(val);
		const uint8_t* ptr = as_bytes_get(b);
		uint32_t sz = as_bytes_size(b);

		if (b->type == AS_BYTES_BLOB || b->type == AS_BYTES_UNDEF) {
			if (! budget_take_bytes(budget, 5) ||
				! budget_take_bytes(budget, (size_t)sz)) {
				return NULL;
			}
			return mod_wasm_val_new_blob(ptr, (size_t)sz);
		}

		if (! budget_take_bytes(budget, 6) ||
			! budget_take_bytes(budget, (size_t)sz)) {
			return NULL;
		}

		return mod_wasm_val_new_typed_blob((uint8_t)b->type, ptr, (size_t)sz);
	}

	case AS_LIST: {
		as_list* l = as_list_fromval((as_val*)val);
		uint32_t count = as_list_size(l);

		if (! budget_take_bytes(budget, 5) ||
			! budget_take_elements(budget, (size_t)count)) {
			return NULL;
		}

		mod_wasm_val_t* wlist = mod_wasm_val_new_list((size_t)count);

		if (wlist == NULL) {
			return NULL;
		}

		as_list_to_wasm_ctx cb_ctx = {
			.list = wlist,
			.budget = budget,
			.depth = depth,
			.ok = true,
		};

		if (! as_list_foreach(l, as_list_to_wasm_cb, &cb_ctx) || ! cb_ctx.ok) {
			mod_wasm_val_destroy(wlist);
			return NULL;
		}

		return wlist;
	}

	case AS_MAP: {
		const as_map* m = as_map_fromval(val);
		uint32_t count = as_map_size(m);

		if (count > MOD_WASM_MAX_WIRE_ELEMENTS / 2) {
			budget->limit_exceeded = true;
			return NULL;
		}

		if (! budget_take_bytes(budget, 5) ||
			! budget_take_elements(budget, (size_t)count * 2)) {
			return NULL;
		}

		mod_wasm_val_t* wmap = mod_wasm_val_new_map((size_t)count);

		if (wmap == NULL) {
			return NULL;
		}

		as_map_to_wasm_ctx cb_ctx = {
			.map = wmap,
			.budget = budget,
			.depth = depth,
			.ok = true,
		};

		bool iter_ok = (g_orderedmap_hooks != NULL &&
						m->hooks == g_orderedmap_hooks)
			? orderedmap_foreach_readonly((const as_orderedmap*)m, &cb_ctx)
			: as_map_foreach(m, as_map_to_wasm_cb, &cb_ctx);

		if (! iter_ok || ! cb_ctx.ok) {
			mod_wasm_val_destroy(wmap);
			return NULL;
		}

		return wmap;
	}

	default:
		return NULL;
	}
}

static mod_wasm_val_t*
as_val_to_wasm_root(const as_val* val, bool* out_limit_exceeded)
{
	wasm_conv_budget budget = {
		.remaining_elements = MOD_WASM_MAX_WIRE_ELEMENTS - 1,
		.remaining_bytes = MOD_WASM_MAX_WIRE_BYTES,
		.limit_exceeded = false,
	};

	mod_wasm_val_t* result = as_val_to_wasm(val, 0, &budget);

	if (out_limit_exceeded != NULL) {
		*out_limit_exceeded = budget.limit_exceeded;
	}

	return result;
}

static bool
wasm_list_to_as_cb(size_t idx, const mod_wasm_val_t* elem, void* udata)
{
	(void)idx;
	wasm_list_to_as_ctx* ctx = (wasm_list_to_as_ctx*)udata;
	as_val* asv = wasm_to_as_val(elem, ctx->depth + 1);

	if (asv == NULL) {
		ctx->ok = false;
		return false;
	}

	if (as_arraylist_append(ctx->list, asv) != AS_ARRAYLIST_OK) {
		as_val_destroy(asv);
		ctx->ok = false;
		return false;
	}

	return true;
}

static bool
wasm_map_to_as_cb(size_t idx, const mod_wasm_val_t* key,
	const mod_wasm_val_t* value, void* udata)
{
	(void)idx;
	wasm_map_to_as_ctx* ctx = (wasm_map_to_as_ctx*)udata;
	as_val* ask = wasm_to_as_val(key, ctx->depth + 1);

	if (ask == NULL) {
		ctx->ok = false;
		return false;
	}

	as_val* asv = wasm_to_as_val(value, ctx->depth + 1);

	if (asv == NULL) {
		as_val_destroy(ask);
		ctx->ok = false;
		return false;
	}

	if (as_orderedmap_set(ctx->map, ask, asv) != 0) {
		as_val_destroy(ask);
		as_val_destroy(asv);
		ctx->ok = false;
		return false;
	}

	return true;
}

static as_val*
wasm_to_as_val(const mod_wasm_val_t* val, uint32_t depth)
{
	if (val == NULL || depth > MOD_WASM_MAX_WIRE_DEPTH) {
		return NULL;
	}

	switch (mod_wasm_val_type(val)) {
	case MOD_WASM_VAL_NULL:
		return (as_val*)&as_nil;

	case MOD_WASM_VAL_BOOL: {
		bool flag = false;

		if (! mod_wasm_val_as_bool(val, &flag)) {
			return NULL;
		}

		return (as_val*)(flag ? &as_true : &as_false);
	}

	case MOD_WASM_VAL_INT64: {
		int64_t num = 0;

		if (! mod_wasm_val_as_int64(val, &num)) {
			return NULL;
		}

		return (as_val*)as_integer_new(num);
	}

	case MOD_WASM_VAL_FLOAT64: {
		double num = 0.0;

		if (! mod_wasm_val_as_float64(val, &num)) {
			return NULL;
		}

		return (as_val*)as_double_new(num);
	}

	case MOD_WASM_VAL_STRING: {
		const char* ptr = NULL;
		size_t len = 0;

		if (! mod_wasm_val_as_string(val, &ptr, &len)) {
			return NULL;
		}

		char* copy = cf_malloc(len + 1);

		if (copy == NULL) {
			return NULL;
		}

		if (len > 0) {
			memcpy(copy, ptr, len);
		}

		copy[len] = '\0';

		as_string* s = as_string_new_wlen(copy, len, true);

		if (s == NULL) {
			cf_free(copy);
			return NULL;
		}

		return (as_val*)s;
	}

	case MOD_WASM_VAL_GEOJSON: {
		const char* ptr = NULL;
		size_t len = 0;

		if (! mod_wasm_val_as_geojson(val, &ptr, &len) || len == 0 ||
			len > UINT32_MAX) {
			return NULL;
		}

		char* copy = cf_malloc(len + 1);

		if (copy == NULL) {
			return NULL;
		}

		memcpy(copy, ptr, len);
		copy[len] = '\0';

		as_geojson* g = as_geojson_new_wlen(copy, len, true);

		if (g == NULL) {
			cf_free(copy);
			return NULL;
		}

		return (as_val*)g;
	}

	case MOD_WASM_VAL_BLOB: {
		const void* ptr = NULL;
		size_t len = 0;

		if (! mod_wasm_val_as_blob(val, &ptr, &len) || len > UINT32_MAX) {
			return NULL;
		}

		uint8_t* copy = cf_malloc(len > 0 ? len : 1);

		if (copy == NULL) {
			return NULL;
		}

		if (len > 0) {
			memcpy(copy, ptr, len);
		}

		as_bytes* b = as_bytes_new_wrap(copy, (uint32_t)len, true);

		if (b == NULL) {
			cf_free(copy);
			return NULL;
		}

		b->type = AS_BYTES_BLOB;
		return (as_val*)b;
	}

	case MOD_WASM_VAL_TYPED_BLOB: {
		uint8_t subtype = 0;
		const void* ptr = NULL;
		size_t len = 0;

		if (! mod_wasm_val_as_typed_blob(val, &subtype, &ptr, &len) ||
			len > UINT32_MAX || ! is_supported_blob_subtype(subtype)) {
			return NULL;
		}

		uint8_t* copy = cf_malloc(len > 0 ? len : 1);

		if (copy == NULL) {
			return NULL;
		}

		if (len > 0) {
			memcpy(copy, ptr, len);
		}

		as_bytes* b = as_bytes_new_wrap(copy, (uint32_t)len, true);

		if (b == NULL) {
			cf_free(copy);
			return NULL;
		}

		b->type = (as_bytes_type)subtype;
		return (as_val*)b;
	}

	case MOD_WASM_VAL_LIST: {
		size_t sz = mod_wasm_val_list_size(val);

		if (sz > UINT32_MAX) {
			return NULL;
		}

		as_arraylist* list = as_arraylist_new((uint32_t)sz, 0);

		if (list == NULL) {
			return NULL;
		}

		wasm_list_to_as_ctx cb_ctx = {
			.list = list,
			.depth = depth,
			.ok = true,
		};

		if (! mod_wasm_val_list_foreach(val, wasm_list_to_as_cb, &cb_ctx) ||
			! cb_ctx.ok) {
			as_arraylist_destroy(list);
			return NULL;
		}

		return (as_val*)list;
	}

	case MOD_WASM_VAL_MAP: {
		size_t sz = mod_wasm_val_map_size(val);

		if (sz > UINT32_MAX) {
			return NULL;
		}

		as_orderedmap* map = as_orderedmap_new((uint32_t)sz);

		if (map == NULL) {
			return NULL;
		}

		wasm_map_to_as_ctx cb_ctx = {
			.map = map,
			.depth = depth,
			.ok = true,
		};

		if (! mod_wasm_val_map_foreach(val, wasm_map_to_as_cb, &cb_ctx) ||
			! cb_ctx.ok) {
			as_orderedmap_destroy(map);
			return NULL;
		}

		return (as_val*)map;
	}

	default:
		return NULL;
	}
}

//==========================================================
// Helpers - client stream host callbacks.
//

static int32_t
op_stream_read(void* ctx, int32_t* out_kind, mod_wasm_val_t** out_val)
{
	mod_wasm_client_call_ctx* c = (mod_wasm_client_call_ctx*)ctx;
	*out_val = NULL;

	if (c == NULL) {
		return MOD_WASM_HOST_ERR_INTERNAL;
	}

	if (c->ostream_aborted) {
		*out_kind = MOD_WASM_STREAM_ITEM_END;
		return MOD_WASM_HOST_OK;
	}

	if (ctx_is_timed_out(c)) {
		return MOD_WASM_HOST_ERR_TIMEOUT;
	}

	if (! as_stream_readable(c->istream)) {
		return MOD_WASM_HOST_ERR_UNSUPPORTED;
	}

	as_val* val = as_stream_read(c->istream);

	if (ctx_is_timed_out(c)) {
		if (val != AS_STREAM_END) {
			as_val_destroy(val);
		}
		return MOD_WASM_HOST_ERR_TIMEOUT;
	}

	if (val == AS_STREAM_END) {
		*out_kind = MOD_WASM_STREAM_ITEM_END;
		return MOD_WASM_HOST_OK;
	}

	bool limit_exceeded = false;
	mod_wasm_val_t* wv = as_val_to_wasm_root(val, &limit_exceeded);
	// Client aggregation input_stream transfers ownership of popped as_val* to the consumer.
	as_val_destroy(val);

	if (wv == NULL) {
		return limit_exceeded ? MOD_WASM_HOST_ERR_TOO_LARGE
							  : MOD_WASM_HOST_ERR_INTERNAL;
	}

	*out_kind = MOD_WASM_STREAM_ITEM_VALUE;
	*out_val = wv;
	return MOD_WASM_HOST_OK;
}

static int32_t
op_stream_write(void* ctx, const mod_wasm_val_t* val)
{
	mod_wasm_client_call_ctx* c = (mod_wasm_client_call_ctx*)ctx;

	if (c == NULL) {
		return MOD_WASM_HOST_ERR_INTERNAL;
	}

	if (ctx_is_timed_out(c)) {
		return MOD_WASM_HOST_ERR_TIMEOUT;
	}

	if (! as_stream_writable(c->ostream)) {
		return MOD_WASM_HOST_ERR_UNSUPPORTED;
	}

	if (c->ostream_aborted) {
		return MOD_WASM_HOST_OK;
	}

	as_val* asv = wasm_to_as_val(val, 0);

	if (asv == NULL) {
		return MOD_WASM_HOST_ERR_INVALID_ARGUMENT;
	}

	// Client output_stream write takes ownership of `asv` and destroys it.
	as_stream_status st = as_stream_write(c->ostream, asv);

	if (st != AS_STREAM_OK) {
		// User callback returned false to end iteration early (matching mod_lua).
		c->ostream_aborted = true;
		if (c->abort_flag != NULL) {
			as_store_uint32(c->abort_flag, 1);
		}
	}

	return MOD_WASM_HOST_OK;
}

static void
op_log(void* ctx, int32_t level, const char* msg, size_t msg_len)
{
	(void)ctx;

	if (msg == NULL) {
		return;
	}

	size_t clamped = msg_len < MOD_WASM_LOG_MSG_MAX ? msg_len : MOD_WASM_LOG_MSG_MAX;

	switch (level) {
	case 0: // LogLevel::kError
		as_log_error("[wasm] %.*s", (int)clamped, msg);
		break;
	case 1: // LogLevel::kWarn
		as_log_warn("[wasm] %.*s", (int)clamped, msg);
		break;
	case 2: // LogLevel::kInfo
		as_log_info("[wasm] %.*s", (int)clamped, msg);
		break;
	case 3: // LogLevel::kDebug
	default:
		as_log_debug("[wasm] %.*s", (int)clamped, msg);
		break;
	}
}

static int64_t
op_now_ms(void* ctx)
{
	mod_wasm_client_call_ctx* c = (mod_wasm_client_call_ctx*)ctx;

	if (c != NULL && c->udf_ctx != NULL && c->udf_ctx->as != NULL &&
		c->udf_ctx->as->hooks != NULL &&
		c->udf_ctx->as->hooks->get_current_time != NULL) {
		return (int64_t)as_aerospike_get_current_time(c->udf_ctx->as);
	}

	return (int64_t)cf_clock_getabsolute();
}

static bool
op_is_timed_out(void* ctx)
{
	return ctx_is_timed_out((const mod_wasm_client_call_ctx*)ctx);
}

static const mod_wasm_stream_ops_t g_client_stream_ops = {
	.stream_read = op_stream_read,
	.stream_write = op_stream_write,
	.log = op_log,
	.now_ms = op_now_ms,
	.is_timed_out = op_is_timed_out,
};

//==========================================================
// Helpers - lazy runtime management.
//

// Must be called with g_state_lock held.
static mod_wasm_rt_box*
ensure_runtime_locked(mod_wasm_client_state* state)
{
	pthread_once(&g_orderedmap_hooks_once, init_orderedmap_hooks);

	if (state->rt_box != NULL) {
		return state->rt_box;
	}

	mod_wasm_config_t rt_cfg;
	mod_wasm_config_default(&rt_cfg);

	if (state->cfg.max_module_bytes > 0) {
		rt_cfg.max_module_bytes = state->cfg.max_module_bytes;
	}

	if (state->cfg.slot_memory_limit > 0) {
		rt_cfg.slot_memory_limit_bytes = state->cfg.slot_memory_limit;
	}

	if (state->cfg.memory_budget > 0) {
		rt_cfg.memory_budget_bytes = state->cfg.memory_budget;
	}

	if (state->cfg.max_modules > 0) {
		rt_cfg.max_modules = state->cfg.max_modules;
	}

	if (state->cfg.tick_ms > 0) {
		rt_cfg.tick_ns = (uint64_t)state->cfg.tick_ms * 1000000ULL;
	}

	uint32_t call_timeout_ms = (state->cfg.call_timeout_ms > 0)
		? state->cfg.call_timeout_ms
		: MOD_WASM_CLIENT_DEFAULT_CALL_TIMEOUT_MS;
	rt_cfg.call_timeout_ns = (uint64_t)call_timeout_ms * 1000000ULL;

	state->init_error[0] = '\0';
	mod_wasm_runtime_t* created = mod_wasm_runtime_create(&rt_cfg,
		state->init_error, sizeof(state->init_error));

	if (created == NULL) {
		if (state->init_error[0] == '\0') {
			snprintf(state->init_error, sizeof(state->init_error), "unknown error");
		}
		return NULL;
	}

	mod_wasm_rt_box* box = cf_malloc(sizeof(mod_wasm_rt_box));

	if (box == NULL) {
		mod_wasm_runtime_destroy(created);
		snprintf(state->init_error, sizeof(state->init_error),
			"out of memory allocating mod_wasm runtime handle");
		return NULL;
	}

	box->runtime = created;
	box->refcount = 1U;
	state->rt_box = box;
	return box;
}

typedef struct stem_set_s {
	char** items;
	size_t count;
	size_t cap;
} stem_set;

static void
stem_set_destroy(stem_set* set)
{
	if (set == NULL) {
		return;
	}
	for (size_t i = 0; i < set->count; i++) {
		cf_free(set->items[i]);
	}
	cf_free(set->items);
	set->items = NULL;
	set->count = 0;
	set->cap = 0;
}

static bool
stem_set_contains(const stem_set* set, const char* stem)
{
	if (set == NULL || stem == NULL) {
		return false;
	}
	for (size_t i = 0; i < set->count; i++) {
		if (strcmp(set->items[i], stem) == 0) {
			return true;
		}
	}
	return false;
}

static bool
stem_set_add(stem_set* set, const char* stem)
{
	if (set == NULL || stem == NULL) {
		return false;
	}
	if (stem_set_contains(set, stem)) {
		return true;
	}
	if (set->count == set->cap) {
		size_t new_cap = (set->cap == 0) ? 16 : set->cap * 2;
		char** grown = cf_realloc(set->items, new_cap * sizeof(char*));
		if (grown == NULL) {
			return false;
		}
		set->items = grown;
		set->cap = new_cap;
	}
	char* dup = cf_strdup(stem);
	if (dup == NULL) {
		return false;
	}
	set->items[set->count++] = dup;
	return true;
}

// Scans `dir_path` outside g_state_lock, acquiring g_state_lock only per registration
// and verifying `state->config_gen == scan_gen` so concurrent reconfiguration never
// mixes modules from an older directory into a newly configured runtime.
static int
scan_dir_unlocked(mod_wasm_client_state* state, uint64_t scan_gen,
	const char* dir_path, const stem_set* skip_stems, stem_set* record_stems)
{
	if (dir_path == NULL || dir_path[0] == '\0') {
		return 0;
	}

	as_dir dir;

	if (! as_dir_open(&dir, dir_path)) {
		return 1;
	}

	const char* entry;

	while ((entry = as_dir_read(&dir)) != NULL) {
		char stem[MOD_WASM_STEM_MAX_SZ];

		if (! extract_wasm_stem(entry, stem, sizeof(stem))) {
			continue;
		}

		if (stem_set_contains(skip_stems, stem)) {
			continue;
		}

		char file_path[MOD_WASM_FILE_PATH_MAX_SZ];

		if (! build_wasm_path(dir_path, stem, file_path, sizeof(file_path)) ||
			! is_regular_file(file_path)) {
			continue;
		}

		if (record_stems != NULL && ! stem_set_add(record_stems, stem)) {
			as_dir_close(&dir);
			return 1;
		}

		char err_buf[MOD_WASM_ERR_BUF_SZ];
		err_buf[0] = '\0';
		bool stale_gen = false;
		bool init_failed = false;
		bool reg_failed = false;

		pthread_mutex_lock(&g_state_lock);

		if (state->config_gen != scan_gen) {
			stale_gen = true;
		}
		else {
			mod_wasm_rt_box* box = ensure_runtime_locked(state);

			if (box == NULL) {
				init_failed = true;
				as_strncpy(err_buf, state->init_error, sizeof(err_buf));
			}
			else if (mod_wasm_register_file(box->runtime, stem, file_path,
					err_buf, sizeof(err_buf)) != 0) {
				reg_failed = true;
			}
		}

		pthread_mutex_unlock(&g_state_lock);

		if (stale_gen) {
			as_dir_close(&dir);
			return 0;
		}

		if (init_failed) {
			as_log_error("failed to initialize client mod_wasm runtime: %s", err_buf);
			as_dir_close(&dir);
			return 1;
		}

		if (reg_failed) {
			as_log_warn("failed to load client wasm module '%s' from %s: %s",
				stem, file_path, err_buf);
		}
	}

	as_dir_close(&dir);
	return 0;
}

//==========================================================
// as_module hooks.
//

static int
hook_destroy(as_module* m)
{
	mod_wasm_client_state* state = (mod_wasm_client_state*)as_module_source(m);

	if (state == NULL) {
		return 0;
	}

	pthread_mutex_lock(&g_state_lock);
	mod_wasm_rt_box* old_box = state->rt_box;
	state->rt_box = NULL;
	state->config_gen++;
	pthread_mutex_unlock(&g_state_lock);

	rt_box_release(old_box);
	mod_wasm_thread_cleanup();
	return 0;
}

static int
hook_update(as_module* m, as_module_event* e)
{
	mod_wasm_client_state* state = (mod_wasm_client_state*)as_module_source(m);

	if (state == NULL || e == NULL) {
		return 1;
	}

	switch (e->type) {
	case AS_MODULE_EVENT_CONFIGURE: {
		const as_config_wasm* cfg = (const as_config_wasm*)e->data.config;

		pthread_mutex_lock(&g_state_lock);

		mod_wasm_rt_box* old_box = state->rt_box;
		state->rt_box = NULL;
		state->config_gen++;
		state->init_error[0] = '\0';

		if (cfg != NULL) {
			state->cfg = *cfg;
			state->cfg.user_path[sizeof(state->cfg.user_path) - 1] = '\0';
		}
		else {
			as_config_wasm_init(&state->cfg);
		}

		pthread_mutex_unlock(&g_state_lock);

		// Release outside g_state_lock so active queries keep old_box alive cleanly.
		rt_box_release(old_box);
		return 0;
	}

	case AS_MODULE_EVENT_FILE_SCAN: {
		char user_path[AS_CONFIG_PATH_MAX_SIZE];
		char lua_path[AS_CONFIG_PATH_MAX_SIZE];
		uint64_t scan_gen = 0;

		pthread_mutex_lock(&g_state_lock);
		scan_gen = state->config_gen;
		as_strncpy(user_path, state->cfg.user_path, sizeof(user_path));
		as_strncpy(lua_path, state->lua_fallback_path, sizeof(lua_path));
		pthread_mutex_unlock(&g_state_lock);

		int rc = 0;

		if (user_path[0] != '\0') {
			rc = scan_dir_unlocked(state, scan_gen, user_path, NULL, NULL);
		}
		else {
			bool scanned_any = false;
			stem_set primary_stems = { 0 };

			if (as_dir_exists(AS_CONFIG_WASM_USER_PATH)) {
				rc = scan_dir_unlocked(state, scan_gen, AS_CONFIG_WASM_USER_PATH,
					NULL, &primary_stems);
				scanned_any = true;
			}

			if (rc == 0 && lua_path[0] != '\0' &&
				strcmp(lua_path, AS_CONFIG_WASM_USER_PATH) != 0 &&
				as_dir_exists(lua_path)) {
				rc = scan_dir_unlocked(state, scan_gen, lua_path, &primary_stems, NULL);
				scanned_any = true;
			}

			stem_set_destroy(&primary_stems);

			if (! scanned_any) {
				rc = 1;
			}
		}

		return rc;
	}

	case AS_MODULE_EVENT_FILE_ADD: {
		char stem[MOD_WASM_STEM_MAX_SZ];

		if (! extract_wasm_stem(e->data.filename, stem, sizeof(stem))) {
			return 1;
		}

		char err_buf[MOD_WASM_ERR_BUF_SZ];
		err_buf[0] = '\0';
		bool init_failed = false;
		int rc = 1;

		pthread_mutex_lock(&g_state_lock);

		char file_path[MOD_WASM_FILE_PATH_MAX_SZ];

		if (find_wasm_file_locked(state, stem, file_path, sizeof(file_path))) {
			mod_wasm_rt_box* box = ensure_runtime_locked(state);

			if (box == NULL) {
				init_failed = true;
				as_strncpy(err_buf, state->init_error, sizeof(err_buf));
			}
			else {
				rc = (mod_wasm_register_file(box->runtime, stem, file_path,
					err_buf, sizeof(err_buf)) == 0) ? 0 : 1;
			}
		}

		pthread_mutex_unlock(&g_state_lock);

		if (init_failed) {
			as_log_error("failed to initialize client mod_wasm runtime: %s", err_buf);
		}
		else if (rc != 0 && err_buf[0] != '\0') {
			as_log_warn("failed to register client wasm module '%s': %s",
				stem, err_buf);
		}

		return rc;
	}

	case AS_MODULE_EVENT_FILE_REMOVE: {
		char stem[MOD_WASM_STEM_MAX_SZ];

		if (! extract_wasm_stem(e->data.filename, stem, sizeof(stem))) {
			return 0;
		}

		pthread_mutex_lock(&g_state_lock);

		if (state->rt_box != NULL) {
			mod_wasm_unpublish(state->rt_box->runtime, stem);
		}

		pthread_mutex_unlock(&g_state_lock);
		return 0;
	}

	case AS_MODULE_EVENT_CLEAR_CACHE: {
		pthread_mutex_lock(&g_state_lock);

		if (state->rt_box != NULL) {
			mod_wasm_clear_cache(state->rt_box->runtime);
		}

		pthread_mutex_unlock(&g_state_lock);
		return 0;
	}

	default:
		return 1;
	}
}

static int
hook_validate(as_module* m, as_aerospike* as, const char* filename,
	const char* content, uint32_t size, as_module_error* err)
{
	(void)as;

	if (err != NULL) {
		memset(err, 0, sizeof(*err));
		if (filename != NULL) {
			snprintf(err->file, sizeof(err->file), "%s", filename);
		}
	}

	mod_wasm_client_state* state = (mod_wasm_client_state*)as_module_source(m);

	if (state == NULL) {
		if (err != NULL) {
			err->code = 1;
			snprintf(err->message, sizeof(err->message),
				"mod_wasm state unavailable");
		}
		return 1;
	}

	pthread_mutex_lock(&g_state_lock);
	mod_wasm_rt_box* box = rt_box_retain(ensure_runtime_locked(state));

	if (box == NULL) {
		if (err != NULL) {
			err->code = 1;
			snprintf(err->message, sizeof(err->message), "%s",
				state->init_error[0] != '\0'
					? state->init_error
					: "mod_wasm runtime not initialized");
		}
		pthread_mutex_unlock(&g_state_lock);
		return 1;
	}

	pthread_mutex_unlock(&g_state_lock);

	char err_buf[MOD_WASM_ERR_BUF_SZ];
	int rc = (mod_wasm_validate_bytes(box->runtime, (const uint8_t*)content,
		(size_t)size, err_buf, sizeof(err_buf)) == 0) ? 0 : 1;

	if (rc != 0 && err != NULL) {
		err->code = 1;
		snprintf(err->message, sizeof(err->message), "%s",
			err_buf[0] != '\0' ? err_buf : "wasm validation failed");
	}

	rt_box_release(box);
	return rc;
}

static int
hook_apply_stream(as_module* m, as_udf_context* ctx, const char* filename,
	const char* function, as_stream* istream, as_list* args, as_stream* ostream,
	as_result* res)
{
	(void)m;

	mod_wasm_client_call_t* call = NULL;

	if (! mod_wasm_client_prepare_stream(filename, args, &call)) {
		set_wasm_failure(res, "WASM module not found");
		return 1;
	}

	as_status status = mod_wasm_client_execute_stream(call, ctx, filename,
		function, istream, ostream, 0, NULL, res);
	mod_wasm_client_call_destroy(call);
	return (status == AEROSPIKE_OK) ? 0 : 1;
}

//==========================================================
// Internal client API.
//

void
mod_wasm_client_set_lua_fallback_path(const char* lua_user_path)
{
	const char* next = (lua_user_path != NULL) ? lua_user_path : "";
	mod_wasm_rt_box* old_box = NULL;

	pthread_mutex_lock(&g_state_lock);

	if (strcmp(g_wasm_state.lua_fallback_path, next) != 0) {
		as_strncpy(g_wasm_state.lua_fallback_path, next,
			sizeof(g_wasm_state.lua_fallback_path));

		if (g_wasm_state.cfg.user_path[0] == '\0') {
			old_box = g_wasm_state.rt_box;
			g_wasm_state.rt_box = NULL;
			g_wasm_state.config_gen++;
		}
	}

	pthread_mutex_unlock(&g_state_lock);
	rt_box_release(old_box);
}

bool
mod_wasm_client_prepare_stream(const char* module_name, as_list* args,
	mod_wasm_client_call_t** out_call)
{
	if (out_call != NULL) {
		*out_call = NULL;
	}

	if (! is_valid_stem(module_name)) {
		return false;
	}

	mod_wasm_rt_box* pinned_box = NULL;
	as_status prep_status = AEROSPIKE_OK;
	char prep_error[MOD_WASM_ERR_BUF_SZ];
	char log_file_path[MOD_WASM_FILE_PATH_MAX_SZ];
	bool log_init_error = false;
	bool log_compile_error = false;
	uint32_t call_timeout_ms = MOD_WASM_CLIENT_DEFAULT_CALL_TIMEOUT_MS;
	prep_error[0] = '\0';
	log_file_path[0] = '\0';

	pthread_mutex_lock(&g_state_lock);

	if (g_wasm_state.cfg.call_timeout_ms > 0) {
		call_timeout_ms = g_wasm_state.cfg.call_timeout_ms;
	}

	bool handled_from_cache = false;

	if (g_wasm_state.cfg.cache_enabled && g_wasm_state.rt_box != NULL) {
		int32_t st = mod_wasm_get_module_status(g_wasm_state.rt_box->runtime,
			module_name, prep_error, sizeof(prep_error));

		if (st == MOD_WASM_MODULE_OK) {
			handled_from_cache = true;
			pinned_box = rt_box_retain(g_wasm_state.rt_box);
		}
		else if (st == MOD_WASM_MODULE_FAILED || st == MOD_WASM_MODULE_LOOKUP_ERROR) {
			// Fail closed and fail fast for cached broken modules or lookup errors.
			handled_from_cache = true;
			prep_status = AEROSPIKE_ERR_UDF;
			if (prep_error[0] == '\0') {
				snprintf(prep_error, sizeof(prep_error),
					st == MOD_WASM_MODULE_FAILED
						? "cached client wasm module failed to compile"
						: "internal error looking up client wasm module");
			}
		}
	}

	if (handled_from_cache) {
		pthread_mutex_unlock(&g_state_lock);
	}
	else {
		char file_path[MOD_WASM_FILE_PATH_MAX_SZ];

		if (! find_wasm_file_locked(&g_wasm_state, module_name, file_path,
				sizeof(file_path))) {
			if (! g_wasm_state.cfg.cache_enabled && g_wasm_state.rt_box != NULL) {
				mod_wasm_unpublish(g_wasm_state.rt_box->runtime, module_name);
			}
			pthread_mutex_unlock(&g_state_lock);
			return false;
		}

		mod_wasm_rt_box* box = ensure_runtime_locked(&g_wasm_state);

		if (box == NULL) {
			// Fail closed: .wasm exists on disk; never fall through to Lua.
			prep_status = AEROSPIKE_ERR_UDF;
			snprintf(prep_error, sizeof(prep_error), "%s",
				g_wasm_state.init_error[0] != '\0'
					? g_wasm_state.init_error
					: "mod_wasm runtime initialization failed");
			log_init_error = true;
			pthread_mutex_unlock(&g_state_lock);
		}
		else {
			if (mod_wasm_register_file(box->runtime, module_name, file_path,
					prep_error, sizeof(prep_error)) != 0) {
				// Fail closed and propagate registration failure explicitly so
				// replacing a valid module with a broken one never runs the old artifact.
				prep_status = AEROSPIKE_ERR_UDF;
				if (prep_error[0] == '\0') {
					snprintf(prep_error, sizeof(prep_error),
						"failed to compile client wasm module '%s'", module_name);
				}
				as_strncpy(log_file_path, file_path, sizeof(log_file_path));
				log_compile_error = true;
			}
			else {
				pinned_box = rt_box_retain(box);
			}
			pthread_mutex_unlock(&g_state_lock);
		}
	}

	if (log_init_error) {
		as_log_error("failed to initialize client mod_wasm runtime: %s", prep_error);
	}
	else if (log_compile_error) {
		as_log_warn("failed to compile client wasm module '%s' (%s): %s",
			module_name, log_file_path, prep_error);
	}

	mod_wasm_val_t* wargs = NULL;

	if (prep_status == AEROSPIKE_OK && args != NULL) {
		pthread_once(&g_orderedmap_hooks_once, init_orderedmap_hooks);
		wargs = as_val_to_wasm_root((const as_val*)args, NULL);

		if (wargs == NULL) {
			prep_status = AEROSPIKE_ERR_UDF;
			snprintf(prep_error, sizeof(prep_error),
				"failed to convert stream UDF argument list for WASM");
			rt_box_release(pinned_box);
			pinned_box = NULL;
		}
	}

	mod_wasm_client_call_t* call = cf_malloc(sizeof(mod_wasm_client_call_t));

	if (call == NULL) {
		mod_wasm_val_destroy(wargs);
		rt_box_release(pinned_box);
		return true;
	}

	call->rt_box = pinned_box;
	call->args = wargs;
	call->call_timeout_ms = call_timeout_ms;
	call->prep_status = prep_status;
	as_strncpy(call->prep_error, prep_error, sizeof(call->prep_error));

	if (out_call != NULL) {
		*out_call = call;
	}
	else {
		mod_wasm_client_call_destroy(call);
	}

	return true;
}

as_status
mod_wasm_client_call_prep_status(const mod_wasm_client_call_t* call)
{
	if (call == NULL) {
		return AEROSPIKE_ERR_CLIENT;
	}
	return call->prep_status;
}

const char*
mod_wasm_client_call_prep_error(const mod_wasm_client_call_t* call)
{
	if (call == NULL) {
		return "out of memory preparing WASM stream call";
	}
	return call->prep_error[0] != '\0' ? call->prep_error : "WASM stream preparation failed";
}

uint64_t
mod_wasm_client_call_deadline_ns(const mod_wasm_client_call_t* call,
	uint64_t start_ns, uint32_t total_timeout_ms)
{
	uint64_t ms = (total_timeout_ms > 0)
		? (uint64_t)total_timeout_ms
		: (uint64_t)((call != NULL && call->call_timeout_ms > 0)
			? call->call_timeout_ms
			: MOD_WASM_CLIENT_DEFAULT_CALL_TIMEOUT_MS);

	uint64_t delta_ns = (ms > (UINT64_MAX - start_ns) / 1000000ULL)
		? (UINT64_MAX - start_ns)
		: (ms * 1000000ULL);
	return start_ns + delta_ns;
}

as_status
mod_wasm_client_execute_stream(mod_wasm_client_call_t* call,
	as_udf_context* ctx, const char* filename, const char* function,
	as_stream* istream, as_stream* ostream, uint64_t deadline_ns,
	uint32_t* abort_flag, as_result* res)
{
	if (call == NULL || call->prep_status != AEROSPIKE_OK ||
		call->rt_box == NULL || call->rt_box->runtime == NULL) {
		set_wasm_failure(res, mod_wasm_client_call_prep_error(call));
		as_status st = mod_wasm_client_call_prep_status(call);
		return (st != AEROSPIKE_OK) ? st : AEROSPIKE_ERR_UDF;
	}

	mod_wasm_client_call_ctx call_ctx = {
		.udf_ctx = ctx,
		.istream = istream,
		.ostream = ostream,
		.deadline_ns = deadline_ns,
		.abort_flag = abort_flag,
		.ostream_aborted = false,
	};

	int64_t timeout_ns = compute_timeout_ns(ctx, deadline_ns);
	char err_buf[MOD_WASM_ERR_BUF_SZ];

	int32_t rc = mod_wasm_apply_stream(call->rt_box->runtime, filename, function,
		call->args, MOD_WASM_STREAM_SCOPE_CLIENT, &g_client_stream_ops, NULL,
		&call_ctx, timeout_ns, err_buf, sizeof(err_buf));

	if (rc == MOD_WASM_CALL_OK && ctx_is_timed_out(&call_ctx)) {
		rc = MOD_WASM_CALL_TIMEOUT;
		snprintf(err_buf, sizeof(err_buf), "WASM client aggregation timed out");
	}

	if (rc != MOD_WASM_CALL_OK) {
		// Caller (as_query_aggregate) publishes abort_flag only AFTER claiming error_mutex
		// so producers cannot steal error_mutex with AEROSPIKE_ERR_CLIENT_ABORT.
		set_wasm_failure(res, err_buf);
		return (rc == MOD_WASM_CALL_TIMEOUT)
			? AEROSPIKE_ERR_TIMEOUT
			: AEROSPIKE_ERR_UDF;
	}

	if (as_stream_writable(ostream)) {
		as_stream_write(ostream, AS_STREAM_END);
	}

	return AEROSPIKE_OK;
}

void
mod_wasm_client_call_destroy(mod_wasm_client_call_t* call)
{
	if (call == NULL) {
		return;
	}

	mod_wasm_val_destroy(call->args);
	rt_box_release(call->rt_box);
	cf_free(call);
}

#if defined(__GNUC__) || defined(__clang__)
__attribute__((destructor))
static void
mod_wasm_client_atexit_cleanup(void)
{
	hook_destroy(&mod_wasm);
}
#endif

#else // !AS_USE_WASM

static int
stub_destroy(as_module* m)
{
	(void)m;
	return 0;
}

static int
stub_update(as_module* m, as_module_event* e)
{
	(void)m;
	(void)e;
	return 0;
}

static int
stub_validate(as_module* m, as_aerospike* as, const char* filename,
	const char* content, uint32_t size, as_module_error* err)
{
	(void)m;
	(void)as;
	(void)content;
	(void)size;

	if (err != NULL) {
		memset(err, 0, sizeof(*err));
		if (filename != NULL) {
			snprintf(err->file, sizeof(err->file), "%s", filename);
		}
		err->code = 1;
		snprintf(err->message, sizeof(err->message),
			"WASM support not enabled in this build");
	}
	return 1;
}

static int
stub_apply_stream(as_module* m, as_udf_context* ctx, const char* filename,
	const char* function, as_stream* istream, as_list* args, as_stream* ostream,
	as_result* res)
{
	(void)m;
	(void)ctx;
	(void)filename;
	(void)function;
	(void)istream;
	(void)args;
	(void)ostream;

	if (res != NULL) {
		as_string* s = as_string_new_strdup("WASM support not enabled in this build");
		as_result_setfailure(res, (as_val*)s);
	}
	return 1;
}

static const as_module_hooks g_mod_wasm_stub_hooks = {
	.destroy = stub_destroy,
	.update = stub_update,
	.validate = stub_validate,
	.apply_record = NULL,
	.apply_stream = stub_apply_stream,
};

as_module mod_wasm = {
	.source = NULL,
	.hooks = &g_mod_wasm_stub_hooks,
};

void
mod_wasm_client_set_lua_fallback_path(const char* lua_user_path)
{
	(void)lua_user_path;
}

bool
mod_wasm_client_prepare_stream(const char* module_name, as_list* args,
	mod_wasm_client_call_t** out_call)
{
	(void)module_name;
	(void)args;

	if (out_call != NULL) {
		*out_call = NULL;
	}
	return false;
}

as_status
mod_wasm_client_call_prep_status(const mod_wasm_client_call_t* call)
{
	(void)call;
	return AEROSPIKE_ERR_UNSUPPORTED_FEATURE;
}

const char*
mod_wasm_client_call_prep_error(const mod_wasm_client_call_t* call)
{
	(void)call;
	return "WASM support not enabled in this build";
}

uint64_t
mod_wasm_client_call_deadline_ns(const mod_wasm_client_call_t* call,
	uint64_t start_ns, uint32_t total_timeout_ms)
{
	(void)call;
	return (total_timeout_ms > 0)
		? (start_ns + ((uint64_t)total_timeout_ms * 1000000ULL))
		: 0;
}

as_status
mod_wasm_client_execute_stream(mod_wasm_client_call_t* call,
	as_udf_context* ctx, const char* filename, const char* function,
	as_stream* istream, as_stream* ostream, uint64_t deadline_ns,
	uint32_t* abort_flag, as_result* res)
{
	(void)call;
	(void)ctx;
	(void)filename;
	(void)function;
	(void)istream;
	(void)ostream;
	(void)deadline_ns;
	(void)abort_flag;

	if (res != NULL) {
		as_string* s = as_string_new_strdup("WASM support not enabled in this build");
		as_result_setfailure(res, (as_val*)s);
	}
	return AEROSPIKE_ERR_UNSUPPORTED_FEATURE;
}

void
mod_wasm_client_call_destroy(mod_wasm_client_call_t* call)
{
	(void)call;
}

#endif // AS_USE_WASM
