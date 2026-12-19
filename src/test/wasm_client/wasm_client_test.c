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

/*
 * Offline unit tests for client-side mod_wasm adapter (needs no live server).
 * Covers: validation, all as_val<->WASM types, popped input_stream as_val destruction,
 * AS_STREAM_END emission, early-stop abort propagation, reentrant aerospike_init_wasm
 * inside a callback (deadlock-free), cache_enabled=false fail-closed reload, explicit
 * cwd isolation, FILE_SCAN/FILE_ADD/FILE_REMOVE/CLEAR_CACHE, domain errors, traps,
 * timer timeouts, and USE_WASM=0 disabled stub behavior.
 */

#include <aerospike/aerospike.h>
#include <aerospike/as_arraylist.h>
#include <aerospike/as_boolean.h>
#include <aerospike/as_bytes.h>
#include <aerospike/as_config.h>
#include <aerospike/as_double.h>
#include <aerospike/as_geojson.h>
#include <aerospike/as_hashmap.h>
#include <aerospike/as_integer.h>
#include <aerospike/as_list.h>
#include <aerospike/as_log.h>
#include <aerospike/as_map.h>
#include <aerospike/as_module.h>
#include <aerospike/as_nil.h>
#include <aerospike/as_orderedmap.h>
#include <aerospike/as_result.h>
#include <aerospike/as_stream.h>
#include <aerospike/as_string.h>
#include <aerospike/as_timer.h>
#include <aerospike/as_udf.h>
#include <aerospike/as_udf_context.h>
#include <aerospike/mod_wasm.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "test.h"

int g_argc = 0;
char** g_argv = NULL;

#if defined(AS_USE_WASM)

#ifndef STREAM_UDF_GUEST_WASM_PATH
#error "STREAM_UDF_GUEST_WASM_PATH must be defined when AS_USE_WASM is set"
#endif

static uint8_t*
read_file_bytes(const char* path, uint32_t* out_size)
{
	FILE* fp = fopen(path, "rb");
	if (! fp) {
		return NULL;
	}
	if (fseek(fp, 0, SEEK_END) != 0) {
		fclose(fp);
		return NULL;
	}
	long sz = ftell(fp);
	if (sz < 0) {
		fclose(fp);
		return NULL;
	}
	if (fseek(fp, 0, SEEK_SET) != 0) {
		fclose(fp);
		return NULL;
	}
	uint8_t* buf = cf_malloc((size_t)sz > 0 ? (size_t)sz : 1);
	if (! buf) {
		fclose(fp);
		return NULL;
	}
	if (sz > 0 && fread(buf, 1, (size_t)sz, fp) != (size_t)sz) {
		cf_free(buf);
		fclose(fp);
		return NULL;
	}
	fclose(fp);
	*out_size = (uint32_t)sz;
	return buf;
}

static bool
write_file_bytes(const char* path, const uint8_t* data, size_t size)
{
	FILE* fp = fopen(path, "wb");
	if (! fp) {
		return false;
	}
	bool ok = (size == 0 || fwrite(data, 1, size, fp) == size);
	if (fclose(fp) != 0) {
		ok = false;
	}
	return ok;
}

static bool
copy_file_to(const char* src, const char* dst)
{
	uint32_t sz = 0;
	uint8_t* bytes = read_file_bytes(src, &sz);
	if (! bytes) {
		return false;
	}
	bool ok = write_file_bytes(dst, bytes, sz);
	cf_free(bytes);
	return ok;
}

typedef struct vec_istream_s {
	as_val** items;
	size_t count;
	size_t idx;
} vec_istream;

static int
vec_istream_destroy(as_stream* s)
{
	(void)s;
	return 0;
}

static as_val*
vec_istream_read(const as_stream* s)
{
	vec_istream* v = (vec_istream*)as_stream_source(s);
	if (v->idx >= v->count) {
		return AS_STREAM_END;
	}
	return v->items[v->idx++];
}

static const as_stream_hooks g_vec_istream_hooks = {
	.destroy = vec_istream_destroy,
	.read = vec_istream_read,
	.write = NULL,
};

typedef struct cap_ostream_s {
	as_val* items[64];
	size_t count;
	uint32_t end_markers;
	size_t abort_after; // 0 = never abort
	bool reinit_on_first;
	const char* reinit_dir;
} cap_ostream;

static int
cap_ostream_destroy(as_stream* s)
{
	(void)s;
	return 0;
}

static as_stream_status
cap_ostream_write(const as_stream* s, as_val* val)
{
	cap_ostream* c = (cap_ostream*)as_stream_source(s);
	if (val == AS_STREAM_END) {
		c->end_markers++;
		return AS_STREAM_OK;
	}
	if (c->reinit_on_first && c->count == 0) {
		as_config_wasm wcfg;
		as_config_wasm_init(&wcfg);
		if (c->reinit_dir != NULL) {
			as_strncpy(wcfg.user_path, c->reinit_dir, sizeof(wcfg.user_path));
		}
		aerospike_init_wasm(&wcfg);
	}
	if (c->count < 64) {
		c->items[c->count++] = val;
	}
	else {
		as_val_destroy(val);
	}
	if (c->abort_after > 0 && c->count >= c->abort_after) {
		return AS_STREAM_ERR;
	}
	return AS_STREAM_OK;
}

static void
cap_ostream_clear(cap_ostream* c)
{
	for (size_t i = 0; i < c->count; i++) {
		as_val_destroy(c->items[i]);
		c->items[i] = NULL;
	}
	c->count = 0;
	c->end_markers = 0;
}

static const as_stream_hooks g_cap_ostream_hooks = {
	.destroy = cap_ostream_destroy,
	.read = NULL,
	.write = cap_ostream_write,
};

typedef struct deadline_timer_s {
	uint64_t end_ns;
} deadline_timer;

static bool
deadline_timer_timedout(const as_timer* t)
{
	const deadline_timer* dt = (const deadline_timer*)t->source;
	return cf_getns() >= dt->end_ns;
}

static uint64_t
deadline_timer_timeslice(const as_timer* t)
{
	const deadline_timer* dt = (const deadline_timer*)t->source;
	uint64_t now = cf_getns();
	if (now >= dt->end_ns) {
		return 0;
	}
	return ((dt->end_ns - now) + 999999ULL) / 1000000ULL;
}

static const as_timer_hooks g_deadline_timer_hooks = {
	.timedout = deadline_timer_timedout,
	.timeslice = deadline_timer_timeslice,
};

static char g_tmp_dir[256] = { 0 };
static char g_alt_dir[256] = { 0 };

static bool
setup_temp_dirs(void)
{
	strcpy(g_tmp_dir, "/tmp/as_wasm_client_test_XXXXXX");
	if (mkdtemp(g_tmp_dir) == NULL) {
		return false;
	}
	strcpy(g_alt_dir, "/tmp/as_wasm_client_alt_XXXXXX");
	if (mkdtemp(g_alt_dir) == NULL) {
		rmdir(g_tmp_dir);
		return false;
	}
	char dst[512];
	snprintf(dst, sizeof(dst), "%s/stream_mod.wasm", g_tmp_dir);
	return copy_file_to(STREAM_UDF_GUEST_WASM_PATH, dst);
}

static void
cleanup_temp_dirs(void)
{
	if (g_tmp_dir[0] != '\0') {
		char path[512];
		snprintf(path, sizeof(path), "%s/stream_mod.wasm", g_tmp_dir);
		unlink(path);
		snprintf(path, sizeof(path), "%s/reload_mod.wasm", g_tmp_dir);
		unlink(path);
		snprintf(path, sizeof(path), "%s/scan_mod.wasm", g_tmp_dir);
		unlink(path);
		rmdir(g_tmp_dir);
	}
	if (g_alt_dir[0] != '\0') {
		char path[512];
		snprintf(path, sizeof(path), "%s/cwd_only.wasm", g_alt_dir);
		unlink(path);
		rmdir(g_alt_dir);
	}
}

TEST(wasm_validate_valid_and_invalid, "as_module_validate accepts valid .wasm and rejects corrupt bytes")
{
	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	as_strncpy(cfg.user_path, g_tmp_dir, sizeof(cfg.user_path));
	aerospike_init_wasm(&cfg);

	uint32_t sz = 0;
	uint8_t* bytes = read_file_bytes(STREAM_UDF_GUEST_WASM_PATH, &sz);
	assert_not_null(bytes);

	as_module_error merr;
	int rc = as_module_validate(&mod_wasm, NULL, "stream_mod.wasm",
		(const char*)bytes, sz, &merr);
	assert_int_eq(rc, 0);
	cf_free(bytes);

	const char bad[] = "not-a-wasm-binary";
	rc = as_module_validate(&mod_wasm, NULL, "bad.wasm", bad, sizeof(bad), &merr);
	assert_int_ne(rc, 0);
	assert_true(merr.message[0] != '\0');
}

TEST(wasm_value_bridge_and_ownership, "echo_values round-trips all as_val types and destroys popped input items")
{
	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	as_strncpy(cfg.user_path, g_tmp_dir, sizeof(cfg.user_path));
	aerospike_init_wasm(&cfg);

	// Track popped destruction by giving an extra reserve to a sentinel integer:
	// before apply_stream count==2; after apply_stream pops & destroys once, count==1.
	as_integer* tracked = as_integer_new(42);
	as_val_reserve(tracked);
	assert_int_eq(tracked->_.count, 2);

	uint8_t blob_raw[] = { 0xDE, 0xAD, 0xBE, 0xEF };
	uint8_t* blob_copy = cf_malloc(sizeof(blob_raw));
	memcpy(blob_copy, blob_raw, sizeof(blob_raw));
	as_bytes* blob = as_bytes_new_wrap(blob_copy, sizeof(blob_raw), true);
	blob->type = AS_BYTES_BLOB;

	uint8_t hll_raw[] = { 0x00, 0x04, 0x00, 0x01, 0x02 };
	uint8_t* hll_copy = cf_malloc(sizeof(hll_raw));
	memcpy(hll_copy, hll_raw, sizeof(hll_raw));
	as_bytes* hll = as_bytes_new_wrap(hll_copy, sizeof(hll_raw), true);
	hll->type = AS_BYTES_HLL;

	as_arraylist* list = as_arraylist_new(2, 0);
	as_arraylist_append_int64(list, 7);
	as_arraylist_append_str(list, "inner");

	as_orderedmap* omap = as_orderedmap_new(2);
	as_orderedmap_set(omap, (as_val*)as_string_new_strdup("k1"), (as_val*)as_integer_new(10));
	as_orderedmap_set(omap, (as_val*)as_string_new_strdup("k2"), (as_val*)as_integer_new(20));

	as_hashmap* hmap = as_hashmap_new(2);
	as_hashmap_set(hmap, (as_val*)as_string_new_strdup("hk"), (as_val*)as_integer_new(99));

	char* geo_str = cf_strdup("{\"type\":\"Point\",\"coordinates\":[1.0,2.0]}");
	as_geojson* geo = as_geojson_new(geo_str, true);

	as_val* inputs[] = {
		(as_val*)&as_nil,
		(as_val*)&as_true,
		(as_val*)&as_false,
		(as_val*)tracked,
		(as_val*)as_double_new(3.25),
		(as_val*)as_string_new_strdup("hello-wasm"),
		(as_val*)blob,
		(as_val*)hll,
		(as_val*)geo,
		(as_val*)list,
		(as_val*)omap,
		(as_val*)hmap,
	};

	vec_istream isrc = { .items = inputs, .count = sizeof(inputs) / sizeof(inputs[0]), .idx = 0 };
	as_stream istream;
	as_stream_init(&istream, &isrc, &g_vec_istream_hooks);

	cap_ostream osrc;
	memset(&osrc, 0, sizeof(osrc));
	as_stream ostream;
	as_stream_init(&ostream, &osrc, &g_cap_ostream_hooks);

	as_udf_context ctx = { .as = NULL, .timer = NULL };
	as_result res;
	as_result_init(&res);

	int rc = as_module_apply_stream(&mod_wasm, &ctx, "stream_mod", "echo_values",
		&istream, NULL, &ostream, &res);
	assert_int_eq(rc, 0);
	assert_int_eq(osrc.end_markers, 1);
	assert_int_eq(osrc.count, sizeof(inputs) / sizeof(inputs[0]));

	// Verify popped ownership transfer destroyed tracked once (count dropped 2 -> 1).
	assert_int_eq(tracked->_.count, 1);
	as_integer_destroy(tracked);

	assert_int_eq(as_val_type(osrc.items[0]), AS_NIL);
	assert_int_eq(as_val_type(osrc.items[1]), AS_BOOLEAN);
	assert_true(as_boolean_get(as_boolean_fromval(osrc.items[1])));
	assert_int_eq(as_val_type(osrc.items[2]), AS_BOOLEAN);
	assert_false(as_boolean_get(as_boolean_fromval(osrc.items[2])));
	assert_int_eq(as_integer_get(as_integer_fromval(osrc.items[3])), 42);
	assert_double_eq(as_double_get(as_double_fromval(osrc.items[4])), 3.25);
	assert_string_eq(as_string_get(as_string_fromval(osrc.items[5])), "hello-wasm");

	as_bytes* out_blob = as_bytes_fromval(osrc.items[6]);
	assert_not_null(out_blob);
	assert_int_eq(out_blob->type, AS_BYTES_BLOB);
	assert_int_eq(as_bytes_size(out_blob), 4);
	assert_int_eq(memcmp(as_bytes_get(out_blob), blob_raw, 4), 0);

	as_bytes* out_hll = as_bytes_fromval(osrc.items[7]);
	assert_not_null(out_hll);
	assert_int_eq(out_hll->type, AS_BYTES_HLL);
	assert_int_eq(as_bytes_size(out_hll), 5);
	assert_int_eq(memcmp(as_bytes_get(out_hll), hll_raw, 5), 0);

	as_geojson* out_geo = as_geojson_fromval(osrc.items[8]);
	assert_not_null(out_geo);
	assert_string_eq(as_geojson_get(out_geo), "{\"type\":\"Point\",\"coordinates\":[1.0,2.0]}");

	as_list* out_list = as_list_fromval(osrc.items[9]);
	assert_not_null(out_list);
	assert_int_eq(as_list_size(out_list), 2);
	assert_int_eq(as_integer_get(as_integer_fromval(as_list_get(out_list, 0))), 7);
	assert_string_eq(as_string_get(as_string_fromval(as_list_get(out_list, 1))), "inner");

	as_map* out_omap = as_map_fromval(osrc.items[10]);
	assert_not_null(out_omap);
	assert_int_eq(as_map_size(out_omap), 2);
	as_string k1;
	as_string_init(&k1, "k1", false);
	assert_int_eq(as_integer_get(as_integer_fromval(as_map_get(out_omap, (as_val*)&k1))), 10);

	as_map* out_hmap = as_map_fromval(osrc.items[11]);
	assert_not_null(out_hmap);
	assert_int_eq(as_map_size(out_hmap), 1);
	as_string hk;
	as_string_init(&hk, "hk", false);
	assert_int_eq(as_integer_get(as_integer_fromval(as_map_get(out_hmap, (as_val*)&hk))), 99);

	cap_ostream_clear(&osrc);
	as_result_destroy(&res);
}

TEST(wasm_early_stop_and_reentrant_init, "early-stop ends cleanly with AS_STREAM_END and reentrant init does not deadlock")
{
	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	as_strncpy(cfg.user_path, g_tmp_dir, sizeof(cfg.user_path));
	aerospike_init_wasm(&cfg);

	as_val* inputs[] = {
		(as_val*)as_integer_new(10),
		(as_val*)as_integer_new(20),
		(as_val*)as_integer_new(30),
	};

	vec_istream isrc = { .items = inputs, .count = 3, .idx = 0 };
	as_stream istream;
	as_stream_init(&istream, &isrc, &g_vec_istream_hooks);

	cap_ostream osrc;
	memset(&osrc, 0, sizeof(osrc));
	osrc.abort_after = 1;
	osrc.reinit_on_first = true;
	osrc.reinit_dir = g_tmp_dir;
	as_stream ostream;
	as_stream_init(&ostream, &osrc, &g_cap_ostream_hooks);

	as_udf_context ctx = { .as = NULL, .timer = NULL };
	as_result res;
	as_result_init(&res);

	int rc = as_module_apply_stream(&mod_wasm, &ctx, "stream_mod", "echo_values",
		&istream, NULL, &ostream, &res);
	assert_int_eq(rc, 0);
	assert_int_eq(osrc.count, 1);
	assert_int_eq(osrc.end_markers, 1);
	assert_int_eq(as_integer_get(as_integer_fromval(osrc.items[0])), 10);

	// Destroy remaining unread inputs not popped due to early stop.
	for (size_t i = isrc.idx; i < isrc.count; i++) {
		as_val_destroy(isrc.items[i]);
	}

	cap_ostream_clear(&osrc);
	as_result_destroy(&res);
}

TEST(wasm_cache_disabled_reload_fails_closed, "cache_enabled=false replacing valid .wasm with corrupt bytes fails closed")
{
	char reload_path[512];
	snprintf(reload_path, sizeof(reload_path), "%s/reload_mod.wasm", g_tmp_dir);
	assert_true(copy_file_to(STREAM_UDF_GUEST_WASM_PATH, reload_path));

	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	cfg.cache_enabled = false;
	as_strncpy(cfg.user_path, g_tmp_dir, sizeof(cfg.user_path));
	aerospike_init_wasm(&cfg);

	as_val* inputs1[] = { (as_val*)as_integer_new(5), (as_val*)as_integer_new(7) };
	vec_istream isrc1 = { .items = inputs1, .count = 2, .idx = 0 };
	as_stream istream1;
	as_stream_init(&istream1, &isrc1, &g_vec_istream_hooks);
	cap_ostream osrc1;
	memset(&osrc1, 0, sizeof(osrc1));
	as_stream ostream1;
	as_stream_init(&ostream1, &osrc1, &g_cap_ostream_hooks);
	as_udf_context ctx = { .as = NULL, .timer = NULL };
	as_result res;
	as_result_init(&res);

	assert_int_eq(as_module_apply_stream(&mod_wasm, &ctx, "reload_mod", "sum_bin",
		&istream1, NULL, &ostream1, &res), 0);
	assert_int_eq(osrc1.count, 1);
	assert_int_eq(as_integer_get(as_integer_fromval(osrc1.items[0])), 12);
	cap_ostream_clear(&osrc1);
	as_result_destroy(&res);

	// Overwrite with corrupt bytes: must NOT silently execute the old compiled module!
	const uint8_t corrupt[] = { 0x00, 0x61, 0x73, 0x6d, 0xFF, 0xFF };
	assert_true(write_file_bytes(reload_path, corrupt, sizeof(corrupt)));

	as_val* inputs2[] = { (as_val*)as_integer_new(1) };
	vec_istream isrc2 = { .items = inputs2, .count = 1, .idx = 0 };
	as_stream istream2;
	as_stream_init(&istream2, &isrc2, &g_vec_istream_hooks);
	cap_ostream osrc2;
	memset(&osrc2, 0, sizeof(osrc2));
	as_stream ostream2;
	as_stream_init(&ostream2, &osrc2, &g_cap_ostream_hooks);
	as_result_init(&res);

	int rc = as_module_apply_stream(&mod_wasm, &ctx, "reload_mod", "sum_bin",
		&istream2, NULL, &ostream2, &res);
	assert_int_ne(rc, 0);
	assert_int_eq(osrc2.count, 0);
	assert_not_null(res.value);
	assert_int_eq(as_val_type(res.value), AS_STRING);

	for (size_t i = isrc2.idx; i < isrc2.count; i++) {
		as_val_destroy(isrc2.items[i]);
	}
	cap_ostream_clear(&osrc2);
	as_result_destroy(&res);
	unlink(reload_path);
}

TEST(wasm_no_implicit_cwd_loading, "default config does not silently load .wasm from current working directory")
{
	char cwd_wasm[512];
	snprintf(cwd_wasm, sizeof(cwd_wasm), "%s/cwd_only.wasm", g_alt_dir);
	assert_true(copy_file_to(STREAM_UDF_GUEST_WASM_PATH, cwd_wasm));

	char orig_cwd[512];
	assert_not_null(getcwd(orig_cwd, sizeof(orig_cwd)));
	assert_int_eq(chdir(g_alt_dir), 0);

	// Configure with empty user_path (defaults only, no explicit ".")
	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	aerospike_init_wasm(&cfg);

	vec_istream isrc = { .items = NULL, .count = 0, .idx = 0 };
	as_stream istream;
	as_stream_init(&istream, &isrc, &g_vec_istream_hooks);
	cap_ostream osrc;
	memset(&osrc, 0, sizeof(osrc));
	as_stream ostream;
	as_stream_init(&ostream, &osrc, &g_cap_ostream_hooks);
	as_udf_context ctx = { .as = NULL, .timer = NULL };
	as_result res;
	as_result_init(&res);

	int rc = as_module_apply_stream(&mod_wasm, &ctx, "cwd_only", "echo_values",
		&istream, NULL, &ostream, &res);
	assert_int_ne(rc, 0);

	as_result_destroy(&res);
	assert_int_eq(chdir(orig_cwd), 0);
}

TEST(wasm_errors_traps_and_timeout, "domain error, trap, and timer timeout report diagnostics cleanly")
{
	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	as_strncpy(cfg.user_path, g_tmp_dir, sizeof(cfg.user_path));
	aerospike_init_wasm(&cfg);

	as_udf_context ctx = { .as = NULL, .timer = NULL };
	cap_ostream osrc;
	memset(&osrc, 0, sizeof(osrc));
	as_stream ostream;
	as_stream_init(&ostream, &osrc, &g_cap_ostream_hooks);

	// 1. Domain error
	vec_istream isrc1 = { .items = NULL, .count = 0, .idx = 0 };
	as_stream istream1;
	as_stream_init(&istream1, &isrc1, &g_vec_istream_hooks);
	as_arraylist args1;
	as_arraylist_init(&args1, 1, 0);
	as_arraylist_append_str(&args1, "boom-client");
	as_result res;
	as_result_init(&res);

	assert_int_ne(as_module_apply_stream(&mod_wasm, &ctx, "stream_mod",
		"stream_domain_error", &istream1, (as_list*)&args1, &ostream, &res), 0);
	assert_not_null(res.value);
	assert_not_null(strstr(as_string_get(as_string_fromval(res.value)), "boom-client"));
	as_arraylist_destroy(&args1);
	as_result_destroy(&res);

	// 2. Trap
	as_result_init(&res);
	assert_int_ne(as_module_apply_stream(&mod_wasm, &ctx, "stream_mod",
		"stream_trap", &istream1, NULL, &ostream, &res), 0);
	assert_not_null(res.value);
	as_result_destroy(&res);

	// 3. Timer timeout preemption on stream_spin
	deadline_timer dt = { .end_ns = cf_getns() + 80ULL * 1000000ULL };
	as_timer timer = { .is_malloc = false, .source = &dt, .hooks = &g_deadline_timer_hooks };
	as_udf_context timed_ctx = { .as = NULL, .timer = &timer };
	as_arraylist args3;
	as_arraylist_init(&args3, 1, 0);
	as_arraylist_append_int64(&args3, 10000000000LL);
	as_result_init(&res);

	uint64_t t0 = cf_getns();
	assert_int_ne(as_module_apply_stream(&mod_wasm, &timed_ctx, "stream_mod",
		"stream_spin", &istream1, (as_list*)&args3, &ostream, &res), 0);
	uint64_t elapsed_ms = (cf_getns() - t0) / 1000000ULL;
	assert_true(elapsed_ms < 2000);
	as_arraylist_destroy(&args3);
	as_result_destroy(&res);
}

TEST(wasm_module_events, "FILE_SCAN, FILE_ADD, FILE_REMOVE, and CLEAR_CACHE events work")
{
	char scan_path[512];
	snprintf(scan_path, sizeof(scan_path), "%s/scan_mod.wasm", g_tmp_dir);
	assert_true(copy_file_to(STREAM_UDF_GUEST_WASM_PATH, scan_path));

	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	as_strncpy(cfg.user_path, g_tmp_dir, sizeof(cfg.user_path));
	aerospike_init_wasm(&cfg);

	as_module_event ev;
	memset(&ev, 0, sizeof(ev));
	ev.type = AS_MODULE_EVENT_FILE_SCAN;
	assert_int_eq(as_module_update(&mod_wasm, &ev), 0);

	ev.type = AS_MODULE_EVENT_CLEAR_CACHE;
	assert_int_eq(as_module_update(&mod_wasm, &ev), 0);

	ev.type = AS_MODULE_EVENT_FILE_REMOVE;
	ev.data.filename = "scan_mod.wasm";
	assert_int_eq(as_module_update(&mod_wasm, &ev), 0);

	ev.type = AS_MODULE_EVENT_FILE_ADD;
	ev.data.filename = "scan_mod.wasm";
	assert_int_eq(as_module_update(&mod_wasm, &ev), 0);

	unlink(scan_path);
}

SUITE(wasm_client_suite, "Client-side mod_wasm offline unit tests")
{
	suite_add(wasm_validate_valid_and_invalid);
	suite_add(wasm_value_bridge_and_ownership);
	suite_add(wasm_early_stop_and_reentrant_init);
	suite_add(wasm_cache_disabled_reload_fails_closed);
	suite_add(wasm_no_implicit_cwd_loading);
	suite_add(wasm_errors_traps_and_timeout);
	suite_add(wasm_module_events);
}

static bool
before_plan(atf_plan* plan)
{
	(void)plan;
	return setup_temp_dirs();
}

static bool
after_plan(atf_plan* plan)
{
	(void)plan;
	as_module_destroy(&mod_wasm);
	cleanup_temp_dirs();
	return true;
}

PLAN(wasm_client_test)
{
	as_log_set_level(AS_LOG_LEVEL_ERROR);
	plan_before(before_plan);
	plan_after(after_plan);
	plan_add(wasm_client_suite);
}

#else // !AS_USE_WASM

TEST(wasm_disabled_stub, "USE_WASM=0 build exposes safe disabled stubs and AS_UDF_TYPE_WASM")
{
	assert_int_eq((int)AS_UDF_TYPE_LUA, 0);
	assert_int_eq((int)AS_UDF_TYPE_WASM, 1);

	as_config_wasm cfg;
	as_config_wasm_init(&cfg);
	aerospike_init_wasm(&cfg);

	as_module_error merr;
	assert_int_ne(as_module_validate(&mod_wasm, NULL, "x.wasm", "abc", 3, &merr), 0);
	assert_true(merr.message[0] != '\0');

	as_udf_context ctx = { .as = NULL, .timer = NULL };
	as_result res;
	as_result_init(&res);
	assert_int_ne(as_module_apply_stream(&mod_wasm, &ctx, "x", "f", NULL, NULL, NULL, &res), 0);
	assert_not_null(res.value);
	as_result_destroy(&res);
}

SUITE(wasm_disabled_suite, "Client-side mod_wasm disabled-build stub tests")
{
	suite_add(wasm_disabled_stub);
}

PLAN(wasm_client_test)
{
	as_log_set_level(AS_LOG_LEVEL_ERROR);
	plan_add(wasm_disabled_suite);
}

#endif // AS_USE_WASM
