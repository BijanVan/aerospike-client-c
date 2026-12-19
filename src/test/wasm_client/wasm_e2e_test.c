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
 * Live end-to-end C-client test against forked asd (single-node and multi-node cluster).
 * Exercises native AS_UDF_TYPE_WASM registration/list/get/remove, record UDF apply,
 * dual-scope server+client WASM stream aggregations with ZERO Lua stubs on the client,
 * early-stop callbacks, error/trap/timeout propagation, thread_pool_size=1 concurrency,
 * fail-closed corrupt client .wasm, and Lua stream aggregation regression control.
 */

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_index.h>
#include <aerospike/aerospike_info.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/aerospike_query.h>
#include <aerospike/aerospike_udf.h>
#include <aerospike/as_arraylist.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_bytes.h>
#include <aerospike/as_config.h>
#include <aerospike/as_error.h>
#include <aerospike/as_integer.h>
#include <aerospike/as_key.h>
#include <aerospike/as_list.h>
#include <aerospike/as_log.h>
#include <aerospike/as_map.h>
#include <aerospike/as_module.h>
#include <aerospike/as_policy.h>
#include <aerospike/as_query.h>
#include <aerospike/as_record.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_status.h>
#include <aerospike/as_string.h>
#include <aerospike/as_udf.h>
#include <aerospike/as_val.h>
#include <aerospike/mod_wasm.h>
#include <citrusleaf/alloc.h>

#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define CHECK(cond, msg, ...) do { \
	if (!(cond)) { \
		fprintf(stderr, "FAIL [%s:%d]: " msg "\n", __FILE__, __LINE__, ##__VA_ARGS__); \
		exit(1); \
	} \
} while (0)

static bool
read_file_to_bytes(const char* path, as_bytes* out)
{
	FILE* fp = fopen(path, "rb");
	if (! fp) {
		return false;
	}
	if (fseek(fp, 0, SEEK_END) != 0) {
		fclose(fp);
		return false;
	}
	long sz = ftell(fp);
	if (sz < 0) {
		fclose(fp);
		return false;
	}
	if (fseek(fp, 0, SEEK_SET) != 0) {
		fclose(fp);
		return false;
	}
	uint8_t* buf = cf_malloc((size_t)sz > 0 ? (size_t)sz : 1);
	if (! buf) {
		fclose(fp);
		return false;
	}
	if (sz > 0 && fread(buf, 1, (size_t)sz, fp) != (size_t)sz) {
		cf_free(buf);
		fclose(fp);
		return false;
	}
	fclose(fp);
	as_bytes_init_wrap(out, buf, (uint32_t)sz, true);
	return true;
}

static bool
write_file(const char* path, const void* data, size_t size)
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

typedef struct int_collector_s {
	int64_t values[256];
	size_t count;
	uint32_t end_calls;
	size_t stop_after;
} int_collector;

static bool
collect_ints_cb(const as_val* v, void* udata)
{
	int_collector* c = (int_collector*)udata;
	if (v == NULL) {
		c->end_calls++;
		return true;
	}
	as_integer* iv = as_integer_fromval(v);
	CHECK(iv != NULL, "expected AS_INTEGER, got type %d", (int)as_val_type(v));
	CHECK(c->count < 256, "too many integer results");
	c->values[c->count++] = as_integer_get(iv);
	if (c->stop_after > 0 && c->count >= c->stop_after) {
		return false;
	}
	return true;
}

typedef struct group_collector_s {
	int64_t alpha;
	int64_t beta;
	int64_t gamma;
	size_t map_count;
	uint32_t end_calls;
} group_collector;

static bool
collect_group_map_cb(const as_val* v, void* udata)
{
	group_collector* g = (group_collector*)udata;
	if (v == NULL) {
		g->end_calls++;
		return true;
	}
	as_map* m = as_map_fromval(v);
	CHECK(m != NULL, "expected AS_MAP, got type %d", (int)as_val_type(v));
	g->map_count++;

	as_string ka, kb, kg;
	as_string_init(&ka, "alpha", false);
	as_string_init(&kb, "beta", false);
	as_string_init(&kg, "gamma", false);

	as_val* va = as_map_get(m, (as_val*)&ka);
	as_val* vb = as_map_get(m, (as_val*)&kb);
	as_val* vg = as_map_get(m, (as_val*)&kg);
	CHECK(va && vb && vg, "missing group key in merged map");
	g->alpha = as_integer_get(as_integer_fromval(va));
	g->beta = as_integer_get(as_integer_fromval(vb));
	g->gamma = as_integer_get(as_integer_fromval(vg));
	return true;
}

typedef struct meta_collector_s {
	size_t count;
	uint32_t end_calls;
} meta_collector;

static bool
collect_meta_cb(const as_val* v, void* udata)
{
	meta_collector* mc = (meta_collector*)udata;
	if (v == NULL) {
		mc->end_calls++;
		return true;
	}
	as_map* m = as_map_fromval(v);
	CHECK(m != NULL, "expected metadata AS_MAP");

	as_string k_nb, k_dl, k_set, k_gen, k_ttl, k_lut, k_sz;
	as_string_init(&k_nb, "num_bins", false);
	as_string_init(&k_dl, "digest_len", false);
	as_string_init(&k_set, "setname", false);
	as_string_init(&k_gen, "gen", false);
	as_string_init(&k_ttl, "ttl", false);
	as_string_init(&k_lut, "lut", false);
	as_string_init(&k_sz, "size", false);

	CHECK(as_integer_get(as_integer_fromval(as_map_get(m, (as_val*)&k_nb))) == 3, "num_bins != 3");
	CHECK(as_integer_get(as_integer_fromval(as_map_get(m, (as_val*)&k_dl))) == 20, "digest_len != 20");
	CHECK(strcmp(as_string_get(as_string_fromval(as_map_get(m, (as_val*)&k_set))), "c_stream_data") == 0, "setname mismatch");
	CHECK(as_integer_get(as_integer_fromval(as_map_get(m, (as_val*)&k_gen))) >= 1, "gen < 1");
	CHECK(as_integer_get(as_integer_fromval(as_map_get(m, (as_val*)&k_ttl))) > 0, "ttl <= 0");
	CHECK(as_integer_get(as_integer_fromval(as_map_get(m, (as_val*)&k_lut))) > 0, "lut <= 0");
	CHECK(as_integer_get(as_integer_fromval(as_map_get(m, (as_val*)&k_sz))) > 0, "size <= 0");
	mc->count++;
	return true;
}

static bool
collect_guard_cb(const as_val* v, void* udata)
{
	meta_collector* mc = (meta_collector*)udata;
	if (v == NULL) {
		mc->end_calls++;
		return true;
	}
	as_map* m = as_map_fromval(v);
	CHECK(m != NULL, "expected guard report AS_MAP");
	const char* keys[] = {
		"before_not_found", "saw_record", "set_bin_unsupported",
		"remove_bin_unsupported", "set_ttl_unsupported", "drop_key_unsupported",
		"update_unsupported", "exists_unsupported", "after_not_found",
	};
	for (size_t i = 0; i < sizeof(keys) / sizeof(keys[0]); i++) {
		as_string k;
		as_string_init(&k, (char*)keys[i], false);
		as_val* val = as_map_get(m, (as_val*)&k);
		CHECK(val != NULL && as_val_tobool(val), "guard flag %s was not true", keys[i]);
	}
	mc->count++;
	return true;
}

static int
cmp_int64(const void* a, const void* b)
{
	int64_t lhs = *(const int64_t*)a;
	int64_t rhs = *(const int64_t*)b;
	return (lhs > rhs) - (lhs < rhs);
}

typedef struct worker_arg_s {
	aerospike* as;
	int64_t expected_sum;
} worker_arg;

static void*
concurrent_sum_worker(void* arg)
{
	worker_arg* wa = (worker_arg*)arg;
	for (int iter = 0; iter < 3; iter++) {
		as_error err;
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_arraylist args;
		as_arraylist_init(&args, 1, 0);
		as_arraylist_append_str(&args, "v");
		as_query_apply(&q, "c_stream", "sum_bin", (as_list*)&args);

		int_collector col;
		memset(&col, 0, sizeof(col));
		as_status st = aerospike_query_foreach(wa->as, &err, NULL, &q, collect_ints_cb, &col);
		CHECK(st == AEROSPIKE_OK, "concurrent sum_bin failed: %d (%s)", st, err.message);
		CHECK(col.count == 1 && col.values[0] == wa->expected_sum,
			"concurrent sum mismatch: got %lld expected %lld",
			(long long)col.values[0], (long long)wa->expected_sum);
		as_query_destroy(&q);
	}
	return NULL;
}

static bool
parse_stat_key(const char* resp, const char* key, uint64_t* out_val)
{
	size_t klen = strlen(key);
	const char* p = strchr(resp, '\t');
	if (! p) {
		return false;
	}
	p++;
	while (*p) {
		const char* sep = strchr(p, ';');
		size_t flen = sep ? (size_t)(sep - p) : strlen(p);
		if (flen > klen + 1 && strncmp(p, key, klen) == 0 && p[klen] == '=') {
			char* end = NULL;
			unsigned long long v = strtoull(p + klen + 1, &end, 10);
			if (end != p + klen + 1) {
				*out_val = (uint64_t)v;
				return true;
			}
			return false;
		}
		if (! sep) {
			break;
		}
		p = sep + 1;
	}
	return false;
}

static bool
sum_aggr_stats_cb(const as_error* err, const as_node* node, const char* req,
	char* resp, void* udata)
{
	(void)node;
	(void)req;
	CHECK(err->code == AEROSPIKE_OK && resp != NULL, "namespace/test info failed");
	uint64_t* total = (uint64_t*)udata;
	const char* keys[] = {
		"pi_query_aggr_complete",
		"pi_query_aggr_error",
		"pi_query_aggr_abort",
		"si_query_aggr_complete",
		"si_query_aggr_error",
		"si_query_aggr_abort",
	};
	for (size_t i = 0; i < sizeof(keys) / sizeof(keys[0]); i++) {
		uint64_t val = 0;
		CHECK(parse_stat_key(resp, keys[i], &val),
			"missing namespace/test stat key: %s", keys[i]);
		*total += val;
	}
	return true;
}

typedef struct pool_hog_ctx_s {
	aerospike* as;
	pthread_mutex_t lock;
	pthread_cond_t cv;
	bool entered;
	bool done;
	bool release;
	as_status status;
} pool_hog_ctx;

static bool
pool_hog_cb(const as_val* v, void* udata)
{
	pool_hog_ctx* ctx = (pool_hog_ctx*)udata;
	if (v != NULL) {
		pthread_mutex_lock(&ctx->lock);
		if (! ctx->entered) {
			ctx->entered = true;
			pthread_cond_broadcast(&ctx->cv);
			while (! ctx->release) {
				pthread_cond_wait(&ctx->cv, &ctx->lock);
			}
		}
		pthread_mutex_unlock(&ctx->lock);
		return false;
	}
	return true;
}

static void*
pool_hog_thread(void* arg)
{
	pool_hog_ctx* ctx = (pool_hog_ctx*)arg;
	as_error err;
	as_query q;
	as_query_init(&q, "test", "c_stream_data");
	as_status st = aerospike_query_foreach(ctx->as, &err, NULL, &q, pool_hog_cb, ctx);
	as_query_destroy(&q);

	pthread_mutex_lock(&ctx->lock);
	ctx->status = st;
	ctx->done = true;
	pthread_cond_broadcast(&ctx->cv);
	pthread_mutex_unlock(&ctx->lock);
	return NULL;
}

static uint64_t
total_server_aggr_queries(aerospike* as)
{
	uint64_t total = 0;
	as_error err;
	CHECK(aerospike_info_foreach(as, &err, NULL, "namespace/test",
		sum_aggr_stats_cb, &total) == AEROSPIKE_OK,
		"aerospike_info_foreach failed: %s", err.message);
	return total;
}

static void
run_e2e(const char* host, uint16_t port, const char* stream_wasm_path,
	const char* record_wasm_path, bool is_cluster)
{
	char wasm_dir[256] = "/tmp/as_c_e2e_wasm_XXXXXX";
	char lua_dir[256] = "/tmp/as_c_e2e_lua_XXXXXX";
	CHECK(mkdtemp(wasm_dir) != NULL, "mkdtemp wasm_dir failed");
	CHECK(mkdtemp(lua_dir) != NULL, "mkdtemp lua_dir failed");

	as_bytes stream_bytes;
	CHECK(read_file_to_bytes(stream_wasm_path, &stream_bytes),
		"failed to read %s", stream_wasm_path);
	as_bytes record_bytes;
	CHECK(read_file_to_bytes(record_wasm_path, &record_bytes),
		"failed to read %s", record_wasm_path);

	// Stage ONLY c_stream.wasm in wasm_dir (ZERO Lua stubs for c_stream!).
	char client_wasm_path[512];
	snprintf(client_wasm_path, sizeof(client_wasm_path), "%s/c_stream.wasm", wasm_dir);
	CHECK(write_file(client_wasm_path, stream_bytes.value, stream_bytes.size),
		"failed to stage client c_stream.wasm");

	// Stage a corrupt client-only .wasm file alongside a valid executable .lua file with
	// the same stem to verify client-side fail-closed ownership (never falls back to Lua).
	char corrupt_wasm_path[512];
	snprintf(corrupt_wasm_path, sizeof(corrupt_wasm_path), "%s/corrupt_mod.wasm", wasm_dir);
	const uint8_t corrupt_bytes[] = { 0x00, 0x61, 0x73, 0x6d, 0xDE, 0xAD };
	CHECK(write_file(corrupt_wasm_path, corrupt_bytes, sizeof(corrupt_bytes)),
		"failed to stage corrupt_mod.wasm");
	char corrupt_lua_path[512];
	snprintf(corrupt_lua_path, sizeof(corrupt_lua_path), "%s/corrupt_mod.lua", lua_dir);
	const char* corrupt_lua_fallback = "function sum_bin(stream) return stream end\n";
	CHECK(write_file(corrupt_lua_path, corrupt_lua_fallback, strlen(corrupt_lua_fallback)),
		"failed to stage corrupt_mod.lua");

	const char* lua_passthrough = "function passthrough(stream)\n"
		"  local function m(r) return r['v'] end\n"
		"  return stream : map(m)\n"
		"end\n";
	const char* lua_client_passthrough = "function passthrough(stream)\n"
		"  return stream\n"
		"end\n";
	char lua_client_path[512];
	snprintf(lua_client_path, sizeof(lua_client_path), "%s/lua_ctrl.lua", lua_dir);
	CHECK(write_file(lua_client_path, lua_client_passthrough, strlen(lua_client_passthrough)),
		"failed to stage lua_ctrl.lua");

	// Configure separate Lua and WASM directories.
	as_config_lua lua_cfg;
	as_config_lua_init(&lua_cfg);
	as_strncpy(lua_cfg.user_path, lua_dir, sizeof(lua_cfg.user_path));
	aerospike_init_lua(&lua_cfg);

	as_config_wasm wasm_cfg;
	as_config_wasm_init(&wasm_cfg);
	as_strncpy(wasm_cfg.user_path, wasm_dir, sizeof(wasm_cfg.user_path));
	aerospike_init_wasm(&wasm_cfg);

	as_config config;
	as_config_init(&config);
	as_config_add_host(&config, host, port);

	aerospike as;
	aerospike_init(&as, &config);
	as_error err;
	CHECK(aerospike_connect(&as, &err) == AEROSPIKE_OK,
		"aerospike_connect failed: %s", err.message);

	// 1. Invalid UDF type rejected before touching server.
	CHECK(aerospike_udf_put(&as, &err, NULL, "bad.wasm", (as_udf_type)99, &stream_bytes) == AEROSPIKE_ERR_PARAM,
		"expected AEROSPIKE_ERR_PARAM for invalid udf type");

	// 2. Native AS_UDF_TYPE_WASM registration (stream + record) and Lua regression control.
	CHECK(aerospike_udf_put(&as, &err, NULL, "c_stream.wasm", AS_UDF_TYPE_WASM, &stream_bytes) == AEROSPIKE_OK,
		"aerospike_udf_put c_stream.wasm failed: %s", err.message);
	CHECK(aerospike_udf_put_wait(&as, &err, NULL, "c_stream.wasm", 50) == AEROSPIKE_OK,
		"aerospike_udf_put_wait c_stream.wasm failed: %s", err.message);

	CHECK(aerospike_udf_put(&as, &err, NULL, "c_record.wasm", AS_UDF_TYPE_WASM, &record_bytes) == AEROSPIKE_OK,
		"aerospike_udf_put c_record.wasm failed: %s", err.message);
	CHECK(aerospike_udf_put_wait(&as, &err, NULL, "c_record.wasm", 50) == AEROSPIKE_OK,
		"aerospike_udf_put_wait c_record.wasm failed: %s", err.message);

	as_bytes lua_bytes;
	as_bytes_init_wrap(&lua_bytes, (uint8_t*)lua_passthrough, (uint32_t)strlen(lua_passthrough), false);
	CHECK(aerospike_udf_put(&as, &err, NULL, "lua_ctrl.lua", AS_UDF_TYPE_LUA, &lua_bytes) == AEROSPIKE_OK,
		"aerospike_udf_put lua_ctrl.lua failed: %s", err.message);
	CHECK(aerospike_udf_put_wait(&as, &err, NULL, "lua_ctrl.lua", 50) == AEROSPIKE_OK,
		"aerospike_udf_put_wait lua_ctrl.lua failed: %s", err.message);

	// 3. Verify aerospike_udf_list parses type=WASM and type=LUA accurately.
	as_udf_files files;
	as_udf_files_init(&files, 0);
	CHECK(aerospike_udf_list(&as, &err, NULL, &files) == AEROSPIKE_OK,
		"aerospike_udf_list failed: %s", err.message);
	bool found_stream = false, found_record = false, found_lua = false;
	for (uint32_t i = 0; i < files.size; i++) {
		if (strcmp(files.entries[i].name, "c_stream.wasm") == 0) {
			CHECK(files.entries[i].type == AS_UDF_TYPE_WASM, "c_stream.wasm type != WASM");
			found_stream = true;
		}
		else if (strcmp(files.entries[i].name, "c_record.wasm") == 0) {
			CHECK(files.entries[i].type == AS_UDF_TYPE_WASM, "c_record.wasm type != WASM");
			found_record = true;
		}
		else if (strcmp(files.entries[i].name, "lua_ctrl.lua") == 0) {
			CHECK(files.entries[i].type == AS_UDF_TYPE_LUA, "lua_ctrl.lua type != LUA");
			found_lua = true;
		}
	}
	as_udf_files_destroy(&files);
	CHECK(found_stream && found_record && found_lua,
		"udf_list missing expected entries (stream=%d record=%d lua=%d)",
		found_stream, found_record, found_lua);

	// 4. Verify aerospike_udf_get returns type=AS_UDF_TYPE_WASM and exact bytes.
	as_udf_file fetched;
	as_udf_file_init(&fetched);
	CHECK(aerospike_udf_get(&as, &err, NULL, "c_stream.wasm", AS_UDF_TYPE_LUA, &fetched) == AEROSPIKE_OK,
		"aerospike_udf_get c_stream.wasm failed: %s", err.message);
	CHECK(fetched.type == AS_UDF_TYPE_WASM, "udf_get did not parse type=WASM (got %d)", fetched.type);
	CHECK(fetched.content.size == stream_bytes.size,
		"udf_get size mismatch: %u != %u", fetched.content.size, stream_bytes.size);
	CHECK(memcmp(fetched.content.bytes, stream_bytes.value, stream_bytes.size) == 0,
		"udf_get byte content mismatch");
	as_udf_file_destroy(&fetched);

	// 5. Verify native record UDF apply via aerospike_key_apply.
	{
		as_key k;
		as_key_init(&k, "test", "c_rec_set", "rk1");
		as_arraylist args;
		as_arraylist_init(&args, 1, 0);
		as_arraylist_append_str(&args, "hello-c-client");
		as_val* res_val = NULL;
		CHECK(aerospike_key_apply(&as, &err, NULL, &k, "c_record", "echo",
			(as_list*)&args, &res_val) == AEROSPIKE_OK,
			"aerospike_key_apply failed: %s", err.message);
		CHECK(res_val != NULL && as_val_type(res_val) == AS_STRING &&
			strcmp(as_string_get(as_string_fromval(res_val)), "hello-c-client") == 0,
			"record UDF echo result mismatch");
		as_val_destroy(res_val);
		as_arraylist_destroy(&args);
		as_key_destroy(&k);
	}

	// 6. Populate 100 test records (> 64 initial input_stream ring capacity to exercise resize).
	const char* groups[3] = { "alpha", "beta", "gamma" };
	int64_t expected_total = 0;
	int64_t expected_grp[3] = { 0, 0, 0 };
	int64_t expected_tag2_sum = 0;
	size_t expected_tag2_count = 0;

	as_policy_write wp;
	as_policy_write_init(&wp);
	wp.key = AS_POLICY_KEY_SEND;

	for (int64_t i = 1; i <= 100; i++) {
		char key_buf[32];
		snprintf(key_buf, sizeof(key_buf), "ck_%lld", (long long)i);
		as_key k;
		as_key_init(&k, "test", "c_stream_data", key_buf);
		as_record rec;
		as_record_inita(&rec, 3);
		as_record_set_int64(&rec, "v", i);
		as_record_set_str(&rec, "grp", groups[i % 3]);
		as_record_set_int64(&rec, "tag", i % 3);
		rec.ttl = 3600;
		CHECK(aerospike_key_put(&as, &err, &wp, &k, &rec) == AEROSPIKE_OK,
			"key_put %s failed: %s", key_buf, err.message);
		as_record_destroy(&rec);
		as_key_destroy(&k);

		expected_total += i;
		expected_grp[i % 3] += i;
		if ((i % 3) == 2) {
			expected_tag2_sum += i;
			expected_tag2_count++;
		}
	}

	// Create secondary index on tag.
	as_index_task idx_task;
	as_status idx_st = aerospike_index_create(&as, &err, &idx_task, NULL,
		"test", "c_stream_data", "tag", "idx_c_stream_tag", AS_INDEX_INTEGER);
	CHECK(idx_st == AEROSPIKE_OK || idx_st == AEROSPIKE_ERR_INDEX_FOUND,
		"index create failed: %s", err.message);
	if (idx_st == AEROSPIKE_OK) {
		CHECK(aerospike_index_create_wait(&err, &idx_task, 50) == AEROSPIKE_OK,
			"index wait failed: %s", err.message);
	}

	// 7a. Fail-closed corrupt client .wasm file fails fast with "WASM:" prefix on both
	// initial load and cached second request WITHOUT launching network producers.
	// Run before any aggregation queries so cluster-wide server counters start at 0 and stay 0.
	{
		uint64_t aggr_before_corrupt = total_server_aggr_queries(&as);
		CHECK(aggr_before_corrupt == 0,
			"expected 0 initial server aggr queries, got %llu",
			(unsigned long long)aggr_before_corrupt);
		for (int attempt = 0; attempt < 2; attempt++) {
			as_query q;
			as_query_init(&q, "test", "c_stream_data");
			as_query_apply(&q, "corrupt_mod", "sum_bin", NULL);
			int_collector col;
			memset(&col, 0, sizeof(col));
			as_status st = aerospike_query_foreach(&as, &err, NULL, &q, collect_ints_cb, &col);
			CHECK(st == AEROSPIKE_ERR_UDF && err.code == AEROSPIKE_ERR_UDF,
				"corrupt_mod (attempt %d) expected AEROSPIKE_ERR_UDF, got st=%d err.code=%d (%s)",
				attempt, st, err.code, err.message);
			CHECK(strncmp(err.message, "WASM:", 5) == 0,
				"corrupt_mod (attempt %d) missing WASM: diagnostic prefix: %s",
				attempt, err.message);
			uint64_t aggr_after = total_server_aggr_queries(&as);
			CHECK(aggr_after == 0,
				"corrupt_mod (attempt %d) unexpectedly submitted node query (after=%llu)",
				attempt, (unsigned long long)aggr_after);
			as_query_destroy(&q);
		}
	}

	// 7b. Empty set WASM sum_bin -> 0 items + 1 AS_STREAM_END.
	{
		as_query q;
		as_query_init(&q, "test", "c_empty_set");
		as_arraylist args;
		as_arraylist_init(&args, 1, 0);
		as_arraylist_append_str(&args, "v");
		as_query_apply(&q, "c_stream", "sum_bin", (as_list*)&args);

		int_collector col;
		memset(&col, 0, sizeof(col));
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_ints_cb, &col) == AEROSPIKE_OK,
			"empty sum_bin failed: %s", err.message);
		CHECK(col.count == 0 && col.end_calls == 1,
			"empty sum_bin count=%zu end=%u", col.count, col.end_calls);
		as_query_destroy(&q);
	}

	// 8. PI WASM sum_bin (dual-scope server+client reduce, ZERO Lua!) + positive-control
	// verification that total_server_aggr_queries() genuinely increments on submitted queries.
	{
		uint64_t aggr_before = total_server_aggr_queries(&as);
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_arraylist args;
		as_arraylist_init(&args, 1, 0);
		as_arraylist_append_str(&args, "v");
		as_query_apply(&q, "c_stream", "sum_bin", (as_list*)&args);

		int_collector col;
		memset(&col, 0, sizeof(col));
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_ints_cb, &col) == AEROSPIKE_OK,
			"PI sum_bin failed: %s", err.message);
		CHECK(col.count == 1 && col.values[0] == expected_total && col.end_calls == 1,
			"PI sum_bin mismatch: count=%zu val=%lld expected=%lld end=%u",
			col.count, (long long)col.values[0], (long long)expected_total, col.end_calls);
		uint64_t aggr_after = aggr_before;
		for (int w = 0; w < 20 && aggr_after == aggr_before; w++) {
			aggr_after = total_server_aggr_queries(&as);
			if (aggr_after == aggr_before) {
				as_sleep(20);
			}
		}
		CHECK(aggr_after > aggr_before,
			"positive control failed: server aggr stat did not increment (%llu -> %llu)",
			(unsigned long long)aggr_before, (unsigned long long)aggr_after);
		as_query_destroy(&q);
	}

	// 9. SI WASM sum_bin where tag == 2.
	{
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_query_where_inita(&q, 1);
		as_query_where(&q, "tag", as_integer_equals(2));
		as_arraylist args;
		as_arraylist_init(&args, 1, 0);
		as_arraylist_append_str(&args, "v");
		as_query_apply(&q, "c_stream", "sum_bin", (as_list*)&args);

		int_collector col;
		memset(&col, 0, sizeof(col));
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_ints_cb, &col) == AEROSPIKE_OK,
			"SI sum_bin failed: %s", err.message);
		CHECK(col.count == 1 && col.values[0] == expected_tag2_sum,
			"SI sum_bin mismatch: %lld != %lld", (long long)col.values[0], (long long)expected_tag2_sum);
		as_query_destroy(&q);
	}

	// 10. PI WASM filter_gt (> 95) full results, > 0 (100 items exercising ring-buffer growth
	// past initial 64 capacity), AND early-quit after 1 item.
	{
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_arraylist args;
		as_arraylist_init(&args, 2, 0);
		as_arraylist_append_str(&args, "v");
		as_arraylist_append_int64(&args, 95);
		as_query_apply(&q, "c_stream", "filter_gt", (as_list*)&args);

		int_collector col;
		memset(&col, 0, sizeof(col));
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_ints_cb, &col) == AEROSPIKE_OK,
			"filter_gt failed: %s", err.message);
		CHECK(col.count == 5 && col.end_calls == 1, "filter_gt count=%zu", col.count);
		qsort(col.values, col.count, sizeof(int64_t), cmp_int64);
		for (size_t i = 0; i < 5; i++) {
			CHECK(col.values[i] == (int64_t)(96 + i), "filter_gt[%zu]=%lld", i, (long long)col.values[i]);
		}

		// Early quit after 1 item.
		memset(&col, 0, sizeof(col));
		col.stop_after = 1;
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_ints_cb, &col) == AEROSPIKE_OK,
			"filter_gt early-quit failed: %s", err.message);
		CHECK(col.count == 1 && col.end_calls == 1,
			"filter_gt early-quit count=%zu end=%u", col.count, col.end_calls);
		as_query_destroy(&q);

		// 100-item stream exercising ring-buffer resize past initial 64 capacity.
		as_query q_all;
		as_query_init(&q_all, "test", "c_stream_data");
		as_arraylist all_args;
		as_arraylist_init(&all_args, 2, 0);
		as_arraylist_append_str(&all_args, "v");
		as_arraylist_append_int64(&all_args, 0);
		as_query_apply(&q_all, "c_stream", "filter_gt", (as_list*)&all_args);
		memset(&col, 0, sizeof(col));
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q_all, collect_ints_cb, &col) == AEROSPIKE_OK,
			"filter_gt(>0) failed: %s", err.message);
		int64_t filt_sum = 0;
		for (size_t i = 0; i < col.count; i++) {
			filt_sum += col.values[i];
		}
		CHECK(col.count == 100 && filt_sum == expected_total && col.end_calls == 1,
			"filter_gt(>0) mismatch: count=%zu sum=%lld", col.count, (long long)filt_sum);
		as_query_destroy(&q_all);
	}

	// 11. PI WASM group_sum (dual-scope server partial maps -> client merged map).
	{
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_arraylist args;
		as_arraylist_init(&args, 2, 0);
		as_arraylist_append_str(&args, "grp");
		as_arraylist_append_str(&args, "v");
		as_query_apply(&q, "c_stream", "group_sum", (as_list*)&args);

		group_collector gc;
		memset(&gc, 0, sizeof(gc));
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_group_map_cb, &gc) == AEROSPIKE_OK,
			"group_sum failed: %s", err.message);
		CHECK(gc.map_count == 1 && gc.end_calls == 1, "group_sum map_count=%zu", gc.map_count);
		CHECK(gc.alpha == expected_grp[0] && gc.beta == expected_grp[1] && gc.gamma == expected_grp[2],
			"group_sum mismatch: (%lld,%lld,%lld) != (%lld,%lld,%lld)",
			(long long)gc.alpha, (long long)gc.beta, (long long)gc.gamma,
			(long long)expected_grp[0], (long long)expected_grp[1], (long long)expected_grp[2]);
		as_query_destroy(&q);
	}

	// 12. SI WASM record_meta_emit + probe_stream_guards.
	{
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_query_where_inita(&q, 1);
		as_query_where(&q, "tag", as_integer_equals(2));
		as_query_apply(&q, "c_stream", "record_meta_emit", NULL);

		meta_collector mc = { 0 };
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_meta_cb, &mc) == AEROSPIKE_OK,
			"record_meta_emit failed: %s", err.message);
		CHECK(mc.count == expected_tag2_count && mc.end_calls == 1,
			"record_meta_emit count=%zu expected=%zu", mc.count, expected_tag2_count);
		as_query_destroy(&q);
	}
	{
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_query_apply(&q, "c_stream", "probe_stream_guards", NULL);

		meta_collector mc = { 0 };
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_guard_cb, &mc) == AEROSPIKE_OK,
			"probe_stream_guards failed: %s", err.message);
		CHECK(mc.count >= 1 && mc.end_calls == 1, "probe_stream_guards count=%zu", mc.count);
		as_query_destroy(&q);
	}

	// 13. Concurrent multi-thread WASM aggregations on a dedicated thread_pool_size=1 client
	// (proves dedicated WASM aggregation pthread never starves node producers on 1-node or 2-node clusters!).
	{
		as_config small_cfg;
		as_config_init(&small_cfg);
		small_cfg.thread_pool_size = 1;
		as_config_add_host(&small_cfg, host, port);

		aerospike small_as;
		aerospike_init(&small_as, &small_cfg);
		CHECK(aerospike_connect(&small_as, &err) == AEROSPIKE_OK,
			"small_as connect failed: %s", err.message);

		// On multi-node cluster, pool_hog_thread occupies the sole cluster->thread_pool worker
		// inside pool_hog_cb; bounded timed wait prevents hanging if the hog query fails.
		pool_hog_ctx hog = { .as = &small_as, .entered = false, .done = false, .release = false, .status = AEROSPIKE_OK };
		pthread_mutex_init(&hog.lock, NULL);
		pthread_cond_init(&hog.cv, NULL);
		pthread_t hog_tid;
		CHECK(pthread_create(&hog_tid, NULL, pool_hog_thread, &hog) == 0,
			"pthread_create hog failed");
		struct timespec hog_deadline;
		clock_gettime(CLOCK_REALTIME, &hog_deadline);
		hog_deadline.tv_sec += 5;
		pthread_mutex_lock(&hog.lock);
		while (! hog.entered && ! hog.done) {
			if (pthread_cond_timedwait(&hog.cv, &hog.lock, &hog_deadline) != 0) {
				break;
			}
		}
		bool hog_entered = hog.entered;
		as_status hog_st = hog.status;
		pthread_mutex_unlock(&hog.lock);
		CHECK(hog_entered, "pool_hog_thread failed to enter callback (status=%d)", hog_st);

		// While the sole pool worker is blocked inside pool_hog_cb, 4 concurrent WASM
		// aggregations must still complete cleanly without blocking on cluster->thread_pool!
		pthread_t threads[4];
		worker_arg wa = { .as = &small_as, .expected_sum = expected_total };
		for (int i = 0; i < 4; i++) {
			CHECK(pthread_create(&threads[i], NULL, concurrent_sum_worker, &wa) == 0,
				"pthread_create failed");
		}
		for (int i = 0; i < 4; i++) {
			pthread_join(threads[i], NULL);
		}

		pthread_mutex_lock(&hog.lock);
		hog.release = true;
		pthread_cond_broadcast(&hog.cv);
		pthread_mutex_unlock(&hog.lock);
		pthread_join(hog_tid, NULL);
		pthread_cond_destroy(&hog.cv);
		pthread_mutex_destroy(&hog.lock);

		aerospike_close(&small_as, &err);
		aerospike_destroy(&small_as);
	}

	// 15. Pure client-side (on empty set where server returns 0 items cleanly -> AEROSPIKE_ERR_UDF)
	// AND server-side (on populated set where server returns FAILURE bin -> AEROSPIKE_ERR_CLIENT)
	// domain error, trap, and timeout propagation.
	if (! is_cluster) {
		const char* target_sets[2] = { "c_empty_set", "c_stream_data" };

		for (int s = 0; s < 2; s++) {
			bool client_only = (s == 0);
			as_query q_err;
			as_query_init(&q_err, "test", target_sets[s]);
			as_arraylist eargs;
			as_arraylist_init(&eargs, 1, 0);
			as_arraylist_append_str(&eargs, "e2e-domain-fail");
			as_query_apply(&q_err, "c_stream", "stream_domain_error", (as_list*)&eargs);
			int_collector col;
			memset(&col, 0, sizeof(col));
			as_status st = aerospike_query_foreach(&as, &err, NULL, &q_err, collect_ints_cb, &col);
			CHECK(st == err.code && (client_only ? (st == AEROSPIKE_ERR_UDF)
				: (st == AEROSPIKE_ERR_UDF || st == AEROSPIKE_ERR_CLIENT)),
				"stream_domain_error (%s) unexpected status st=%d err=%d (%s)",
				target_sets[s], st, err.code, err.message);
			CHECK(strstr(err.message, "e2e-domain-fail") != NULL,
				"domain error (%s) message missing diagnostic: %s", target_sets[s], err.message);
			as_query_destroy(&q_err);

			as_query q_trap;
			as_query_init(&q_trap, "test", target_sets[s]);
			as_query_apply(&q_trap, "c_stream", "stream_trap", NULL);
			memset(&col, 0, sizeof(col));
			st = aerospike_query_foreach(&as, &err, NULL, &q_trap, collect_ints_cb, &col);
			CHECK(st == err.code && (client_only ? (st == AEROSPIKE_ERR_UDF)
				: (st == AEROSPIKE_ERR_UDF || st == AEROSPIKE_ERR_CLIENT)),
				"stream_trap (%s) unexpected status st=%d err=%d (%s)",
				target_sets[s], st, err.code, err.message);
			as_query_destroy(&q_trap);

			as_query q_spin;
			as_query_init(&q_spin, "test", target_sets[s]);
			as_arraylist sargs;
			as_arraylist_init(&sargs, 1, 0);
			as_arraylist_append_int64(&sargs, 10000000000LL);
			as_query_apply(&q_spin, "c_stream", "stream_spin", (as_list*)&sargs);
			as_policy_query qp;
			as_policy_query_init(&qp);
			qp.base.total_timeout = 300;
			qp.base.socket_timeout = 300;
			memset(&col, 0, sizeof(col));
			st = aerospike_query_foreach(&as, &err, &qp, &q_spin, collect_ints_cb, &col);
			CHECK(st == AEROSPIKE_ERR_TIMEOUT && err.code == AEROSPIKE_ERR_TIMEOUT,
				"stream_spin (%s) expected TIMEOUT, got st=%d err=%d (%s)",
				target_sets[s], st, err.code, err.message);
			as_query_destroy(&q_spin);
		}
	}

	// 16. Lua stream regression control (dispatches to mod_lua cleanly alongside WASM).
	{
		as_query q;
		as_query_init(&q, "test", "c_stream_data");
		as_query_apply(&q, "lua_ctrl", "passthrough", NULL);
		int_collector col;
		memset(&col, 0, sizeof(col));
		CHECK(aerospike_query_foreach(&as, &err, NULL, &q, collect_ints_cb, &col) == AEROSPIKE_OK,
			"lua_ctrl passthrough failed: %s", err.message);
		int64_t lua_sum = 0;
		for (size_t i = 0; i < col.count; i++) {
			lua_sum += col.values[i];
		}
		CHECK(col.count == 100 && lua_sum == expected_total,
			"lua_ctrl mismatch: count=%zu sum=%lld", col.count, (long long)lua_sum);
		as_query_destroy(&q);
	}

	// 17. Cleanup UDFs natively via aerospike_udf_remove + wait.
	CHECK(aerospike_udf_remove(&as, &err, NULL, "c_stream.wasm") == AEROSPIKE_OK,
		"udf_remove c_stream.wasm failed: %s", err.message);
	CHECK(aerospike_udf_remove_wait(&as, &err, NULL, "c_stream.wasm", 50) == AEROSPIKE_OK,
		"udf_remove_wait c_stream.wasm failed: %s", err.message);
	CHECK(aerospike_udf_remove(&as, &err, NULL, "c_record.wasm") == AEROSPIKE_OK,
		"udf_remove c_record.wasm failed: %s", err.message);
	CHECK(aerospike_udf_remove(&as, &err, NULL, "lua_ctrl.lua") == AEROSPIKE_OK,
		"udf_remove lua_ctrl.lua failed: %s", err.message);

	aerospike_close(&as, &err);
	aerospike_destroy(&as);
	as_module_destroy(&mod_wasm);

	as_bytes_destroy(&stream_bytes);
	as_bytes_destroy(&record_bytes);

	unlink(client_wasm_path);
	unlink(corrupt_wasm_path);
	unlink(corrupt_lua_path);
	unlink(lua_client_path);
	rmdir(wasm_dir);
	rmdir(lua_dir);
}

int
main(int argc, char** argv)
{
	const char* host = "127.0.0.1";
	uint16_t port = 3000;
	const char* stream_wasm = NULL;
	const char* record_wasm = NULL;
	bool is_cluster = false;

	for (int i = 1; i < argc; i++) {
		if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
			host = argv[++i];
		}
		else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
			port = (uint16_t)atoi(argv[++i]);
		}
		else if (strcmp(argv[i], "--stream-wasm") == 0 && i + 1 < argc) {
			stream_wasm = argv[++i];
		}
		else if (strcmp(argv[i], "--record-wasm") == 0 && i + 1 < argc) {
			record_wasm = argv[++i];
		}
		else if (strcmp(argv[i], "--cluster") == 0) {
			is_cluster = true;
		}
		else {
			fprintf(stderr, "Unknown argument: %s\n", argv[i]);
			return 2;
		}
	}

	if (! stream_wasm || ! record_wasm) {
		fprintf(stderr, "Usage: %s --host H --port P --stream-wasm PATH --record-wasm PATH [--cluster]\n", argv[0]);
		return 2;
	}

	as_log_set_level(AS_LOG_LEVEL_ERROR);
	run_e2e(host, port, stream_wasm, record_wasm, is_cluster);
	printf("wasm_e2e_test (%s): ALL CHECKS PASSED\n", is_cluster ? "cluster" : "single-node");
	return 0;
}
