/* SPDX-License-Identifier: BSD-3-Clause
 * libsirix C facade: the exported surface of include/sirix.h.
 *
 * This is the ABI 0 preview of NATIVE-504 (spec/NATIVE-embedded-c-api.md). It answers the two
 * identity functions and refuses every other function with SIRIX_UNSUPPORTED. A refusal zeroes
 * the handle, revision and `needed` outputs and touches nothing else: it reads no input, writes
 * no buffer, chunk or error record and never enters the engine image it is linked with.
 * I4 to I8 replace these bodies behind the same symbols.
 */
#include "sirix.h"

#include <stddef.h>

/* A preview is ABI 0 and must never report the stable major (NATIVE-405). */
#define SIRIX_PREVIEW_ABI_MAJOR 0
#define SIRIX_PREVIEW_ABI_MINOR 1
#define SIRIX_PREVIEW_CAPABILITIES UINT64_C(0)

static sirix_status_t refuse(uint64_t *first, uint64_t *second) {
  if (first != NULL) {
    *first = 0;
  }
  if (second != NULL) {
    *second = 0;
  }
  return SIRIX_UNSUPPORTED;
}

SIRIX_API uint32_t SIRIX_CALL sirix_abi_version(void) {
  return ((uint32_t)SIRIX_PREVIEW_ABI_MAJOR << 16) | (uint32_t)SIRIX_PREVIEW_ABI_MINOR;
}

SIRIX_API uint64_t SIRIX_CALL sirix_capabilities(void) {
  return SIRIX_PREVIEW_CAPABILITIES;
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_runtime_create(const sirix_runtime_options_t *options,
    sirix_handle_t *runtime, sirix_error_t *err) {
  (void)options; (void)err;
  return refuse(runtime, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_thread_attach(sirix_handle_t runtime, sirix_handle_t *ctx,
    sirix_error_t *err) {
  (void)runtime; (void)err;
  return refuse(ctx, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_thread_detach(sirix_handle_t ctx, sirix_error_t *err) {
  (void)ctx; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_runtime_destroy(sirix_handle_t ctx,
    sirix_handle_t runtime, sirix_error_t *err) {
  (void)ctx; (void)runtime; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_runtime_info(sirix_handle_t ctx, uint8_t *dst,
    uint64_t capacity, uint64_t *needed, sirix_error_t *err) {
  (void)ctx; (void)dst; (void)capacity; (void)err;
  return refuse(needed, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_database_create(sirix_handle_t ctx, const uint8_t *path,
    uint64_t len, const sirix_db_options_t *options, sirix_handle_t *db, sirix_error_t *err) {
  (void)ctx; (void)path; (void)len; (void)options; (void)err;
  return refuse(db, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_database_open(sirix_handle_t ctx, const uint8_t *path,
    uint64_t len, const sirix_db_options_t *options, sirix_handle_t *db, sirix_error_t *err) {
  (void)ctx; (void)path; (void)len; (void)options; (void)err;
  return refuse(db, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_resource_create(sirix_handle_t ctx, sirix_handle_t db,
    const uint8_t *name, uint64_t len, const sirix_resource_options_t *options, sirix_handle_t *res,
    sirix_error_t *err) {
  (void)ctx; (void)db; (void)name; (void)len; (void)options; (void)err;
  return refuse(res, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_resource_open(sirix_handle_t ctx, sirix_handle_t db,
    const uint8_t *name, uint64_t len, sirix_handle_t *res, sirix_error_t *err) {
  (void)ctx; (void)db; (void)name; (void)len; (void)err;
  return refuse(res, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_resource_info(sirix_handle_t ctx, sirix_handle_t res,
    uint8_t *dst, uint64_t capacity, uint64_t *needed, sirix_error_t *err) {
  (void)ctx; (void)res; (void)dst; (void)capacity; (void)err;
  return refuse(needed, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_read_begin(sirix_handle_t ctx, sirix_handle_t res,
    const sirix_selector_t *selector, sirix_handle_t *trx, uint64_t *revision, sirix_error_t *err) {
  (void)ctx; (void)res; (void)selector; (void)err;
  return refuse(trx, revision);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_write_begin(sirix_handle_t ctx, sirix_handle_t res,
    sirix_handle_t *trx, uint64_t *base_revision, sirix_error_t *err) {
  (void)ctx; (void)res; (void)err;
  return refuse(trx, base_revision);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_write_json(sirix_handle_t ctx, sirix_handle_t trx,
    uint64_t node_key, uint32_t action, const uint8_t *json, uint64_t len, sirix_error_t *err) {
  (void)ctx; (void)trx; (void)node_key; (void)action; (void)json; (void)len; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_write_xml(sirix_handle_t ctx, sirix_handle_t trx,
    uint64_t node_key, uint32_t action, const sirix_xml_value_t *xml, sirix_error_t *err) {
  (void)ctx; (void)trx; (void)node_key; (void)action; (void)xml; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_commit(sirix_handle_t ctx, sirix_handle_t trx,
    const uint8_t *message, uint64_t len, uint64_t *revision, sirix_error_t *err) {
  (void)ctx; (void)trx; (void)message; (void)len; (void)err;
  return refuse(revision, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_rollback(sirix_handle_t ctx, sirix_handle_t trx,
    sirix_error_t *err) {
  (void)ctx; (void)trx; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_read_json(sirix_handle_t ctx, sirix_handle_t trx,
    uint64_t node_key, sirix_handle_t *cursor, sirix_error_t *err) {
  (void)ctx; (void)trx; (void)node_key; (void)err;
  return refuse(cursor, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_read_xml(sirix_handle_t ctx, sirix_handle_t trx,
    uint64_t node_key, sirix_handle_t *cursor, sirix_error_t *err) {
  (void)ctx; (void)trx; (void)node_key; (void)err;
  return refuse(cursor, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_bitemporal_open(sirix_handle_t ctx, sirix_handle_t res,
    const sirix_instant_t *transaction_time, const sirix_instant_t *valid_time,
    sirix_handle_t *cursor, uint64_t *revision, sirix_error_t *err) {
  (void)ctx; (void)res; (void)transaction_time; (void)valid_time; (void)err;
  return refuse(cursor, revision);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_query_prepare(sirix_handle_t ctx, sirix_handle_t read_trx,
    const uint8_t *text, uint64_t len, const sirix_query_options_t *options, sirix_handle_t *query,
    sirix_error_t *err) {
  (void)ctx; (void)read_trx; (void)text; (void)len; (void)options; (void)err;
  return refuse(query, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_query_bind(sirix_handle_t ctx, sirix_handle_t query,
    const uint8_t *namespace_uri, uint64_t uri_len, const uint8_t *local, uint64_t local_len,
    const sirix_value_t *value, sirix_error_t *err) {
  (void)ctx; (void)query; (void)namespace_uri; (void)uri_len; (void)local; (void)local_len;
  (void)value; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_query_execute(sirix_handle_t ctx, sirix_handle_t query,
    sirix_handle_t *cursor, sirix_error_t *err) {
  (void)ctx; (void)query; (void)err;
  return refuse(cursor, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_diff_open(sirix_handle_t ctx, sirix_handle_t res,
    uint64_t old_revision, uint64_t new_revision, uint32_t flags, sirix_handle_t *cursor,
    sirix_error_t *err) {
  (void)ctx; (void)res; (void)old_revision; (void)new_revision; (void)flags; (void)err;
  return refuse(cursor, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_history_open(sirix_handle_t ctx, sirix_handle_t res,
    uint64_t first_revision, uint64_t last_revision, sirix_handle_t *cursor, sirix_error_t *err) {
  (void)ctx; (void)res; (void)first_revision; (void)last_revision; (void)err;
  return refuse(cursor, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_cursor_read(sirix_handle_t ctx, sirix_handle_t cursor,
    uint8_t *dst, uint64_t capacity, sirix_chunk_t *chunk, sirix_error_t *err) {
  (void)ctx; (void)cursor; (void)dst; (void)capacity; (void)chunk; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_cursor_item_info(sirix_handle_t ctx,
    sirix_handle_t cursor, uint8_t *dst, uint64_t capacity, uint64_t *needed, sirix_error_t *err) {
  (void)ctx; (void)cursor; (void)dst; (void)capacity; (void)err;
  return refuse(needed, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_cursor_cancel(sirix_handle_t ctx, sirix_handle_t cursor,
    sirix_error_t *err) {
  (void)ctx; (void)cursor; (void)err;
  return refuse(NULL, NULL);
}

SIRIX_API sirix_status_t SIRIX_CALL sirix_handle_close(sirix_handle_t ctx, sirix_handle_t handle,
    sirix_error_t *err) {
  (void)ctx; (void)handle; (void)err;
  return refuse(NULL, NULL);
}
